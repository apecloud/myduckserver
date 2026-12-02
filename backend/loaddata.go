package backend

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/apecloud/myduckserver/catalog"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/vt/proto/query"
)

const isUnixSystem = runtime.GOOS == "linux" ||
	runtime.GOOS == "darwin" ||
	runtime.GOOS == "freebsd"

func isRewritableLoadData(node *plan.LoadData) bool {
	return !(node.Local && !isUnixSystem) && // pipe syscall is not available on Windows
		len(node.FieldsTerminatedBy) == 1 &&
		len(node.FieldsEnclosedBy) <= 1 &&
		len(node.FieldsEscapedBy) <= 1 &&
		len(node.LinesStartingBy) == 0 &&
		isSupportedLineTerminator(node.LinesTerminatedBy) &&
		areAllExpressionsNil(node.SetExprs) &&
		areAllExpressionsNil(node.UserVars) &&
		isSupportedFileCharacterSet(node.Charset)
}

func areAllExpressionsNil(exprs []sql.Expression) bool {
	for _, expr := range exprs {
		if expr != nil {
			return false
		}
	}
	return true
}

func isSupportedFileCharacterSet(charset string) bool {
	return len(charset) == 0 ||
		strings.HasPrefix(strings.ToLower(charset), "utf8") ||
		strings.EqualFold(charset, "ascii") ||
		strings.EqualFold(charset, "binary")
}

func isSupportedLineTerminator(terminator string) bool {
	return terminator == "\n" || terminator == "\r" || terminator == "\r\n"
}

// buildLoadData translates a MySQL LOAD DATA statement
// into a DuckDB INSERT INTO statement and executes it.
func (db *DuckBuilder) buildLoadData(ctx *sql.Context, root sql.Node, insert *plan.InsertInto, dst sql.InsertableTable, load *plan.LoadData) (sql.RowIter, error) {
	if load.Local {
		return db.buildClientSideLoadData(ctx, insert, dst, load)
	}
	return db.buildServerSideLoadData(ctx, insert, dst, load)
}

func (db *DuckBuilder) buildClientSideLoadData(ctx *sql.Context, insert *plan.InsertInto, dst sql.InsertableTable, load *plan.LoadData) (sql.RowIter, error) {
	_, localInfile, ok := sql.SystemVariables.GetGlobal("local_infile")
	if !ok {
		return nil, fmt.Errorf("error: local_infile variable was not found")
	}

	if localInfile.(int8) == 0 {
		return nil, fmt.Errorf("local_infile needs to be set to 1 to use LOCAL")
	}

	reader, err := ctx.LoadInfile(load.File)
	if err != nil {
		return nil, err
	}
	if load.FieldsEscapedBy == `\` {
		return db.executeLoadData(ctx, insert, dst, load, "", reader)
	}
	defer reader.Close()

	// DuckDB sees ordinary EOF when a FIFO writer closes, even if the upload
	// failed. Finish receiving the CSV before letting DuckDB start its INSERT.
	dir := filepath.Join(db.provider.DataDir(), "pipes", "load-data")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(dir, "upload-*.csv")
	if err != nil {
		return nil, err
	}
	defer os.Remove(file.Name())

	_, copyErr := io.Copy(file, reader)
	if err := errors.Join(copyErr, file.Close()); err != nil {
		return nil, err
	}
	return db.executeLoadData(ctx, insert, dst, load, file.Name(), nil)
}

// Check the server-side path before opening it or passing it to DuckDB.
func (db *DuckBuilder) buildServerSideLoadData(ctx *sql.Context, insert *plan.InsertInto, dst sql.InsertableTable, load *plan.LoadData) (sql.RowIter, error) {
	_, secureFileDir, ok := sql.SystemVariables.GetGlobal("secure_file_priv")
	if !ok {
		return nil, fmt.Errorf("error: secure_file_priv variable was not found")
	}

	if err := isUnderSecureFileDir(secureFileDir, load.File); err != nil {
		return nil, sql.ErrLoadDataCannotOpen.New(err.Error())
	}
	// Let DuckDB decompress named server files and read their original CSV dialect.
	ext := strings.ToLower(filepath.Ext(load.File))
	if load.FieldsEscapedBy == `\` && ext != ".gz" && ext != ".zst" {
		input, err := os.Open(load.File)
		if err != nil {
			return nil, sql.ErrLoadDataCannotOpen.New(err.Error())
		}
		return db.executeLoadData(ctx, insert, dst, load, "", input)
	}
	return db.executeLoadData(ctx, insert, dst, load, load.File, nil)
}

func (db *DuckBuilder) executeLoadData(ctx *sql.Context, insert *plan.InsertInto, dst sql.InsertableTable, load *plan.LoadData, filePath string, input io.ReadCloser) (sql.RowIter, error) {
	var closeInput func()
	if input != nil {
		closeInput = sync.OnceFunc(func() { input.Close() })
		defer closeInput()
		path, err := db.CreatePipe(ctx, "load-data")
		if err != nil {
			return nil, err
		}
		defer os.Remove(path)
		filePath = path
	}
	// Build the DuckDB INSERT INTO statement.
	var b strings.Builder
	b.Grow(256)

	keyless := sql.IsKeyless(dst.Schema(ctx))
	// TODO(fan): This is an ugly hack for MySQL Shell's utilities to work properly.
	if !keyless {
		if t, ok := dst.(*catalog.Table); ok {
			// Replicated tables do not have physical primary keys.
			// Their logical primary keys are fake and should not be used in INSERT INTO statements.
			// https://github.com/apecloud/myduckserver/issues/272
			keyless = t.ExtraTableInfo().Replicated || !t.HasPrimaryKey()
		}
	}

	b.WriteString("INSERT")
	if load.IsIgnore && !keyless {
		b.WriteString(" OR IGNORE")
	} else if load.IsReplace && !keyless {
		b.WriteString(" OR REPLACE")
	}
	b.WriteString(" INTO ")

	qualifiedTableName := catalog.ConnectIdentifiersANSI(insert.Database().Name(), dst.Name())
	// Keep the physical snapshot alive through metadata routing, the INSERT,
	// and consumption of the returned OK row.  LOAD DATA is built before the
	// generic DuckBuilder snapshot path, so releasing here would let a pool
	// reset retire the selected connection between any of those steps.
	execer, conn, _, snapshotRelease, err := db.executionSnapshotWithLease(ctx)
	if err != nil {
		return nil, err
	}
	release := snapshotRelease
	defer func() {
		if release != nil {
			release()
		}
	}()
	if db.provider != nil {
		if physical, object, err := db.provider.PhysicalTableNameForTableWithExecutor(ctx, dst, execer, conn); err != nil {
			return nil, err
		} else if object {
			qualifiedTableName = physical
		}
	}
	b.WriteString(qualifiedTableName)

	if len(load.ColNames) > 0 {
		b.WriteString(" (")
		b.WriteString(catalog.QuoteIdentifierANSI(load.ColNames[0]))
		for _, col := range load.ColNames[1:] {
			b.WriteString(", ")
			b.WriteString(catalog.QuoteIdentifierANSI(col))
		}
		b.WriteString(")")
	}

	b.WriteString(" FROM ")
	b.WriteString("read_csv('")
	b.WriteString(strings.ReplaceAll(filePath, "'", "''"))
	b.WriteString("'")

	b.WriteString(", auto_detect = false")
	b.WriteString(", header = false")

	schema := dst.Schema(ctx)
	columns := len(load.ColNames)
	if columns == 0 {
		columns = len(schema)
	}
	if input != nil {
		b.WriteString(`, null_padding = false, new_line = '\n', sep = ',', quote = '"', escape = '"', nullstr = 'NULL', allow_quoted_nulls = false, parallel = true`)
		// The decoder enforces the original line limit before adding trailing NULLs.
		b.WriteString(", max_line_size = ")
		b.WriteString(strconv.Itoa(loadDataMaxLineSize + max(0, columns-1)*len(",NULL")))
	} else {
		b.WriteString(", null_padding = true")
		writeLoadDataCSVOptions(&b, load)
	}

	b.WriteString(", columns = ")
	if err := columnTypeHints(&b, dst, schema, load.ColNames); err != nil {
		return nil, err
	}

	b.WriteString(")")

	// Execute the DuckDB INSERT INTO statement.
	duckSQL := b.String()
	ctx.GetLogger().Trace(duckSQL)

	var result stdsql.Result
	if input == nil {
		result, err = execer.ExecContext(ctx, duckSQL)
	} else {
		result, err = streamDecodedLoadData(ctx, input, closeInput, load, filePath, loadDataMaxLineSize, columns, func(runCtx context.Context) (stdsql.Result, error) {
			return execer.ExecContext(runCtx, duckSQL)
		})
	}
	if err != nil {
		return nil, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}

	insertId, err := result.LastInsertId()
	if err != nil {
		return nil, err
	}

	iter := sql.RowsToRowIter(sql.NewRow(types.OkResult{
		RowsAffected: uint64(affected),
		InsertID:     uint64(insertId),
	}))
	// The statement has no further synchronous work after this point. Transfer
	// ownership of the snapshot lease to the result iterator and release it only
	// after that iterator closes (including an error or an early close).
	iter = wrapDuckLakeOperationIterWithContext(ctx, iter, snapshotRelease)
	release = nil
	return iter, nil
}

// streamDecodedLoadData joins the producer even when DuckDB rejects the
// statement before opening its FIFO or stops consuming it after a cast error.
func streamDecodedLoadData(ctx context.Context, input io.Reader, closeInput func(), load *plan.LoadData, path string, maxFieldSize, columns int, exec func(context.Context) (stdsql.Result, error)) (stdsql.Result, error) {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, closeInput)
	defer stop()

	opened := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		pipe, err := os.OpenFile(path, os.O_WRONLY, 0)
		close(opened)
		if err == nil {
			err = decodeLoadData(input, pipe, load, maxFieldSize, columns)
			if err != nil {
				cancel()
				// DuckDB may reach EOF before cancellation takes effect. Even if the
				// buffered CSV ends inside quotes, a closing quote followed by a
				// letter or '!' makes this suffix invalid. A closed reader is fine.
				_, _ = pipe.WriteString("\n\"x\"!\n")
			}
			pipe.Close()
		}
		done <- err
	}()
	result, err := exec(runCtx)
	if err != nil {
		// Pair a pending writer open and immediately drop our read end.
		if r, openErr := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0); openErr == nil {
			<-opened
			r.Close()
		}
		closeInput()
	}
	return result, errors.Join(err, <-done)
}

func writeLoadDataCSVOptions(b *strings.Builder, load *plan.LoadData) {
	b.WriteString(", new_line = ")
	if len(load.LinesTerminatedBy) == 1 {
		b.WriteString(singleQuotedDuckChar(load.LinesTerminatedBy))
	} else {
		b.WriteString(`'\r\n'`)
	}

	b.WriteString(", sep = ")
	b.WriteString(singleQuotedDuckChar(load.FieldsTerminatedBy))

	b.WriteString(", quote = ")
	b.WriteString(singleQuotedDuckChar(load.FieldsEnclosedBy))

	b.WriteString(", escape = ")
	if load.FieldsEscapedBy == `\` {
		b.WriteString("''") // historical read_csv behavior for compressed server files
	} else {
		b.WriteString(singleQuotedDuckChar(load.FieldsEscapedBy))
	}

	// > If FIELDS ENCLOSED BY is not empty, a field containing
	// > the literal word NULL as its value is read as a NULL value.
	// > If FIELDS ESCAPED BY is empty, NULL is written as the word NULL.
	b.WriteString(", allow_quoted_nulls = false, nullstr = ")
	if len(load.FieldsEnclosedBy) > 0 || len(load.FieldsEscapedBy) == 0 {
		b.WriteString(`'NULL'`)
	} else {
		b.WriteString(`'\N'`)
	}

	if load.IgnoreNum > 0 {
		b.WriteString(", skip = ")
		b.WriteString(strconv.FormatInt(load.IgnoreNum, 10))
	}
}

func singleQuotedDuckChar(s string) string {
	if len(s) == 0 {
		return `''`
	}
	r := []rune(s)[0]
	if r == '\\' {
		return `'\'` // Slash does not need to be escaped in DuckDB
	}
	return strconv.QuoteRune(r) // e.g., tab -> '\t'
}

func columnTypeHints(b *strings.Builder, dst sql.Table, schema sql.Schema, colNames []string) error {
	b.WriteString("{")

	if len(colNames) == 0 {
		for i, col := range schema {
			if i > 0 {
				b.WriteString(", ")
			}
			if err := columnTypeHint(b, col); err != nil {
				return err
			}
		}
		b.WriteString("}")
		return nil
	}

	for i, col := range colNames {
		if i > 0 {
			b.WriteString(", ")
		}
		idx := schema.IndexOf(col, dst.Name()) // O(n^2) but n := # of columns is usually small
		if idx < 0 {
			return sql.ErrTableColumnNotFound.New(dst.Name(), col)
		}
		if err := columnTypeHint(b, schema[idx]); err != nil {
			return err
		}
	}

	b.WriteString("}")
	return nil
}

func columnTypeHint(b *strings.Builder, col *sql.Column) error {
	b.WriteString(catalog.QuoteIdentifierANSI(col.Name))
	b.WriteString(": ")
	if dt, err := catalog.DuckdbDataType(col.Type); err != nil {
		return err
	} else {
		b.WriteString(`'`)
		if col.Type.Type() == query.Type_ENUM {
			b.WriteString(`VARCHAR`)
		} else {
			b.WriteString(dt.Name())
		}
		b.WriteString(`'`)
	}
	return nil
}

// isUnderSecureFileDir ensures that fileStr is under secureFileDir or a subdirectory of secureFileDir, errors otherwise
// Copied from https://github.com/dolthub/go-mysql-server/blob/main/sql/rowexec/rel.go
func isUnderSecureFileDir(secureFileDir interface{}, fileStr string) error {
	if secureFileDir == nil || secureFileDir == "" {
		return nil
	}
	sStat, err := os.Stat(secureFileDir.(string))
	if err != nil {
		return err
	}
	fStat, err := os.Stat(filepath.Dir(fileStr))
	if err != nil {
		return err
	}
	if os.SameFile(sStat, fStat) {
		return nil
	}

	fileAbsPath, filePathErr := filepath.Abs(fileStr)
	if filePathErr != nil {
		return filePathErr
	}
	secureFileDirAbsPath, _ := filepath.Abs(secureFileDir.(string))
	if strings.HasPrefix(fileAbsPath, secureFileDirAbsPath) {
		return nil
	}
	return sql.ErrSecureFilePriv.New()
}
