package backend

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"

	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestDecodeLoadData(t *testing.T) {
	for _, test := range []struct {
		name, input, want string
		sep, quote, line  string
		ignore            int64
	}{
		{"trailing escape", "a\\", "\"a\\\"\n", "\t", "", "\n", 0},
		{"empty input", "", "", "\t", "", "\n", 0},
		{"empty fields", "\n\t", "\"\"\n\"\",\"\"\n", "\t", "", "\n", 0},
		{"null and escaped N", `\N,\\N,x\N,\Nx,N,NULL`, "NULL,\"\\N\",\"xN\",\"Nx\",\"N\",\"NULL\"\n", ",", "", "\n", 0},
		{"unknown and controls", `\q\0\b\n\r\t\Z`, "\"q\x00\b\n\r\t\x1a\"\n", "\t", "", "\n", 0},
		{"enclosures", "\"a\"\"b\"|\"c\\\"d\"|\"e\"f\"|NULL|\"NULL\"|\"\\N\"\r\n", "\"a\"\"b\",\"c\"\"d\",\"e\"\"f\",NULL,\"NULL\",NULL\n", "|", "\"", "\r\n", 0},
		{"unfinished enclosure at EOF", "\"abc", "\"\"\"abc\"\n", ",", "\"", "\n", 0},
		{"backslash enclosure", `\a\\b\|\x\n\`, "\"a\\b\",\"x\\n\"\n", "|", "\\", "\n", 0},
		{"ignore logical records", "a\\\nb|d\n\"e\nf\"|g\nx|y\n", "\"x\",\"y\"\n", "|", "\"", "\n", 2},
		{"split CRLF and lone CR", "a\\\r\nb|c\rd\r\n", "\"a\r\nb\",\"c\rd\"\n", "|", "", "\r\n", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			load := &plan.LoadData{FieldsTerminatedBy: test.sep, FieldsEnclosedBy: test.quote, LinesTerminatedBy: test.line, IgnoreNum: test.ignore}
			var out bytes.Buffer
			require.NoError(t, decodeLoadData(iotest.OneByteReader(strings.NewReader(test.input)), &out, load, loadDataMaxLineSize, 0))
			require.Equal(t, test.want, out.String())
		})
	}
}

func TestDecodeLoadDataCrossesBufferBoundary(t *testing.T) {
	prefix := strings.Repeat("x", 64*1024-1)
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\r\n"}
	var out bytes.Buffer
	require.NoError(t, decodeLoadData(strings.NewReader(prefix+"\\\ty\r\n"), &out, load, loadDataMaxLineSize, 0))
	require.Equal(t, "\""+prefix+"\ty\"\n", out.String())
}

func TestDecodeLoadDataReadError(t *testing.T) {
	want := errors.New("interrupted upload")
	in := io.MultiReader(strings.NewReader("1\tabc\n2\t\\"), iotest.ErrReader(want))
	require.ErrorIs(t, decodeLoadData(in, io.Discard, &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}, loadDataMaxLineSize, 0), want)
}

func TestDecodeLoadDataPeekError(t *testing.T) {
	load := &plan.LoadData{FieldsTerminatedBy: ",", FieldsEnclosedBy: "\"", LinesTerminatedBy: "\r\n"}
	for _, tc := range []struct{ name, prefix string }{
		{"CRLF", "a\r"},
		{"closing quote", "\"a\""},
		{"CRLF after closing quote", "\"a\"\r"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// TimeoutReader fails exactly once, on its second read, then returns EOF.
			src := iotest.TimeoutReader(strings.NewReader(tc.prefix))
			require.ErrorIs(t, decodeLoadData(src, io.Discard, load, loadDataMaxLineSize, 0), iotest.ErrTimeout)
		})
	}
}

func TestDecodeLoadDataFieldLimit(t *testing.T) {
	load := &plan.LoadData{FieldsTerminatedBy: ",", FieldsEnclosedBy: "\"", LinesTerminatedBy: "\n"}
	var out bytes.Buffer
	require.NoError(t, decodeLoadData(strings.NewReader("1234,abcd"), &out, load, 4, 0))
	require.Equal(t, "\"1234\",\"abcd\"\n", out.String())
	require.ErrorContains(t, decodeLoadData(strings.NewReader("\"abcd"), io.Discard, load, 4, 0), "field exceeds max_line_size (4 bytes)")
}

func TestDecodedLoadDataWritesInvalidCSVOnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.pipe")
	require.NoError(t, syscall.Mkfifo(path, 0600))
	want := errors.New("upload failed")
	input := io.MultiReader(strings.NewReader(strings.Repeat("1\n", 20000)), iotest.ErrReader(want))
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}
	var data []byte
	_, err := streamDecodedLoadData(t.Context(), input, func() {}, load, path, 4, 1, func(context.Context) (stdsql.Result, error) {
		var readErr error
		data, readErr = os.ReadFile(path)
		return nil, readErr
	})
	require.ErrorIs(t, err, want)
	require.True(t, bytes.HasPrefix(data, []byte("\"1\"\n")))
	require.True(t, bytes.HasSuffix(data, []byte("\n\"x\"!\n")))
}

func TestDecodedLoadDataAbortsFailedRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.pipe")
	require.NoError(t, syscall.Mkfifo(path, 0600))
	db, err := stdsql.Open("duckdb", "")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec("CREATE TABLE imported(i VARCHAR)")
	require.NoError(t, err)

	// Supply enough data for DuckDB to start inserting before the source fails.
	want := errors.New("upload failed")
	src := io.MultiReader(strings.NewReader(strings.Repeat("1234\n", 100000)), iotest.ErrReader(want))
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}
	for _, tc := range []struct {
		name  string
		input io.Reader
	}{
		{"upload error", src},
		{"oversized field", strings.NewReader(strings.Repeat("1\n", 100000) + "12345")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var insertErr error
			_, err := streamDecodedLoadData(t.Context(), tc.input, func() {}, load, path, 4, 1, func(context.Context) (stdsql.Result, error) {
				// Read to EOF even if the producer cancels, as can happen in autocommit.
				result, err := db.ExecContext(t.Context(), `INSERT INTO imported FROM read_csv(?,
					auto_detect=false, header=false, null_padding=false, new_line='\n', sep=',', quote='"',
					escape='"', nullstr='NULL', allow_quoted_nulls=false, parallel=true, columns={'i':'VARCHAR'})`, path)
				insertErr = err
				return result, err
			})
			if tc.name == "upload error" {
				require.ErrorIs(t, err, want)
			} else {
				require.ErrorContains(t, err, "field exceeds max_line_size (4 bytes)")
			}
			var count int
			require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM imported").Scan(&count))
			require.Zero(t, count)
			require.ErrorContains(t, insertErr, "CSV Error")
		})
	}
}

func TestDecodedLoadDataUnblocksOnBindError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.pipe")
	require.NoError(t, syscall.Mkfifo(path, 0600))
	want := errors.New("target missing")
	_, err := streamDecodedLoadData(t.Context(), strings.NewReader("1\n"), func() {}, &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}, path, loadDataMaxLineSize, 1, func(context.Context) (stdsql.Result, error) {
		return nil, want
	})
	require.ErrorIs(t, err, want)
}

func TestDecodeLoadDataPadsShortRows(t *testing.T) {
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}
	var out bytes.Buffer
	require.NoError(t, decodeLoadData(strings.NewReader("1\n2\t\n3"), &out, load, 4, 3))
	require.Equal(t, "\"1\",NULL,NULL\n\"2\",\"\",NULL\n\"3\",NULL,NULL\n", out.String())
}

func TestDecodeLoadDataPlainPrefixFallback(t *testing.T) {
	prefix := strings.Repeat("1\tplain\t1\n", 7000)
	expected := strings.Repeat("\"1\",\"plain\",\"1\"\n", 7000)
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}
	for _, tc := range []struct{ input, want string }{
		{"2\tx\\\ny\t2\n", "\"2\",\"x\ny\",\"2\"\n"},
		{"2\t\\N\t2", "\"2\",NULL,\"2\"\n"},
		{"2\tb\"c", "\"2\",\"b\"\"c\",NULL\n"},
		{"2\t" + strings.Repeat("w", 66000) + "\t2\n", "\"2\",\"" + strings.Repeat("w", 66000) + "\",\"2\"\n"},
	} {
		var out bytes.Buffer
		require.NoError(t, decodeLoadData(strings.NewReader(prefix+tc.input), &out, load, loadDataMaxLineSize, 3))
		require.Equal(t, expected+tc.want, out.String())
	}
}

func TestDecodeLoadDataFallbackAtBufferBoundary(t *testing.T) {
	const bufferSize = 64 * 1024
	load := &plan.LoadData{FieldsTerminatedBy: "\t", LinesTerminatedBy: "\n"}
	for _, tc := range []struct {
		name        string
		prefixBytes int
	}{
		{"special row starts at boundary", bufferSize},
		{"escaped newline crosses boundary", bufferSize - len("2\tx\\")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each plain record is four bytes. Place the fallback at the desired offset.
			prefix := strings.Repeat("1\ta\n", tc.prefixBytes/4)
			before := strings.Repeat("\"1\",\"a\"\n", tc.prefixBytes/4)
			require.Len(t, prefix, tc.prefixBytes)
			var out bytes.Buffer
			require.NoError(t, decodeLoadData(strings.NewReader(prefix+"2\tx\\\ny\n3\tend\n"), &out, load, loadDataMaxLineSize, 2))
			require.Equal(t, before+"\"2\",\"x\ny\"\n\"3\",\"end\"\n", out.String())
		})
	}
}
