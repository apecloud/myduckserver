package catalog

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/apecloud/myduckserver/adapter"
	"github.com/apecloud/myduckserver/configuration"
	"github.com/apecloud/myduckserver/mycontext"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	vectorfn "github.com/dolthub/go-mysql-server/sql/expression/function/vector"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
)

type Database struct {
	mu       *sync.RWMutex
	catalog  string
	name     string
	provider *DatabaseProvider
}

type ExtraViewInfo struct {
	TextDefinition      string `json:"text_definition,omitempty"`
	CreateViewStatement string `json:"create_view_statement,omitempty"`
	SqlMode             string `json:"sql_mode,omitempty"`
}

var _ sql.Database = (*Database)(nil)
var _ sql.TableCreator = (*Database)(nil)
var _ sql.TableDropper = (*Database)(nil)
var _ sql.TableRenamer = (*Database)(nil)
var _ sql.ViewDatabase = (*Database)(nil)
var _ sql.TriggerDatabase = (*Database)(nil)
var _ sql.CollatedDatabase = (*Database)(nil)
var _ sql.TemporaryTableCreator = (*Database)(nil)
var _ sql.StoredProcedureDatabase = (*Database)(nil)

func vectorGeneratedExpression(col *sql.Column, typ types.VectorType) (string, error) {
	fn, ok := col.Generated.Expr.(*vectorfn.StringToVector)
	if !ok {
		return "", fmt.Errorf("unsupported generated VECTOR expression: %s", col.Generated.Expr.String())
	}
	field, ok := fn.Child.(*expression.GetField)
	if !ok {
		return "", fmt.Errorf("unsupported STRING_TO_VECTOR generated argument: %s", fn.Child.String())
	}
	return fmt.Sprintf("STRING_TO_VECTOR(%s, %d)", QuoteIdentifierANSI(field.Name()), typ.Dimensions), nil
}

func NewDatabase(name string, catalogName string) *Database {
	return newDatabase(name, catalogName, nil)
}

// NewDatabaseWithProvider constructs a logical database bound to the owning
// provider. Protocol adapters that bypass DatabaseProvider.Database (notably
// PostgreSQL's direct parser path) must use this form so object-table
// materialization and physical-name resolution retain the DuckLake runtime.
func NewDatabaseWithProvider(name string, catalogName string, provider *DatabaseProvider) *Database {
	return newDatabase(name, catalogName, provider)
}

func newDatabase(name string, catalogName string, provider *DatabaseProvider) *Database {
	return &Database{
		mu:       &sync.RWMutex{},
		name:     name,
		catalog:  catalogName,
		provider: provider,
	}
}

// GetTableNames implements sql.Database.
func (d *Database) GetTableNames(ctx *sql.Context) ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	tbls, err := d.tablesInsensitive(ctx, "")
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(tbls))
	for _, tbl := range tbls {
		names = append(names, tbl.Name())
	}
	return names, nil
}

// GetTableInsensitive implements sql.Database.
func (d *Database) GetTableInsensitive(ctx *sql.Context, tblName string) (sql.Table, bool, error) {
	if tblName == "" {
		return nil, false, nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()

	tbls, err := d.tablesInsensitive(ctx, tblName)
	if err != nil {
		return nil, false, err
	}

	if len(tbls) == 0 {
		return nil, false, nil
	}
	return tbls[0], true, nil
}

func (d *Database) tablesInsensitive(ctx *sql.Context, name string) ([]*Table, error) {
	tables, err := d.findTables(ctx, name)
	if err != nil {
		ctx.GetLogger().WithFields(logrus.Fields{
			"catalog":  d.catalog,
			"database": d.name,
			"name":     name,
		}).WithError(err).Error("Failed to find tables")
		return nil, err
	}
	for _, t := range tables {
		if err := t.withSchema(ctx); err != nil {
			ctx.GetLogger().WithFields(logrus.Fields{
				"catalog":  d.catalog,
				"database": d.name,
				"name":     name,
				"table":    t.Name(),
			}).WithError(err).Error("Failed to get table schema")
			return nil, err
		}
	}
	return tables, nil
}

func (d *Database) findTables(ctx *sql.Context, name string) ([]*Table, error) {
	rows, err := adapter.QueryCatalog(ctx, `
		SELECT table_name, lower(table_name) AS name_key, has_primary_key, comment, temporary
		FROM duckdb_tables()
		WHERE ((database_name = ? AND schema_name = ?) OR temporary)
		  AND (? = '' OR lower(table_name) = lower(?))
		ORDER BY name_key, temporary DESC
	`, d.catalog, d.name, name, name)
	if err != nil {
		return nil, ErrDuckDB.New(err)
	}
	defer rows.Close()

	var tbls []*Table
	var shadowedName string
	for rows.Next() {
		var tblName, nameKey string
		var hasPrimaryKey, temporary bool
		var comment stdsql.NullString
		if err := rows.Scan(&tblName, &nameKey, &hasPrimaryKey, &comment, &temporary); err != nil {
			return nil, ErrDuckDB.New(err)
		}
		// A matching temporary table sorts before the permanent table with this key.
		if nameKey == shadowedName {
			continue
		}
		info := DecodeComment[ExtraTableInfo](comment.String)
		if temporary {
			if info.Meta.TemporaryDatabase == "" || info.Meta.TemporaryDatabase != d.name {
				continue
			}
			shadowedName = nameKey
		}
		t := NewTable(d, tblName, hasPrimaryKey).withComment(info)
		t.temporary = temporary
		tbls = append(tbls, t)
	}
	if err := rows.Err(); err != nil {
		return nil, ErrDuckDB.New(err)
	}

	return tbls, nil
}

// Name implements sql.Database.
func (d *Database) Name() string {
	return d.name
}

func (d *Database) createAllTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string, storage TableStorageSelection, temporary bool) error {
	if err := storage.Validate(); err != nil {
		return err
	}
	if temporary && storage.IsObjectStorage() {
		return fmt.Errorf("%w: temporary tables cannot use object storage", ErrInvalidTableStorage)
	}
	if storage.Kind == "" {
		storage = DefaultTableStorageSelection()
	}
	if storage.IsObjectStorage() {
		return d.createObjectTable(ctx, name, schema, collation, comment, storage)
	}
	return d.createLocalTable(ctx, name, schema, collation, comment, storage, temporary)
}

// createLocalTable materializes the managed shadow table. Object tables use
// the same path after their physical DuckLake relation has been created; the
// shadow is intentionally empty and exists only for GMS schema/comment
// discovery.
func (d *Database) createLocalTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string, storage TableStorageSelection, temporary bool) error {
	execer, _, _, release, err := adapter.GetExecutionSnapshotWithLease(ctx)
	if err != nil {
		return err
	}
	defer release()
	return d.createLocalTableWithExecutor(ctx, name, schema, collation, comment, storage, temporary, execer)
}

func (d *Database) createLocalTableWithExecutor(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string, storage TableStorageSelection, temporary bool, execer adapter.SQLExecutor) error {
	if execer == nil {
		return fmt.Errorf("table creation executor is unavailable")
	}
	var columns []string
	var columnCommentSQLs []string
	var fullTableName string

	if temporary {
		fullTableName = FullTableName("temp", "main", name)
	} else {
		fullTableName = FullTableName(d.catalog, d.name, name)
	}

	var sequenceName, fullSequenceName string

	for _, col := range schema.Schema {
		typ, err := DuckdbDataType(col.Type)
		if err != nil {
			return err
		}
		colDef := fmt.Sprintf(`"%s" %s`, col.Name, typ.name)
		vectorType, isVector := col.Type.(types.VectorType)
		generatedVector := isVector && col.Generated != nil
		if generatedVector {
			generatedExpr, err := vectorGeneratedExpression(col, vectorType)
			if err != nil {
				return err
			}
			typ.mysql.Generated = col.Generated.Expr.String()
			typ.mysql.Virtual = col.Virtual
			typ.mysql.Nullable = new(bool)
			*typ.mysql.Nullable = col.Nullable
			colDef += " GENERATED ALWAYS AS (" + generatedExpr + ")"
		} else {
			if col.Nullable {
				colDef += " NULL"
			} else {
				colDef += " NOT NULL"
			}
			if isVector {
				colDef += fmt.Sprintf(` CHECK (octet_length("%s") = %d)`, col.Name, vectorType.Dimensions*4)
			}
		}

		if col.Default != nil {
			typ.mysql.Default = col.Default.String()
			defaultExpr, err := parseDefaultValue(typ.mysql.Default)
			if err != nil {
				return err
			}
			colDef += " DEFAULT " + defaultExpr
		} else if col.AutoIncrement {
			typ.mysql.AutoIncrement = true

			// Generate a random sequence name.
			// TODO(fan): Drop the sequence when the table is dropped or the column is removed.
			uuid, err := uuid.NewRandom()
			if err != nil {
				return err
			}
			sequenceName = SequenceNamePrefix + uuid.String()
			if temporary {
				fullSequenceName = `temp.main."` + sequenceName + `"`
			} else {
				fullSequenceName = InternalSchemas.SYS.Schema + `."` + sequenceName + `"`
			}

			defaultExpr := `nextval('` + fullSequenceName + `')`
			colDef += " DEFAULT " + defaultExpr
		}

		columns = append(columns, colDef)

		var fullColumnName string

		if temporary {
			fullColumnName = FullColumnName("temp", "main", name, col.Name)
		} else {
			fullColumnName = FullColumnName(d.catalog, d.name, name, col.Name)
		}

		if col.Comment != "" || typ.mysql.Name != "" || col.Default != nil {
			columnCommentSQLs = append(columnCommentSQLs,
				fmt.Sprintf(`COMMENT ON COLUMN %s IS '%s'`, fullColumnName,
					NewCommentWithMeta(col.Comment, typ.mysql).Encode()))
		}
	}

	var b strings.Builder
	b.Grow(256)

	if sequenceName != "" {
		b.WriteString(`CREATE `)
		if temporary {
			b.WriteString(`TEMP SEQUENCE "`)
			b.WriteString(sequenceName)
			b.WriteString(`"`)
		} else {
			b.WriteString(`SEQUENCE `)
			b.WriteString(fullSequenceName)
		}
		b.WriteString(`;`)
	}

	if temporary {
		b.WriteString(fmt.Sprintf(`CREATE TEMP TABLE %s (%s`, name, strings.Join(columns, ", ")))
	} else {
		b.WriteString(fmt.Sprintf(`CREATE TABLE %s (%s`, fullTableName, strings.Join(columns, ", ")))
	}

	var primaryKeys []string
	for _, pkord := range schema.PkOrdinals {
		primaryKeys = append(primaryKeys, schema.Schema[pkord].Name)
	}

	withoutIndex := isIndexCreationDisabled(ctx)

	// https://github.com/apecloud/myduckserver/issues/272
	if len(primaryKeys) > 0 && !withoutIndex {
		b.WriteString(fmt.Sprintf(", PRIMARY KEY (%s)", strings.Join(primaryKeys, ", ")))
	}

	b.WriteString(")")

	// Add comment to the table
	info := ExtraTableInfo{
		Collation:  collation,
		PkOrdinals: schema.PkOrdinals,
		Replicated: withoutIndex,
		Sequence:   fullSequenceName,
		Checks:     nil,
		Storage:    storage.Kind,
	}
	if temporary {
		info.TemporaryDatabase = d.name
	}
	b.WriteString(fmt.Sprintf(
		"; COMMENT ON TABLE %s IS '%s'",
		fullTableName,
		NewCommentWithMeta(comment, info).Encode(),
	))

	// Add column comments
	for _, s := range columnCommentSQLs {
		b.WriteString(";")
		b.WriteString(s)
	}

	ddl := b.String()

	if logger := ctx.GetLogger(); logger.Logger.GetLevel() >= logrus.DebugLevel {
		logger.WithField("DuckSQL", ddl).Debug("Executing DDL")
	}

	_, err := execer.ExecContext(ctx, ddl)
	if err != nil {
		if IsDuckDBTableAlreadyExistsError(err) {
			return sql.ErrTableAlreadyExists.New(name)
		}
		return ErrDuckDB.New(err)
	}

	return nil
}

func isIndexCreationDisabled(ctx *sql.Context) bool {
	if !configuration.IsReplicationWithoutIndex() {
		return false
	}
	if mycontext.IsReplicationQuery(ctx) {
		return true
	}
	_, vv, ok := sql.SystemVariables.GetGlobal("replica_is_loading_snapshot")
	if !ok {
		return false
	}
	if b, ok := vv.(int8); ok {
		return b != 0
	}
	return false
}

// CreateTable implements sql.TableCreator.
func (d *Database) CreateTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	storage := DefaultTableStorageSelection()
	if selected, ok := TableStorageSelectionFromContext(ctx); ok {
		storage = selected
	}
	return d.createAllTable(ctx, name, schema, collation, comment, storage, false)
}

// CreateTableWithStorage is the explicit catalog boundary for protocol
// adapters that already normalized a table selector. It is intentionally
// limited to selection propagation and metadata; object-table physical
// routing is owned by the follow-up storage implementation.
func (d *Database) CreateTableWithStorage(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string, storage TableStorageSelection) error {
	if err := storage.Validate(); err != nil {
		return err
	}
	if err := SetTableStorageSelection(ctx, storage); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.createAllTable(ctx, name, schema, collation, comment, storage, false)
}

// RecordTableStorageSelection updates the managed table metadata for a table
// created by a protocol path that bypasses sql.TableCreator (currently the
// PostgreSQL handler). It preserves the user-visible table comment and makes
// the selection available after a fresh catalog reload.
func (d *Database) RecordTableStorageSelection(ctx *sql.Context, name string, storage TableStorageSelection) error {
	if storage.IsObjectStorage() {
		_, activeTx := adapter.TryGetTxnBinding(ctx)
		if activeTx == nil {
			conn, tx, release, err := adapter.GetCatalogTxnExecutionSnapshotWithLease(ctx, nil)
			if err != nil {
				return err
			}
			defer release()
			execer := adapter.SQLExecutor(tx)
			operationErr := d.recordTableStorageSelectionWithExecutor(ctx, name, storage, execer, conn)
			if operationErr != nil {
				_, _, rollbackErr := adapter.FinalizeRollback(ctx, tx)
				return errors.Join(operationErr, rollbackErr)
			}
			return adapter.FinalizeCommit(ctx, tx)
		}
	}
	execer, conn, _, release, err := adapter.GetCatalogExecutionSnapshotWithLease(ctx)
	if err != nil {
		return err
	}
	defer release()
	return d.recordTableStorageSelectionWithExecutor(ctx, name, storage, execer, conn)
}

// RecordTableStorageSelectionWithExecutor updates managed table metadata
// through an executor/connection pair that the caller already captured. PG
// protocol execution holds that snapshot across the statement (and often its
// result iterator), so reacquiring it here can deadlock behind a pending pool
// shutdown writer. Callers using this method own any surrounding transaction;
// this method deliberately does not open a second scoped transaction.
func (d *Database) RecordTableStorageSelectionWithExecutor(
	ctx *sql.Context,
	name string,
	storage TableStorageSelection,
	execer adapter.SQLExecutor,
	conn *stdsql.Conn,
) error {
	return d.recordTableStorageSelectionWithExecutor(ctx, name, storage, execer, conn)
}

func (d *Database) recordTableStorageSelectionWithExecutor(
	ctx *sql.Context,
	name string,
	storage TableStorageSelection,
	execer adapter.SQLExecutor,
	conn *stdsql.Conn,
) error {
	if err := storage.Validate(); err != nil {
		return err
	}
	if d.catalog == "temp" && storage.IsObjectStorage() {
		return fmt.Errorf("%w: temporary tables cannot use object storage", ErrInvalidTableStorage)
	}
	// Keep the PostgreSQL parser bridge's disabled-service contract aligned
	// with the ordinary MySQL object-table path.  The bridge runs after the
	// logical shadow CREATE, so it cannot rely on createObjectTable's earlier
	// configuration guard.
	if storage.IsObjectStorage() && (d.provider == nil || d.provider.duckLake == nil) {
		return fmt.Errorf("%w: DuckLake service configuration is disabled", ErrInvalidTableStorage)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if execer == nil {
		return fmt.Errorf("table storage metadata executor is unavailable")
	}

	if storage.IsObjectStorage() {
		// Both the ordinary catalog boundary and the PostgreSQL parser bridge must
		// create the physical relation. The bridge supplies an executor-affine
		// snapshot and deliberately skips opening a second scoped transaction, but
		// that must not turn metadata publication into a shadow-only operation.
		if err := d.materializeObjectTableWithExecutor(ctx, name, execer, conn); err != nil {
			return err
		}
		if err := d.provider.EnsureDuckLakeConnectionWithExecutor(ctx, execer, conn); err != nil {
			return err
		}
	}

	rows, err := execer.QueryContext(ctx, `
		SELECT comment
		FROM duckdb_tables()
		WHERE database_name = ? AND schema_name = ? AND table_name = ?
	`, d.catalog, d.name, name)
	if err != nil {
		return ErrDuckDB.New(err)
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return ErrDuckDB.New(err)
		}
		_ = rows.Close()
		return sql.ErrTableNotFound.New(name)
	}

	var rawComment stdsql.NullString
	if err := rows.Scan(&rawComment); err != nil {
		_ = rows.Close()
		return ErrDuckDB.New(err)
	}
	if err := rows.Close(); err != nil {
		return ErrDuckDB.New(err)
	}
	comment := DecodeComment[ExtraTableInfo](rawComment.String)
	info := comment.Meta
	info.Storage = storage.Kind
	encoded := NewCommentWithMeta(comment.Text, info).Encode()
	_, err = execer.ExecContext(ctx, fmt.Sprintf(`COMMENT ON TABLE %s IS '%s'`, FullTableName(d.catalog, d.name, name), encoded))
	if err != nil {
		if storage.IsObjectStorage() {
			d.dropLakeRelation(nil, nil, ctx, d.objectPhysicalTableName(name))
		}
		return ErrDuckDB.New(err)
	}
	return nil
}

// CreateTemporaryTable implements sql.CreateTemporaryTable.
func (d *Database) CreateTemporaryTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	storage := DefaultTableStorageSelection()
	if selected, ok := TableStorageSelectionFromContext(ctx); ok {
		storage = selected
	}
	return d.createAllTable(ctx, name, schema, collation, "", storage, true)
}

// DropTable implements sql.TableDropper.
func (d *Database) DropTable(ctx *sql.Context, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	execer, conn, _, release, err := adapter.GetExecutionSnapshotWithLease(ctx)
	if err != nil {
		return err
	}
	defer release()
	physical := FullTableName(d.catalog, d.name, name)
	object := false
	if d.provider != nil && d.provider.duckLake != nil {
		if resolved, found, err := d.provider.ObjectTableNameWithExecutor(ctx, execer, d.catalog, d.name, name); err != nil {
			return err
		} else if found {
			physical, object = resolved, true
			if err := d.provider.EnsureDuckLakeConnectionWithExecutor(ctx, execer, conn); err != nil {
				return err
			}
		}
	}

	_, err = execer.ExecContext(ctx, fmt.Sprintf(`DROP TABLE %s`, physical))

	if err != nil {
		if IsDuckDBTableNotFoundError(err) {
			return sql.ErrTableNotFound.New(name)
		}
		return ErrDuckDB.New(err)
	}
	if object {
		// The local relation is a schema/comment shadow only. Remove it after
		// the lake relation so a failed physical drop never hides live data.
		if _, err := execer.ExecContext(ctx, fmt.Sprintf(`DROP TABLE %s`, FullTableName(d.catalog, d.name, name))); err != nil && !IsDuckDBTableNotFoundError(err) {
			return ErrDuckDB.New(err)
		}
	}
	return nil
}

// RenameTable implements sql.TableRenamer.
func (d *Database) RenameTable(ctx *sql.Context, oldName string, newName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	execer, conn, _, release, err := adapter.GetExecutionSnapshotWithLease(ctx)
	if err != nil {
		return err
	}
	defer release()
	physical := FullTableName(d.catalog, d.name, oldName)
	object := false
	if d.provider != nil && d.provider.duckLake != nil {
		if resolved, found, err := d.provider.ObjectTableNameWithExecutor(ctx, execer, d.catalog, d.name, oldName); err != nil {
			return err
		} else if found {
			physical, object = resolved, true
			if err := d.provider.EnsureDuckLakeConnectionWithExecutor(ctx, execer, conn); err != nil {
				return err
			}
		}
	}

	_, err = execer.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s RENAME TO %s`, physical, QuoteIdentifierANSI(newName)))
	if err != nil {
		if IsDuckDBTableNotFoundError(err) {
			return sql.ErrTableNotFound.New(oldName)
		}
		if IsDuckDBTableAlreadyExistsError(err) {
			return sql.ErrTableAlreadyExists.New(newName)
		}
		return ErrDuckDB.New(err)
	}
	if object {
		if _, err := execer.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s RENAME TO %s`, FullTableName(d.catalog, d.name, oldName), QuoteIdentifierANSI(newName))); err != nil {
			return ErrDuckDB.New(err)
		}
	}
	return nil
}

// extractViewDefinitions is a helper function to extract view definitions from DuckDB
func (d *Database) extractViewDefinitions(ctx *sql.Context, schemaName string, viewName string) ([]sql.ViewDefinition, error) {
	execer, _, _, release, err := adapter.GetCatalogExecutionSnapshotWithLease(ctx)
	if err != nil {
		return nil, ErrDuckDB.New(err)
	}
	defer release()

	fromViews := `
		FROM duckdb_views()
		WHERE schema_name = ? AND NOT internal
	`
	args := []any{schemaName}

	if viewName != "" {
		fromViews += " AND view_name = ?"
		args = append(args, viewName)

		// DuckDB constructs view SQL when it is projected, even on a named miss.
		var name string
		err := execer.QueryRowContext(ctx, "SELECT view_name"+fromViews+" LIMIT 1", args...).Scan(&name)
		if errors.Is(err, stdsql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, ErrDuckDB.New(err)
		}
	}

	rows, err := execer.QueryContext(ctx, "SELECT DISTINCT view_name, sql, comment"+fromViews, args...)
	if err != nil {
		return nil, ErrDuckDB.New(err)
	}
	defer rows.Close()

	var views []sql.ViewDefinition
	for rows.Next() {
		var name, createViewStmt string
		var comment stdsql.NullString
		if err := rows.Scan(&name, &createViewStmt, &comment); err != nil {
			return nil, ErrDuckDB.New(err)
		}

		// Skip system views directly
		if IsSystemView(name) {
			continue
		}

		views = append(views, viewDefinitionFromMetadata(name, schemaName, createViewStmt, comment.String))
	}
	if err := rows.Err(); err != nil {
		return nil, ErrDuckDB.New(err)
	}
	return views, nil
}

func viewDefinitionFromMetadata(name, schemaName, createViewStmt, encodedComment string) sql.ViewDefinition {
	view := sql.ViewDefinition{
		Name:                name,
		CreateViewStatement: createViewStmt,
		SchemaName:          schemaName,
	}

	meta := DecodeComment[ExtraViewInfo](encodedComment).Meta
	if meta.CreateViewStatement != "" && meta.TextDefinition != "" && sql.NewSqlModeFromString(meta.SqlMode).AnsiQuotes() {
		view.TextDefinition = meta.TextDefinition
		view.CreateViewStatement = meta.CreateViewStatement
		view.SqlMode = meta.SqlMode
	}

	return view
}

// AllViews implements sql.ViewDatabase.
func (d *Database) AllViews(ctx *sql.Context) ([]sql.ViewDefinition, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	return d.extractViewDefinitions(ctx, d.name, "")
}

// GetViewDefinition implements sql.ViewDatabase.
func (d *Database) GetViewDefinition(ctx *sql.Context, viewName string) (sql.ViewDefinition, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	views, err := d.extractViewDefinitions(ctx, d.name, viewName)
	if err != nil {
		return sql.ViewDefinition{}, false, err
	}

	if len(views) == 0 {
		return sql.ViewDefinition{}, false, nil
	}

	return views[0], true, nil
}

// CreateView implements sql.ViewDatabase.
func (d *Database) CreateView(ctx *sql.Context, name string, selectStatement string, createViewStmt string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	statement := fmt.Sprintf(`USE %s; CREATE VIEW "%s" AS %s`, FullSchemaName(d.catalog, d.name), name, selectStatement)
	sqlMode := sql.LoadSqlMode(ctx)
	if sqlMode.AnsiQuotes() {
		meta := ExtraViewInfo{
			TextDefinition:      selectStatement,
			CreateViewStatement: createViewStmt,
			SqlMode:             sqlMode.String(),
		}
		statement += fmt.Sprintf(`; COMMENT ON VIEW %s IS '%s'`,
			FullTableName(d.catalog, d.name, name), NewCommentWithMeta("", meta).Encode())
	}

	_, err := adapter.Exec(ctx, statement)
	if err != nil {
		return ErrDuckDB.New(err)
	}
	return nil
}

// DropView implements sql.ViewDatabase.
func (d *Database) DropView(ctx *sql.Context, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	_, err := adapter.Exec(ctx, fmt.Sprintf(`USE %s; DROP VIEW "%s"`, FullSchemaName(d.catalog, d.name), name))
	if err != nil {
		if IsDuckDBViewNotFoundError(err) {
			return sql.ErrViewDoesNotExist.New(name)
		}
		return ErrDuckDB.New(err)
	}
	return nil
}

// CreateTrigger implements sql.TriggerDatabase.
func (d *Database) CreateTrigger(ctx *sql.Context, definition sql.TriggerDefinition) error {
	return sql.ErrTriggersNotSupported.New(d.name)
}

// DropTrigger implements sql.TriggerDatabase.
func (d *Database) DropTrigger(ctx *sql.Context, name string) error {
	return sql.ErrTriggersNotSupported.New(d.name)
}

// GetTriggers implements sql.TriggerDatabase.
func (d *Database) GetTriggers(ctx *sql.Context) ([]sql.TriggerDefinition, error) {
	return nil, nil
}

// GetStoredProcedure implements sql.StoredProcedureDatabase.
// Routines are not hosted in DuckDB; SHOW FUNCTION STATUS should be empty.
func (d *Database) GetStoredProcedure(ctx *sql.Context, name string) (sql.StoredProcedureDetails, bool, error) {
	return sql.StoredProcedureDetails{}, false, nil
}

// GetStoredProcedures implements sql.StoredProcedureDatabase.
func (d *Database) GetStoredProcedures(ctx *sql.Context) ([]sql.StoredProcedureDetails, error) {
	return nil, nil
}

// SaveStoredProcedure implements sql.StoredProcedureDatabase.
func (d *Database) SaveStoredProcedure(ctx *sql.Context, spd sql.StoredProcedureDetails) error {
	return sql.ErrStoredProceduresNotSupported.New(d.name)
}

// DropStoredProcedure implements sql.StoredProcedureDatabase.
func (d *Database) DropStoredProcedure(ctx *sql.Context, name string) error {
	return sql.ErrStoredProceduresNotSupported.New(d.name)
}

// GetCollation implements sql.CollatedDatabase.
func (d *Database) GetCollation(ctx *sql.Context) sql.CollationID {
	return sql.Collation_Default
}

// SetCollation implements sql.CollatedDatabase.
func (d *Database) SetCollation(ctx *sql.Context, collation sql.CollationID) error {
	return nil
}

// CopyTableData implements sql.TableCopierDatabase interface.
func (d *Database) CopyTableData(ctx *sql.Context, sourceTable string, destinationTable string) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	execer, conn, _, release, err := adapter.GetExecutionSnapshotWithLease(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	sourceName := FullTableName(d.catalog, d.name, sourceTable)
	destinationName := FullTableName(d.catalog, d.name, destinationTable)
	if d.provider != nil && d.provider.duckLake != nil {
		if resolved, found, err := d.provider.ObjectTableNameWithExecutor(ctx, execer, d.catalog, d.name, sourceTable); err != nil {
			return 0, err
		} else if found {
			sourceName = resolved
			if err := d.provider.EnsureDuckLakeConnectionWithExecutor(ctx, execer, conn); err != nil {
				return 0, err
			}
		}
		if resolved, found, err := d.provider.ObjectTableNameWithExecutor(ctx, execer, d.catalog, d.name, destinationTable); err != nil {
			return 0, err
		} else if found {
			destinationName = resolved
			if err := d.provider.EnsureDuckLakeConnectionWithExecutor(ctx, execer, conn); err != nil {
				return 0, err
			}
		}
	}

	// Use INSERT INTO ... SELECT to copy data
	sql := `INSERT INTO ` + destinationName + ` SELECT * FROM ` + sourceName

	res, err := execer.ExecContext(ctx, sql)
	if err != nil {
		return 0, ErrDuckDB.New(err)
	}

	// Get count of affected rows
	count, err := res.RowsAffected()
	if err != nil {
		return 0, ErrDuckDB.New(err)
	}

	return uint64(count), nil
}
