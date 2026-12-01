package catalog

import (
	stdsql "database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

func TestNamedViewMissReadsOnlyName(t *testing.T) {
	ctx, _, mock, lease := newCallsiteLeaseContext(t, 1)
	mock.ExpectQuery(`^SELECT view_name FROM duckdb_views\(\) .* LIMIT 1$`).
		WithArgs("main", "ordinary").
		WillReturnRows(sqlmock.NewRows([]string{"view_name"})).RowsWillBeClosed()
	_, found, err := NewDatabase("main", "memory").GetViewDefinition(ctx, "ordinary")
	require.NoError(t, err)
	require.False(t, found)
	require.NoError(t, mock.ExpectationsWereMet())
	lease.requireReleasedOnce(t)
}

func TestNamedViewDefinition(t *testing.T) {
	store, err := stdsql.Open("duckdb", "")
	require.NoError(t, err)
	defer store.Close()
	conn, err := store.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	ctx := sql.NewContext(t.Context(), sql.WithSession(&transactionTestSession{
		Session: memory.NewSession(sql.NewBaseSession(), nil), conn: conn,
	}))
	exec := func(query string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query)
		require.NoError(t, err)
	}
	exec("CREATE SCHEMA s")
	exec("CREATE TABLE s.ordinary (id INT)")
	exec("CREATE VIEW s.MiXeD AS SELECT 1 AS x")
	exec("CREATE VIEW s.duckdb_tables AS SELECT 0 AS x")

	var internalName string
	require.NoError(t, conn.QueryRowContext(ctx, `SELECT view_name FROM duckdb_views()
		WHERE schema_name = 'information_schema' AND internal LIMIT 1`).Scan(&internalName))
	for _, miss := range []struct{ schema, name string }{
		{"s", "ordinary"}, {"s", "mixed"}, {"s", "duckdb_tables"}, {"information_schema", internalName},
	} {
		_, found, err := NewDatabase(miss.schema, "memory").GetViewDefinition(ctx, miss.name)
		require.NoError(t, err)
		require.False(t, found, "%s.%s", miss.schema, miss.name)
	}

	db := NewDatabase("s", "memory")
	lookup := func() sql.ViewDefinition {
		t.Helper()
		view, found, err := db.GetViewDefinition(ctx, "MiXeD")
		require.NoError(t, err)
		require.True(t, found)
		return view
	}
	var definition string
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT sql FROM duckdb_views() WHERE schema_name = 's' AND view_name = 'MiXeD'").Scan(&definition))
	require.Equal(t, sql.ViewDefinition{Name: "MiXeD", SchemaName: "s", CreateViewStatement: definition}, lookup())

	// The definition query spans attached catalogs and leaves the order of duplicate names unspecified.
	exec("ATTACH ':memory:' AS other")
	exec("CREATE SCHEMA other.s")
	exec("CREATE VIEW other.s.MiXeD AS SELECT 2 AS x")
	views, err := db.AllViews(ctx)
	require.NoError(t, err)
	require.Len(t, views, 2)
	require.Contains(t, views, lookup())
	exec("DROP VIEW memory.s.MiXeD")
	require.Contains(t, lookup().CreateViewStatement, "SELECT 2")
}

func TestViewDefinitionFromMetadata(t *testing.T) {
	meta := ExtraViewInfo{
		TextDefinition:      `select public_keys."public" from public_keys`,
		CreateViewStatement: "CREATE VIEW `view1` AS select public_keys.\"public\" from public_keys",
		SqlMode:             "ANSI_QUOTES",
	}
	comment := NewCommentWithMeta("", meta).Encode()

	actual := viewDefinitionFromMetadata("view1", "mydb", "CREATE VIEW normalized", comment)
	require.Equal(t, sql.ViewDefinition{
		Name:                "view1",
		TextDefinition:      meta.TextDefinition,
		CreateViewStatement: meta.CreateViewStatement,
		SqlMode:             meta.SqlMode,
		SchemaName:          "mydb",
	}, actual)
}

func TestViewDefinitionFromMetadataFallsBackForLegacyViews(t *testing.T) {
	expected := sql.ViewDefinition{
		Name:                "view1",
		CreateViewStatement: "CREATE VIEW normalized",
		SchemaName:          "mydb",
	}

	t.Run("no comment", func(t *testing.T) {
		actual := viewDefinitionFromMetadata("view1", "mydb", "CREATE VIEW normalized", "")
		require.Equal(t, expected, actual)
	})

	t.Run("user comment", func(t *testing.T) {
		actual := viewDefinitionFromMetadata("view1", "mydb", "CREATE VIEW normalized", "user supplied comment")
		require.Equal(t, expected, actual)
	})

	t.Run("non ANSI internal metadata", func(t *testing.T) {
		meta := ExtraViewInfo{
			TextDefinition:      "SELECT * FROM t",
			CreateViewStatement: "CREATE VIEW `view1` AS SELECT * FROM t",
			SqlMode:             "ONLY_FULL_GROUP_BY",
		}
		actual := viewDefinitionFromMetadata("view1", "mydb", "CREATE VIEW normalized", NewCommentWithMeta("", meta).Encode())
		require.Equal(t, expected, actual)
	})
}
