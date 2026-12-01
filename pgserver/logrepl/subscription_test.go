package logrepl

import (
	"context"
	"database/sql"
	"testing"

	"github.com/apecloud/myduckserver/catalog"
	"github.com/apecloud/myduckserver/configuration"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/stretchr/testify/require"
)

func TestDuckLakeChecksPersistedSubscriptions(t *testing.T) {
	connector, err := duckdb.NewConnector("", nil)
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
		require.NoError(t, connector.Close())
	})

	ctx := context.Background()
	sub := catalog.InternalTables.PgSubscription
	_, err = db.Exec("CREATE SCHEMA " + sub.Schema + "; CREATE TABLE " + sub.QualifiedName() + " (" + sub.DDL + ")")
	require.NoError(t, err)
	require.NoError(t, CheckDuckLakeSubscriptions(ctx, db))
	_, err = db.Exec(sub.UpsertStmt(), "dormant", "", "", "", false)
	require.NoError(t, err)
	require.NoError(t, CheckDuckLakeSubscriptions(ctx, db))
	_, err = db.Exec(sub.UpsertStmt(), "active", "", "", "", true)
	require.NoError(t, err)
	require.ErrorIs(t, CheckDuckLakeSubscriptions(ctx, db), configuration.ErrDuckLakeReplication)
}
