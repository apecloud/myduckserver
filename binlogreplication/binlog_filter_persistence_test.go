package binlogreplication

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apecloud/myduckserver/adapter"
	"github.com/apecloud/myduckserver/catalog"
	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	repl "github.com/dolthub/go-mysql-server/sql/binlogreplication"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/require"
)

func newFilterTestController(t *testing.T) *myBinlogReplicaController {
	t.Helper()
	provider, err := catalog.NewDBProvider("", t.TempDir(), "myduck")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, provider.Close()) })
	engine := sqle.NewDefault(provider)
	engine.Analyzer.Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	ctx := newBinlogTestContext(provider, 1, "")
	t.Cleanup(func() { adapter.CloseConn(ctx) })

	controller := newMyBinlogReplicaController()
	controller.SetEngine(engine)
	controller.SetExecutionContext(ctx)
	return controller
}

func filterOption(name string, names ...string) repl.ReplicationOption {
	tables := make([]sql.UnresolvedTable, 0, len(names))
	for _, qualified := range names {
		db, table, ok := strings.Cut(qualified, ".")
		if !ok {
			db, table = "", qualified
		}
		tables = append(tables, plan.NewUnresolvedTable(table, db))
	}
	return repl.ReplicationOption{Name: name, Value: repl.TableNamesReplicationOptionValue{Value: tables}}
}

func TestReplicaFilterRoundTrip(t *testing.T) {
	c := newFilterTestController(t)
	require.NoError(t, c.SetReplicationFilterOptions(c.ctx, []repl.ReplicationOption{
		filterOption("REPLICATE_DO_DB", "Z", "A"), filterOption("REPLICATE_IGNORE_DB", "Y", "B"),
		filterOption("REPLICATE_DO_TABLE", "Z.Y", "A.X"), filterOption("REPLICATE_IGNORE_TABLE", "B.Q"),
	}))
	require.NoError(t, c.SetReplicationFilterOptions(c.ctx, []repl.ReplicationOption{
		filterOption("REPLICATE_IGNORE_TABLE", "Z.B", "A.A", "z.b"),
	}))
	path := replicaFiltersPath(c.engine)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.JSONEq(t, `{"version":1,"doDatabases":["a","z"],"ignoreDatabases":["b","y"],
		"doTables":["a.x","z.y"],"ignoreTables":["a.a","z.b"]}`, string(data))
	expected := c.filters.snapshot()

	// An invalid later option must leave both the file and live rules intact.
	require.Error(t, c.SetReplicationFilterOptions(c.ctx, []repl.ReplicationOption{
		filterOption("REPLICATE_DO_DB", "other"), filterOption("REPLICATE_IGNORE_TABLE", "unqualified"),
	}))
	unchanged, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, unchanged)
	require.Equal(t, expected, c.filters.snapshot())

	fresh := newMyBinlogReplicaController()
	fresh.SetEngine(c.engine)
	fresh.SetExecutionContext(c.ctx)
	require.NoError(t, fresh.AutoStart(c.ctx)) // no running marker
	require.Equal(t, expected, fresh.filters.snapshot())
	require.False(t, fresh.applier.IsRunning())
}

func TestReplicaFilterInvalidFileStopsAutoStart(t *testing.T) {
	c := newFilterTestController(t)
	require.NoError(t, persistReplicaRunningState(c.ctx, c.engine, running))
	path := replicaFiltersPath(c.engine)
	for _, invalid := range []string{`{`, `{"version":2}`, `{"version":1}`} {
		require.NoError(t, os.WriteFile(path, []byte(invalid), 0600))
		err := c.AutoStart(c.ctx)
		require.ErrorContains(t, err, path)
		require.False(t, c.applier.IsRunning())
	}
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "missing"), path))
	require.ErrorContains(t, c.AutoStart(c.ctx), path)
	require.False(t, c.applier.IsRunning())
}

func TestReplicaFilterResetAll(t *testing.T) {
	c := newFilterTestController(t)
	table := &mysql.TableMap{Database: "db01", Name: "ignored"}
	require.NoError(t, c.SetReplicationFilterOptions(c.ctx, []repl.ReplicationOption{
		filterOption("REPLICATE_IGNORE_TABLE", "db01.ignored"),
	}))
	path := replicaFiltersPath(c.engine)
	require.NoError(t, c.ResetReplica(c.ctx, false))
	require.FileExists(t, path)
	require.True(t, c.applier.filters.isTableFilteredOut(c.ctx, table))

	require.NoError(t, c.ResetReplica(c.ctx, true))
	require.NoFileExists(t, path)
	require.False(t, c.applier.filters.isTableFilteredOut(c.ctx, table))
	require.Same(t, c.filters, c.applier.filters)
}

func TestReplicaFilterWriteFailure(t *testing.T) {
	c := newFilterTestController(t)
	option := func(table string) []repl.ReplicationOption {
		return []repl.ReplicationOption{filterOption("REPLICATE_IGNORE_TABLE", table)}
	}
	require.NoError(t, c.SetReplicationFilterOptions(c.ctx, option("db01.ignored")))
	path := replicaFiltersPath(c.engine)
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Mkdir(path, 0700)) // force the final rename to fail, even as root
	require.Error(t, c.SetReplicationFilterOptions(c.ctx, option("db01.other")))
	require.True(t, c.applier.filters.isTableFilteredOut(c.ctx, &mysql.TableMap{Database: "db01", Name: "ignored"}))
	require.False(t, c.applier.filters.isTableFilteredOut(c.ctx, &mysql.TableMap{Database: "db01", Name: "other"}))
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1)
}
