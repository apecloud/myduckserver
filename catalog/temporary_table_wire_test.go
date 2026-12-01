package catalog

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"

	"github.com/apecloud/myduckserver/testutil"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMySQLTemporaryTableAfterUse(t *testing.T) {
	env := testutil.NewTestEnv()
	env.ExtraArgs = []string{"--loglevel=6"} // Trace the SQL sent to DuckDB.
	dir := testutil.CreateTestDir(t)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	require.NoError(t, testutil.StartDuckSqlServer(t, dir, nil, env))
	t.Cleanup(func() {
		require.NoError(t, env.MyDuckServer.Close())
		testutil.StopDuckSqlServer(t, env.DuckProcess)
	})

	ctx := context.Background()
	owner, err := env.MyDuckServer.Conn(ctx)
	require.NoError(t, err)
	defer owner.Close()
	observer, err := env.MyDuckServer.Conn(ctx)
	require.NoError(t, err)
	defer observer.Close()

	exec := func(conn *sql.Conn, query string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	checkValue := func(conn *sql.Conn, query string, want int) {
		t.Helper()
		var got int
		require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&got), query)
		assert.Equal(t, want, got, query)
	}
	checkRows := func(query string, want ...int) {
		t.Helper()
		rows, err := owner.QueryContext(ctx, query)
		require.NoError(t, err, query)
		defer rows.Close()
		var got []int
		for rows.Next() {
			var v int
			require.NoError(t, rows.Scan(&v))
			got = append(got, v)
		}
		require.NoError(t, rows.Err())
		require.ElementsMatch(t, want, got, query)
	}

	exec(owner, "CREATE DATABASE a")
	exec(owner, "CREATE DATABASE b")
	exec(owner, "USE a")
	exec(owner, "CREATE TEMPORARY TABLE t (v INT)")
	exec(owner, "INSERT INTO t VALUES (33)")
	exec(observer, "USE b")
	exec(observer, "CREATE TABLE t (v INT)")
	exec(observer, "INSERT INTO t VALUES (84)")
	exec(owner, "USE b")
	checkValue(owner, "SELECT SUM(v) FROM t", 84)
	checkValue(owner, "WITH t AS (SELECT v + 1 AS v FROM b.t) SELECT SUM(v) FROM t", 85)
	checkValue(owner, "WITH t AS (SELECT v + 1 AS v FROM b.t) SELECT SUM(x.v) FROM t AS x", 85)
	checkValue(owner, "SELECT 84 <=> x.t FROM (SELECT v AS t FROM b.t) AS x", 1)

	// The bare table in the outer scope is a known limitation. Protect the
	// CTE binding without making the outer result part of the contract.
	var outerSum, cteValue int
	require.NoError(t, owner.QueryRowContext(ctx,
		"SELECT (SELECT SUM(v) FROM t), (WITH t AS (SELECT 1 AS v) SELECT v FROM t)").Scan(&outerSum, &cteValue))
	t.Logf("mixed scopes returned (%d, %d)", outerSum, cteValue)
	require.Equal(t, 1, cteValue)

	exec(owner, "INSERT INTO t VALUES (7)")
	checkValue(observer, "SELECT SUM(v) FROM b.t", 91)
	checkValue(owner, "SELECT SUM(v) FROM a.t", 33)

	var stored, temporary int
	require.NoError(t, owner.QueryRowContext(ctx,
		"SELECT (SELECT SUM(v) FROM t), (SELECT SUM(v) FROM a.t)").Scan(&stored, &temporary))
	require.Equal(t, 91, stored)
	require.Equal(t, 33, temporary)
	checkRows("SELECT * FROM t", 7, 84)
	checkRows("TABLE t", 7, 84)

	exec(owner, "INSERT INTO t SELECT v FROM a.t")
	checkValue(observer, "SELECT SUM(v) FROM b.t", 124)
	checkValue(owner, "SELECT SUM(v) FROM a.t", 33)
	checkValue(owner, "WITH t AS (SELECT v + 1 AS v FROM a.t) SELECT SUM(v) FROM t", 34)
	checkValue(owner, "SELECT SUM(t.v) FROM b.t AS t", 124)

	// This connection has a temporary table, but none named t. Check the
	// actual pushdown SQL in addition to its result.
	exec(observer, "CREATE TEMPORARY TABLE other_name (v INT)")
	const unshadowed = "SELECT MAX(v) FROM t"
	checkValue(observer, unshadowed, 84)
	trace, err := os.ReadFile(env.DuckLogFilePath)
	require.NoError(t, err)
	require.True(t, strings.Contains(string(trace), `DuckSQL="`+unshadowed+`"`), "expected unchanged pushdown for %s", unshadowed)

	exec(owner, "USE a")
	checkValue(owner, "SELECT SUM(v) FROM t", 33)
	checkRows("TABLE t", 33)

	exec(observer, "DROP TABLE b.t")
	exec(owner, "USE b")
	for _, query := range []string{"SELECT SUM(v) FROM t", "INSERT INTO t VALUES (99)"} {
		_, err := owner.ExecContext(ctx, query)
		var missing *mysql.MySQLError
		require.ErrorAs(t, err, &missing, query)
		require.EqualValues(t, 1146, missing.Number, query)
	}
	checkValue(owner, "SELECT SUM(v) FROM a.t", 33)
}
