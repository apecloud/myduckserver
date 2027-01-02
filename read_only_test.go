package main

import (
	"context"
	"database/sql"
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apecloud/myduckserver/testutil"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func startReadOnlyServer(t *testing.T, args ...string) (*testutil.TestEnv, *pgx.Conn) {
	t.Helper()
	env := testutil.NewTestEnv()
	wd, err := os.Getwd()
	require.NoError(t, err)
	env.OriginalWorkingDir = filepath.Join(wd, "pgserver")
	env.ExtraArgs = append([]string{"--read-only"}, args...)
	dir := testutil.CreateTestDir(t)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "duck"), 0700))
	db, err := sql.Open("duckdb", filepath.Join(dir, "duck", "myduck.db"))
	require.NoError(t, err)
	_, err = db.Exec("CREATE SCHEMA metrics; CREATE TABLE metrics.samples AS SELECT i FROM range(10001) t(i)")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.NoError(t, testutil.StartDuckSqlServer(t, dir, nil, env))
	t.Cleanup(func() {
		env.MyDuckServer.Close()
		testutil.StopDuckSqlServer(t, env.DuckProcess)
	})
	pg, err := pgx.Connect(context.Background(), "postgresql://postgres@127.0.0.1:"+strconv.Itoa(env.DuckPgPort)+"/postgres")
	require.NoError(t, err)
	t.Cleanup(func() { pg.Close(context.Background()) })
	return env, pg
}

func TestReadOnlyProtocols(t *testing.T) {
	flightPort := strconv.Itoa(testutil.FindFreePort())
	testEnv, pgConn := startReadOnlyServer(t, "--flightsql-host=127.0.0.1", "--flightsql-port="+flightPort)
	client, err := flightsql.NewClient("127.0.0.1:"+flightPort, nil, nil, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer client.Close()
	assertReadOnlyError := func(err error) {
		require.Error(t, err)
		require.Contains(t, strings.ToLower(err.Error()), "read only")
	}

	_, err = testEnv.MyDuckServer.Exec("SELECT 1")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("INSERT INTO missing_table VALUES (1)")
	assertReadOnlyError(err)
	_, err = testEnv.MyDuckServer.Exec("CREATE TABLE blocked_table (id INT)")
	assertReadOnlyError(err)
	_, err = testEnv.MyDuckServer.Exec("CREATE OR REPLACE TABLE blocked_replace (id INT)")
	assertReadOnlyError(err)

	ctx := context.Background()
	_, err = pgConn.Exec(ctx, "SELECT 1")
	require.NoError(t, err)
	_, err = pgConn.Exec(ctx, "INSERT INTO missing_table VALUES (1)")
	assertReadOnlyError(err)
	_, err = pgConn.Exec(ctx, "CREATE TABLE blocked_table (id INT)")
	assertReadOnlyError(err)
	_, err = pgConn.Exec(ctx, "CREATE OR REPLACE TABLE blocked_replace (id INT)")
	assertReadOnlyError(err)
	multi, err := sql.Open("mysql", "root@tcp(127.0.0.1:"+strconv.Itoa(testEnv.DuckPort)+")/?multiStatements=true")
	require.NoError(t, err)
	defer multi.Close()
	aliases := []string{
		"WITH query(i) AS (SELECT 1) SELECT i FROM query",
		"SELECT * FROM (SELECT 1) AS query(i)", "SELECT * FROM (SELECT 1) query(i)",
	}
	for _, q := range aliases {
		var result int
		require.NoError(t, testEnv.MyDuckServer.QueryRow(q).Scan(&result), q)
		require.Equal(t, 1, result)
	}
	// Vitess accepts column lists on CTEs and derived tables only. PG and
	// FlightSQL also support renaming the columns of a base table.
	for _, q := range append(aliases, "SELECT * FROM metrics.samples AS query(i) WHERE i=1", "SELECT * FROM metrics.samples query(i) WHERE i=1") {
		t.Run(q, func(t *testing.T) {
			var result int
			for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeCacheStatement} {
				require.NoError(t, pgConn.QueryRow(ctx, q, mode).Scan(&result))
				require.Equal(t, 1, result)
			}
			info, err := client.Execute(ctx, q)
			require.NoError(t, err)
			reader, err := client.DoGet(ctx, info.Endpoint[0].Ticket)
			require.NoError(t, err)
			defer reader.Release()
			require.True(t, reader.Next())
			require.Equal(t, "1", reader.RecordBatch().Column(0).ValueStr(0))
			require.False(t, reader.Next())
			require.NoError(t, reader.Err())
			stmt, err := client.Prepare(ctx, q)
			require.NoError(t, err)
			require.NoError(t, stmt.Close(ctx))
		})
	}
	var trimmed string
	require.NoError(t, pgConn.QueryRow(ctx, "SELECT TRIM(FROM ' x ')").Scan(&trimmed))
	require.Equal(t, "x", trimmed)
	dbFile := filepath.Join(filepath.Dir(testEnv.DuckLogFilePath), "myduck.db")
	for _, q := range []string{
		"SELECT 1; INSERT INTO t VALUES (1)", "BEGIN; DELETE FROM t", "EXPLAIN ANALYZE DELETE FROM t", "DESC ANALYZE DELETE FROM t",
		"WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x", "COPY t FROM STDIN (FORMAT parquet)", "COPY t TO STDOUT",
		"SELECT 1 INTO t", "ATTACH 'x'", "EXPORT DATABASE 'x'", "PRAGMA version", "SET GLOBAL a=1", "SET PASSWORD FOR root='x'",
		"PREPARE q AS SELECT 1", "EXECUTE q", "SET DEFAULT ROLE ALL TO root", "SELECT LOAD_FILE('x')", "SET @x=LOAD_FILE('x')", "SELECT ('s').nextval()",
		"SELECT * FROM query('SELECT 1')", "SELECT * FROM query_table('t')", "SELECT json_execute_serialized_sql('x')",
		"SELECT * FROM query('SELECT 1') AS q", "SELECT * FROM LATERAL query('SELECT 1')",
		"SELECT nextval('s') AS x", `SELECT main."nextval"('s')`,
		"SELECT octet_length(content) FROM read_blob('" + dbFile + "')", "SELECT * FROM read_blob('" + dbFile + ".wal')",
		"SELECT * FROM glob('.tmp/*')", "SELECT * FROM '.tmp/x.csv'", "SELECT * FROM (FROM '.tmp/x.parquet') q",
		"SELECT * FROM enable_logging(storage='file', storage_path='.tmp/log')",
	} {
		_, err = multi.Query(q)
		assertReadOnlyError(err)
		// Vitess parses COM_STMT_PREPARE before calling the handler, so it
		// rejects unsupported grammar and multiple statements itself.
		_, err = multi.Prepare(q)
		require.Error(t, err, q)
		results, err := pgConn.PgConn().Exec(ctx, q).ReadAll()
		assertReadOnlyError(err)
		require.Empty(t, results, q)
		_, err = pgConn.Prepare(ctx, "blocked", q)
		assertReadOnlyError(err)
		require.Equal(t, byte('I'), pgConn.PgConn().TxStatus())
		_, err = client.Execute(ctx, q)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), q)
		_, err = client.Prepare(ctx, q)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), q)
	}
	_, err = multi.Prepare("DELETE FROM metrics.samples WHERE i=?")
	assertReadOnlyError(err)
	_, err = multi.Query("SELECT 1; /*!50000 DELETE FROM t */")
	assertReadOnlyError(err)
	_, err = multi.Exec("SET NAMES utf8mb4; USE metrics; START TRANSACTION; SELECT 1; ROLLBACK")
	require.NoError(t, err)
	var answer int
	require.NoError(t, multi.QueryRow("SELECT ? AS answer", 42).Scan(&answer))
	require.Equal(t, 42, answer)
	require.NoError(t, pgConn.QueryRow(ctx, "SELECT $1::INTEGER", 42).Scan(&answer))
	require.Equal(t, 42, answer)
	rows, err := multi.Query("SELECT i FROM metrics.samples LIMIT 10000")
	requireSQLRows(t, rows, err, 10000)
	// The row-limit error occurs after multiple batches. Vitess terminates
	// a partially sent result stream instead of writing a success trailer.
	_, err = multi.Exec("SELECT i FROM metrics.samples")
	require.ErrorIs(t, err, mysql.ErrInvalidConn)
	_, err = pgConn.Exec(ctx, "BEGIN")
	require.NoError(t, err)
	_, err = pgConn.Exec(ctx, "DELETE FROM metrics.samples")
	assertReadOnlyError(err)
	_, err = pgConn.Exec(ctx, "INSERT INTO metrics.samples VALUES (1)")
	var failed *pgconn.PgError
	require.ErrorAs(t, err, &failed)
	require.Equal(t, "25P02", failed.Code)
	_, err = pgConn.Exec(ctx, "ROLLBACK")
	require.NoError(t, err)
	_, err = pgConn.Exec(ctx, "SELECT i FROM range(10001) t(i)")
	require.ErrorContains(t, err, "configured row limit of 10000")
	_, err = pgConn.Exec(ctx, "SELECT i FROM range(10000) t(i)")
	require.NoError(t, err)
}

func TestReadOnlyDefaultOff(t *testing.T) {
	testDir := testutil.CreateTestDir(t)
	testEnv := testutil.NewTestEnv()
	workingDir, err := os.Getwd()
	require.NoError(t, err)
	testEnv.OriginalWorkingDir = filepath.Join(workingDir, "pgserver")
	require.NoError(t, testutil.StartDuckSqlServer(t, testDir, nil, testEnv))
	defer testutil.StopDuckSqlServer(t, testEnv.DuckProcess)

	_, err = testEnv.MyDuckServer.Exec("CREATE DATABASE default_off_mysql")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("USE default_off_mysql")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("CREATE TABLE default_off_mysql (id INT)")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("INSERT INTO default_off_mysql VALUES (1)")
	require.NoError(t, err)

	ctx := context.Background()
	pgConn, err := pgx.Connect(ctx, "postgresql://postgres@127.0.0.1:"+strconv.Itoa(testEnv.DuckPgPort)+"/postgres")
	require.NoError(t, err)
	defer pgConn.Close(ctx)

	_, err = pgConn.Exec(ctx, "CREATE TABLE default_off_pg (id INT)")
	require.NoError(t, err)
	_, err = pgConn.Exec(ctx, "INSERT INTO default_off_pg VALUES (1)")
	require.NoError(t, err)
}

func TestReadOnlyQueryLimits(t *testing.T) {
	for _, tc := range []struct {
		readOnly bool
		args     []string
		limit    uint64
		timeout  time.Duration
	}{
		{false, nil, 0, 0},
		{true, nil, 10000, 30 * time.Second},
		{true, []string{"--query-row-limit=0", "--query-timeout=0"}, 0, 0},
		{true, []string{"--query-timeout=4s"}, 10000, 4 * time.Second},
		{true, []string{"--query-row-limit=7"}, 7, 30 * time.Second},
	} {
		fs := flag.NewFlagSet("", flag.ContinueOnError)
		limit := fs.Uint64("query-row-limit", 0, "")
		timeout := fs.Duration("query-timeout", 0, "")
		require.NoError(t, fs.Parse(tc.args))
		applyQueryDefaults(fs, tc.readOnly, limit, timeout)
		require.Equal(t, tc.limit, *limit)
		require.Equal(t, tc.timeout, *timeout)
	}
}

func TestReadOnlyQueryTimeout(t *testing.T) {
	env, pg := startReadOnlyServer(t, "--query-timeout=500ms", "--query-row-limit=0")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := env.MyDuckServer.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "SET max_execution_time=0")
	require.NoError(t, err)
	const slow = "SELECT sum(i) FROM range(20000000000) t(i)"
	var mysqlErr *mysql.MySQLError
	const mysqlSlow = "SELECT sum(a.i*b.i+c.i) FROM metrics.samples a CROSS JOIN metrics.samples b CROSS JOIN metrics.samples c"
	_, err = conn.ExecContext(ctx, mysqlSlow)
	require.ErrorAs(t, err, &mysqlErr)
	require.EqualValues(t, 3024, mysqlErr.Number, "%v", err)
	multi, err := sql.Open("mysql", "root@tcp(127.0.0.1:"+strconv.Itoa(env.DuckPort)+")/?multiStatements=true")
	require.NoError(t, err)
	defer multi.Close()
	pinned, err := multi.Conn(ctx)
	require.NoError(t, err)
	defer pinned.Close()
	_, err = pinned.ExecContext(ctx, mysqlSlow+"; SELECT 0")
	require.ErrorAs(t, err, &mysqlErr)
	require.EqualValues(t, 3024, mysqlErr.Number, "%v", err)
	var answer int
	require.NoError(t, pinned.QueryRowContext(ctx, "SELECT 42").Scan(&answer))
	require.Equal(t, 42, answer)
	stmt, err := conn.PrepareContext(ctx, mysqlSlow)
	require.NoError(t, err)
	defer stmt.Close()
	_, err = stmt.ExecContext(ctx)
	require.ErrorAs(t, err, &mysqlErr)
	require.EqualValues(t, 3024, mysqlErr.Number, "%v", err)
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT 42").Scan(&answer))
	require.Equal(t, 42, answer)

	_, err = pg.Exec(ctx, "SET statement_timeout=0")
	require.NoError(t, err)
	var pgErr *pgconn.PgError
	_, err = pg.Prepare(ctx, "slow", "EXPLAIN ANALYZE "+slow)
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "57014", pgErr.Code)
	_, err = pg.Prepare(ctx, "execute_slow", slow)
	require.NoError(t, err)
	_, err = pg.Exec(ctx, "execute_slow")
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "57014", pgErr.Code)
	_, err = pg.Exec(ctx, "BEGIN")
	require.NoError(t, err)
	_, err = pg.Exec(ctx, slow)
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "57014", pgErr.Code)
	_, err = pg.Exec(ctx, "ROLLBACK")
	require.NoError(t, err)
	require.NoError(t, pg.QueryRow(ctx, "SELECT 42").Scan(&answer))
	require.Equal(t, 42, answer)

	// Pause the wire clients after the first row. A result bigger than the
	// socket buffer keeps the server spooling when its deadline expires.
	const payload = "SELECT repeat('x',4096) FROM metrics.samples"
	pgRows, err := pg.Query(ctx, payload, pgx.QueryExecModeSimpleProtocol)
	require.NoError(t, err)
	require.True(t, pgRows.Next(), "%v", pgRows.Err())
	time.Sleep(800 * time.Millisecond)
	for pgRows.Next() {
	}
	require.ErrorAs(t, pgRows.Err(), &pgErr)
	require.Equal(t, "57014", pgErr.Code)
	require.NoError(t, pg.QueryRow(ctx, "SELECT 42").Scan(&answer))

	// Once fields/rows have been sent, this Vitess version closes the
	// connection on error. A silent EOF would incorrectly signal success.
	rows, err := conn.QueryContext(ctx, payload)
	require.NoError(t, err)
	require.True(t, rows.Next(), "%v", rows.Err())
	time.Sleep(800 * time.Millisecond)
	for rows.Next() {
	}
	require.ErrorIs(t, rows.Err(), mysql.ErrInvalidConn)
	require.NoError(t, ctx.Err())
}
