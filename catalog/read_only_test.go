package catalog

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

func TestValidateReadOnlySQL(t *testing.T) {
	for _, dialect := range []SQLDialect{DialectMySQL, DialectPostgres} {
		for _, query := range []string{
			"", "; /* DELETE */ ; -- DROP\n", "SELECT 1; SHOW TABLES", "SELECT 'x; INSERT', '(', 'into', 'nextval('",
			"VALUES (1)", "TABLE t", "FROM t SELECT *", "(SELECT 1) UNION (SELECT 2)",
			"WITH RECURSIVE a(i) AS (VALUES (1)), b AS MATERIALIZED (WITH c AS (TABLE a) SELECT * FROM c) SELECT replace('x','a','b'), truncate(i) FROM b",
			"EXPLAIN (ANALYZE, FORMAT JSON) WITH a AS (SELECT 1) TABLE a", "EXPLAIN ANALYZE SELECT 1",
			"DESCRIBE db.t col", "DESC t", "DESC SELECT 1", "DESC FORMAT=JSON SELECT 1",
			"BEGIN; SAVEPOINT s; ROLLBACK TO s; RELEASE SAVEPOINT s; COMMIT; END", "START TRANSACTION READ ONLY; ROLLBACK",
			"USE db; DEALLOCATE ALL; DISCARD ALL", "SET NAMES utf8mb4", "SET SESSION sql_mode='GLOBAL'",
			"SET @@session.autocommit=1", "SET TIME ZONE 'UTC'", "SET statement_timeout=0; RESET ALL",
			"SELECT nextval, query, load_file FROM t", "SELECT 'a'';delete' AS x",
			"WITH query(i) AS (SELECT 1) SELECT i FROM query",
			"WITH RECURSIVE nextval(i) AS (VALUES (1)), query(j) AS (TABLE nextval) TABLE query",
			"SELECT * FROM (WITH read_blob(i) AS (SELECT 1) SELECT * FROM read_blob) AS query(i)",
			"SELECT * FROM (SELECT 1) query(i)", "SELECT * FROM tbl AS query(i)", "SELECT * FROM db.tbl query(i)",
			"SELECT * FROM t JOIN u AS query(i) ON true", "SELECT * FROM t, range(1) nextval(i)",
			"SELECT TRIM('x' FROM 'xxx'), TRIM(FROM ' x '), SUBSTRING('abc' FROM 'a'), EXTRACT(YEAR FROM '2027-01-02'::DATE)",
			"SELECT i IS DISTINCT FROM 'x' FROM t", "FROM t SELECT i, 'x'", "SELECT * FROM t ORDER BY i, 'x'",
			"SELECT i FROM __myduck_ducklake.main.t",
		} {
			require.NoError(t, ValidateReadOnlySQL(query, dialect), "%d: %s", dialect, query)
		}
		for _, query := range []string{
			"INSERT INTO t VALUES (1)", "CREATE OR REPLACE TABLE t (id INT)", "-- dump\nINSERT INTO t VALUES (1)",
			"SELECT 1; DROP TABLE t", "BEGIN; /* ok */ UPDATE t SET a=2", "SELECT 1; EXPORT DATABASE 'file'",
			"COPY t TO STDOUT", "COPY t FROM STDIN (FORMAT parquet)", "COPY (SELECT 1) TO 'x'",
			"ATTACH 'x'", "DETACH db", "PRAGMA version", "CALL f()", "DO 1", "PREPARE x AS SELECT 1",
			"EXECUTE x", "KILL QUERY 1", "SUMMARIZE t", "LOAD DATA INFILE 'x' INTO TABLE t",
			"SELECT 1 INTO t", "SELECT '(' INTO OUTFILE 'x'", "(SELECT 1 INTO t)", "(SELECT 1) INTO @x", "FROM t SELECT * INTO x",
			"WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x", "WITH a AS (SELECT 1), b AS (UPDATE t SET i=1) TABLE b",
			"SELECT * FROM (WITH a AS (DELETE FROM t RETURNING *) TABLE a)", "WITH a AS (SELECT 1) INSERT INTO t TABLE a", "WITH a AS (SELECT 1) DELETE FROM t",
			"EXPLAIN ANALYZE INSERT INTO t VALUES (1)", "EXPLAIN (ANALYZE) DELETE FROM t", "EXPLAIN COPY t TO 'x'",
			"DESC ANALYZE DELETE FROM t", "DESCRIBE INSERT INTO t VALUES (1)", "DESC FORMAT=JSON UPDATE t SET i=1",
			"SET GLOBAL a=1", "SET a=1, @@global.b=2", "SET PERSIST a=1", "SET @@persist_only.a=1",
			"SET PASSWORD FOR root='x'", "SET DEFAULT ROLE ALL TO root", "RESET GLOBAL a",
			"SELECT LOAD_FILE('x')", "SET @x=load_file('x')", "SELECT nextval('s')", "SELECT ('s').nextval()",
			`SELECT main."NeXtVaL" /* c */ ('s')`, "SELECT * FROM query('SELECT 1')", "TABLE query_table('t')",
			"SELECT json_execute_serialized_sql($1)", "SELECT * FROM ducklake_expire_snapshots('lake')",
			"SELECT * FROM ducklake_add_data_files('lake','t','x')", "SELECT * FROM ducklake_delete_orphaned_files('lake')",
			"SELECT * FROM query('SELECT * FROM ducklake_expire_snapshots(''lake'')')",
			"SELECT * FROM query('SELECT 1') AS q", "SELECT * FROM LATERAL query('SELECT 1')",
			"SELECT * FROM t, query_table(i)", "SELECT * FROM t JOIN query(i) ON true",
			"WITH query(i) AS (SELECT nextval('s')) TABLE query", "SELECT * FROM t AS query(i) WHERE nextval(i)>0",
			"SELECT * FROM '.tmp/x.csv'", "FROM '.tmp/x.parquet' SELECT *", "SELECT * FROM t, '.tmp/x.csv'",
			"SELECT * FROM t JOIN LATERAL '.tmp/x.csv' ON true", "SELECT * FROM ONLY '.tmp/x.csv'",
			"SELECT * FROM (SELECT * FROM '.tmp/x.csv') q", "SELECT coalesce((SELECT i FROM '.tmp/x.csv'), 1)",
			"SELECT (FROM '.tmp/x.csv' SELECT i)", "SELECT trim((SELECT i FROM '.tmp/x.csv'))",
			"WITH t AS (FROM '.tmp/x.csv') TABLE t", "SELECT 1; EXPLAIN SELECT * FROM '.tmp/x.csv'",
			`SELECT * FROM main."ReAd_BlOb" /* file */ (?)`, "SELECT * FROM read_text($1)",
			"SELECT * FROM enable_logging(storage='file', storage_path='.tmp/log')",
		} {
			require.True(t, sql.ErrReadOnly.Is(ValidateReadOnlySQL(query, dialect)), "%d: %s", dialect, query)
		}
	}
}

func TestReadOnlyFileFunctions(t *testing.T) {
	for _, name := range []string{
		"read_blob", "read_text", "glob", "read_duckdb", "enable_logging", "read_csv", "read_csv_auto", "sniff_csv",
		"read_json", "read_json_auto", "read_json_objects", "read_json_objects_auto", "read_ndjson", "read_ndjson_auto", "read_ndjson_objects",
		"read_parquet", "parquet_scan", "parquet_metadata", "parquet_schema", "parquet_file_metadata", "parquet_kv_metadata", "parquet_full_metadata", "parquet_bloom_probe",
	} {
		for _, dialect := range []SQLDialect{DialectMySQL, DialectPostgres} {
			require.Error(t, ValidateReadOnlySQL("SELECT * FROM "+name+"('.tmp/file')", dialect), name)
			require.NoError(t, ValidateReadOnlySQL("SELECT * FROM t AS "+name+"(i)", dialect), name)
		}
	}
}

func TestReadOnlyDialect(t *testing.T) {
	for _, query := range []string{"/*!50003 DROP FUNCTION IF EXISTS f */", "SELECT 1; /*!50000 INSERT INTO t VALUES (1) */", "SELECT 1--x; UPDATE t SET i=1", "SELECT 1 /*!; DELETE FROM t */"} {
		require.Error(t, ValidateReadOnlySQL(query, DialectMySQL), query)
		require.NoError(t, ValidateReadOnlySQL(query, DialectPostgres), query)
	}
	for _, query := range []string{"SELECT 1 # x; DELETE FROM t", `SELECT 'x\'; DELETE FROM t; -- '`} {
		require.NoError(t, ValidateReadOnlySQL(query, DialectMySQL), query)
		require.Error(t, ValidateReadOnlySQL(query, DialectPostgres), query)
	}
	require.NoError(t, ValidateReadOnlySQL(`SELECT $tag$; DELETE$tag$, E'\';DELETE' /* outer /* inner */ ;DELETE */`, DialectPostgres))
	require.Error(t, ValidateReadOnlySQL("SELECT 1; SET @@`global`.sql_mode=''", DialectMySQL))
}
