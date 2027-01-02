package catalog

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/apecloud/myduckserver/configuration"
	"github.com/apecloud/myduckserver/mycontext"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

func TestReadOnlyProvider(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "outside.csv")
	require.NoError(t, os.WriteFile(file, []byte("x\n42\n"), 0600))
	prov, err := NewDBProvider("Asia/Shanghai", dir, "myduck", WithReadOnly(true))
	require.NoError(t, err)
	defer prov.Close()
	ctx := mycontext.WithFrontendQuery(context.Background())
	for generation := 0; generation < 3; generation++ {
		if generation > 0 {
			require.NoError(t, prov.Restart(generation == 1))
		}
		first, err := prov.Pool().GetConn(ctx, 1)
		require.NoError(t, err)
		conn, err := prov.Pool().GetConn(ctx, 2)
		require.NoError(t, err)
		require.NotSame(t, first, conn)
		var tz, schema, json string
		_, err = conn.ExecContext(ctx, "USE myduck.public")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT current_setting('TimeZone'), current_schema(), json_extract_string('{"a":42}', 'a')`).Scan(&tz, &schema, &json))
		require.Equal(t, "Asia/Shanghai", tz)
		require.Equal(t, "public", schema)
		require.Equal(t, "42", json)
		var loaded bool
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) > 0 FROM duckdb_functions() WHERE function_name = 'postgres_scan'").Scan(&loaded))
		require.False(t, loaded)
		for _, q := range []string{
			"SET enable_external_access=true", "RESET lock_configuration", "SET memory_limit='128MB'",
			"SELECT * FROM postgres_scan('','public','t')", "SELECT * FROM postgres_query('','select 1')",
			"SELECT * FROM read_text('http://127.0.0.1:1/outside')", "SELECT * FROM " + duckDBStringLiteral(file),
		} {
			_, err = conn.ExecContext(ctx, q)
			require.Error(t, err, q)
		}
		for _, fn := range []string{"read_text", "read_csv", "read_blob", "glob", "read_parquet", "read_json"} {
			_, err = conn.ExecContext(ctx, "SELECT * FROM "+fn+"(?)", file)
			require.ErrorContains(t, err, "disabled", fn)
		}
	}
}

func TestReadOnlyReplicationAndSpill(t *testing.T) {
	// Limit memory before sealing to force a disk-backed sort without a server flag.
	prov := NewInMemoryDBProvider()
	defer prov.Close()
	_, err := prov.Storage().Exec("SET threads=1; SET memory_limit='32MB'; SET temp_directory=" + duckDBStringLiteral(t.TempDir()))
	require.NoError(t, err)
	require.NoError(t, prov.lockReadOnly())
	session := &poolBindingTestSession{Session: memory.NewSession(sql.NewBaseSession(), prov), pool: prov.Pool(), id: 3}
	ctx := sql.NewContext(mycontext.WithQueryOrigin(context.Background(), mycontext.MySQLReplicationQueryOrigin), sql.WithSession(session))
	require.NoError(t, prov.CreateDatabase(ctx, "replicated"))
	conn, err := session.GetConn(ctx)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CREATE TABLE replicated.t (i INT); INSERT INTO replicated.t VALUES (42); CHECKPOINT")
	require.NoError(t, err)
	require.NoError(t, prov.DropDatabase(ctx, "replicated"))
	var count int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT * FROM range(3000000) t(i) ORDER BY hash(i))").Scan(&count))
	require.Equal(t, 3000000, count)
}

func TestReadOnlyManagedDuckLake(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("DuckLake extensions are packaged for Linux")
	}
	dir := t.TempDir()
	ext, err := filepath.Abs("../extensions/duckdb/v" + DuckDBExtensionVersion + "/linux_" + runtime.GOARCH)
	require.NoError(t, err)
	cfg := configuration.DuckLakeConfig{
		Enabled: true, ExtensionDir: ext, MetadataPath: filepath.Join(dir, "lake.db"), DataPath: filepath.Join(dir, "data"),
		S3: configuration.DuckLakeS3Config{Endpoint: "127.0.0.1:9000", Region: "us-east-1", URLStyle: "path", UseSSLSet: true, AccessKeyID: "test", SecretAccessKey: "test-only"},
	}
	// Optional local S3 fixture with a test bucket and path-style requests.
	if os.Getenv("MYDUCK_TEST_DUCKLAKE_S3") == "1" {
		cfg.DataPath = "s3://mydu34/" + filepath.Base(filepath.Dir(dir)) + "/"
	}
	outside := filepath.Join(dir, "outside")
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0600))
	_, err = NewDBProvider("", dir, "myduck", WithDuckLakeConfig(cfg), WithReadOnly(true))
	require.Error(t, err)
	require.NoFileExists(t, cfg.MetadataPath)
	writer, err := NewDBProvider("", dir, "myduck", WithDuckLakeConfig(cfg))
	require.NoError(t, err)
	ctx := mycontext.WithFrontendQuery(context.Background())
	conn, err := writer.Pool().GetConn(ctx, 1)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "CREATE TABLE __myduck_ducklake.main.t AS SELECT 42 AS i")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	reader, err := NewDBProvider("", dir, "myduck", WithDuckLakeConfig(cfg), WithReadOnly(true))
	require.NoError(t, err)
	defer reader.Close()
	for generation := 0; generation < 2; generation++ {
		if generation > 0 {
			require.NoError(t, reader.Restart(false))
		}
		for id := uint32(1); id <= 2; id++ {
			conn, err = reader.Pool().GetConn(ctx, id)
			require.NoError(t, err)
			require.NoError(t, reader.EnsureDuckLakeConnection(ctx, conn))
			var value int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT i FROM __myduck_ducklake.main.t").Scan(&value))
			require.Equal(t, 42, value)
			_, err = conn.ExecContext(ctx, "INSERT INTO __myduck_ducklake.main.t VALUES (0)")
			require.ErrorContains(t, err, "read-only")
			_, err = conn.ExecContext(ctx, "SELECT * FROM ducklake_expire_snapshots('__myduck_ducklake', older_than => now())")
			require.ErrorContains(t, err, "read-only")
			_, err = conn.ExecContext(ctx, "SELECT * FROM read_blob(?)", outside)
			require.Error(t, err)
			_, err = conn.ExecContext(ctx, "RESET lock_configuration")
			require.Error(t, err)
		}
	}
}
