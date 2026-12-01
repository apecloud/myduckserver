package catalog

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/apecloud/myduckserver/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMySQLAlterTableCollation(t *testing.T) {
	env := testutil.NewTestEnv()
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
	exec := func(t *testing.T, conn *sql.Conn, query string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	exec(t, owner, "CREATE DATABASE collation84")
	exec(t, owner, "USE collation84")
	exec(t, observer, "USE collation84")

	t.Run("reject conversion before changing metadata", func(t *testing.T) {
		exec(t, owner, "CREATE TABLE items (v VARCHAR(16), e ENUM('a') COLLATE utf8mb4_bin) COLLATE utf8mb4_general_ci")
		before := showCreateCollationTable(t, owner, "items")
		_, err := owner.ExecContext(ctx, "ALTER TABLE items CONVERT /* charset conversion */ TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
		assert.ErrorContains(t, err, "CONVERT TO CHARACTER SET")
		assert.Equal(t, before, showCreateCollationTable(t, owner, "items"))

		stmt, err := owner.PrepareContext(ctx, "ALTER TABLE items CONVERT TO CHARACTER SET latin1")
		if err == nil {
			defer stmt.Close()
			_, err = stmt.ExecContext(ctx)
		}
		assert.ErrorContains(t, err, "CONVERT TO CHARACTER SET")
		assert.Equal(t, before, showCreateCollationTable(t, owner, "items"))

	})

	t.Run("session temporary table shadows persistent table", func(t *testing.T) {
		exec(t, owner, "CREATE TEMPORARY TABLE shadowed (session_v VARCHAR(20)) COLLATE utf8mb4_general_ci")
		exec(t, observer, "CREATE TABLE shadowed (stored_v VARCHAR(12) PRIMARY KEY) COLLATE utf8mb4_unicode_ci")
		stored := showCreateCollationTable(t, observer, "shadowed")
		exec(t, owner, "ALTER TABLE shadowed COLLATE utf8mb4_bin")
		visible := showCreateCollationTable(t, owner, "shadowed")
		assert.Contains(t, visible, "`session_v` varchar(20) COLLATE utf8mb4_general_ci")
		assert.Contains(t, visible, "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
		assert.NotContains(t, visible, "stored_v")
		assert.NotContains(t, visible, "PRIMARY KEY")
		assert.Equal(t, stored, showCreateCollationTable(t, observer, "shadowed"))
	})

	t.Run("temporary table is scoped to its database", func(t *testing.T) {
		exec(t, observer, "CREATE DATABASE collation84_b")
		exec(t, observer, "CREATE TABLE collation84_b.cross_shadowed (stored_v INT PRIMARY KEY) COLLATE utf8mb4_unicode_ci")
		exec(t, observer, "INSERT INTO collation84_b.cross_shadowed VALUES (84)")
		exec(t, owner, "CREATE TEMPORARY TABLE cross_shadowed (session_v VARCHAR(20)) COLLATE utf8mb4_general_ci")
		temporary := showCreateCollationTable(t, owner, "cross_shadowed")

		exec(t, owner, "ALTER TABLE collation84_b.cross_shadowed COLLATE utf8mb4_bin")
		assert.Equal(t, temporary, showCreateCollationTable(t, owner, "cross_shadowed"))
		stored := showCreateCollationTable(t, observer, "collation84_b.cross_shadowed")
		assert.Contains(t, stored, "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
		assert.Contains(t, stored, "`stored_v`")
		assert.Equal(t, stored, showCreateCollationTable(t, owner, "collation84_b.cross_shadowed"))
		var value int
		require.NoError(t, owner.QueryRowContext(ctx, "SELECT stored_v FROM collation84_b.cross_shadowed").Scan(&value))
		assert.Equal(t, 84, value)
	})

	t.Run("comment changes only the same-database temporary table", func(t *testing.T) {
		exec(t, owner, "CREATE TEMPORARY TABLE comment_shadowed (session_v INT) COLLATE utf8mb4_bin")
		exec(t, observer, "CREATE TABLE comment_shadowed (stored_v INT) COLLATE utf8mb4_unicode_ci COMMENT='stored'")
		stored := showCreateCollationTable(t, observer, "comment_shadowed")
		exec(t, owner, "ALTER TABLE comment_shadowed COMMENT='changed'")
		temporary := showCreateCollationTable(t, owner, "comment_shadowed")
		assert.Contains(t, temporary, "COMMENT='changed'")
		assert.Contains(t, temporary, "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
		assert.Equal(t, stored, showCreateCollationTable(t, observer, "comment_shadowed"))
	})
}

func showCreateCollationTable(t *testing.T, conn *sql.Conn, table string) string {
	t.Helper()
	var name, ddl string
	require.NoError(t, conn.QueryRowContext(context.Background(), "SHOW CREATE TABLE "+table).Scan(&name, &ddl))
	return ddl
}
