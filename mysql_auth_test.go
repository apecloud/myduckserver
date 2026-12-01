package main

import (
	"database/sql"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/apecloud/myduckserver/plugin"
	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/server"
	gms "github.com/dolthub/go-mysql-server/sql"
	driver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLCachingSHA2Login(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	provider := memory.NewDBProvider()
	engine := sqle.NewDefault(provider)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	accounts := engine.Analyzer.Catalog.MySQLDb
	accounts.SetPersister(&MySQLPersister{FilePath: filepath.Join(t.TempDir(), persistFile)})
	accounts.AddRootAccount()
	editor := accounts.Editor()
	accounts.AddLockedSuperUser(editor, "locked_user", "%", "test-password")
	editor.Close()
	tlsConfig, err := plugin.TLSConfig("", "")
	require.NoError(t, err)
	srv, err := server.NewServer(server.Config{
		TLSConfig:               tlsConfig,
		Listener:                listener,
		ProtocolListenerFactory: plugin.NewListener,
	}, engine, gms.NewContext, memory.NewSessionBuilder(provider), nil)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- srv.Start() }()
	t.Cleanup(func() {
		require.NoError(t, srv.Close())
		require.NoError(t, <-done)
	})

	connect := func(t *testing.T, user, password string, legacy bool) *sql.DB {
		t.Helper()
		cfg := driver.NewConfig()
		cfg.Net, cfg.Addr = "tcp", listener.Addr().String()
		cfg.User, cfg.Passwd = user, password
		cfg.Timeout, cfg.ReadTimeout = 5*time.Second, 5*time.Second
		cfg.AllowNativePasswords = legacy
		if !legacy {
			cfg.TLSConfig = "skip-verify" // ephemeral listener certificate
		}
		connector, err := driver.NewConnector(cfg)
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}

	admin := connect(t, "root", "", false)
	for _, statement := range []string{
		"CREATE USER modern IDENTIFIED WITH caching_sha2_password BY 'test-password'",
		"CREATE USER existing IDENTIFIED BY 'test-password'",
	} {
		_, err = admin.Exec(statement)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name, user, password string
		legacy, deny         bool
	}{
		{"passwordless root", "root", "", false, false},
		{"sha2 user", "modern", "test-password", false, false},
		{"existing native user", "existing", "test-password", false, false},
		{"legacy client", "existing", "test-password", true, false},
		{"incorrect sha2 password", "modern", "wrong", false, true},
		{"incorrect native password", "existing", "wrong", false, true},
		{"missing native password", "existing", "", false, true},
		{"locked native user", "locked_user", "test-password", false, true},
		{"unknown user", "unknown", "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := connect(t, tc.user, tc.password, tc.legacy)
			var result int
			err := db.QueryRow("SELECT 1").Scan(&result)
			if tc.deny {
				var denied *driver.MySQLError
				require.ErrorAs(t, err, &denied)
				require.Equal(t, uint16(1045), denied.Number)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, result)
		})
	}
}
