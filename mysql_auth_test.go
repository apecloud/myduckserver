package main

import (
	"database/sql"
	"path/filepath"
	"runtime"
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
	var socket string
	if runtime.GOOS != "windows" {
		t.Chdir(t.TempDir()) // Keep the Unix socket path short.
		socket = "mysql.sock"
	}
	listener, err := server.NewListener("tcp", "127.0.0.1:0", socket)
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

	type transport struct {
		network, address, tlsConfig string
		allowNative                 bool
	}
	tcpTLS := transport{network: "tcp", address: listener.Addr().String(), tlsConfig: "skip-verify"}
	tcpPlain := transport{network: "tcp", address: listener.Addr().String(), allowNative: true}
	unixPlain := transport{network: "unix", address: socket}
	connect := func(t *testing.T, user, password string, tr transport) *sql.DB {
		t.Helper()
		cfg := driver.NewConfig()
		cfg.Net, cfg.Addr, cfg.TLSConfig = tr.network, tr.address, tr.tlsConfig
		cfg.User, cfg.Passwd = user, password
		cfg.Timeout, cfg.ReadTimeout = 5*time.Second, 5*time.Second
		cfg.AllowNativePasswords = tr.allowNative
		connector, err := driver.NewConnector(cfg)
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}

	admin := connect(t, "root", "", tcpTLS)
	for _, statement := range []string{
		"CREATE USER modern IDENTIFIED WITH caching_sha2_password BY 'test-password'",
		"CREATE USER existing IDENTIFIED BY 'test-password'",
	} {
		_, err = admin.Exec(statement)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name, user, password string
		transport            transport
		deny                 bool
	}{
		{"passwordless root", "root", "", tcpTLS, false},
		{"sha2 user", "modern", "test-password", tcpTLS, false},
		{"existing native user", "existing", "test-password", tcpTLS, false},
		{"legacy client", "existing", "test-password", tcpPlain, false},
		{"incorrect sha2 password", "modern", "wrong", tcpTLS, true},
		{"incorrect native password", "existing", "wrong", tcpTLS, true},
		{"missing native password", "existing", "", tcpTLS, true},
		{"locked native user", "locked_user", "test-password", tcpTLS, true},
		{"unknown user", "unknown", "", tcpTLS, true},
		{"socket sha2", "modern", "test-password", unixPlain, false},
		{"socket sha2 wrong password", "modern", "wrong", unixPlain, true},
		{"socket native via sha2", "existing", "test-password", unixPlain, false},
		{"socket native wrong password", "existing", "wrong", unixPlain, true},
		{"plain TCP sha2", "modern", "test-password", tcpPlain, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.transport.network == "unix" && socket == "" {
				t.Skip("GMS does not open Unix sockets on Windows")
			}
			db := connect(t, tc.user, tc.password, tc.transport)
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
