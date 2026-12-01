# MYDU-14 · Homebrew MySQL 9 authentication

[PR #516](https://github.com/apecloud/myduckserver/pull/516) · [PR head commit](https://api.github.com/repos/apecloud/myduckserver/commits/mydu-14-mysql9-auth) · [PR checks](https://github.com/apecloud/myduckserver/pull/516/checks)

Base `3fc4d7073cd212a57f5786eef519f8a3b64acaaf`. Tested source and test commit `33242736f09cb9d2edc8d307232f77051a2aa863`. GitHub exposes the PR head as `refs/pull/516/head`.

## Before the fix

macOS 26.5, Darwin ARM64, Go 1.26.5. Homebrew's unversioned mysql-client has moved beyond 9.x, so the local test used `brew install mysql-client@9.7 mysql-client@8.4`. Stock 9.7.4 includes the native plugin and connected on main. To reproduce the original packaging, the test also used Homebrew's actual mysql-client 9.0.1 arm64 Sonoma bottle, extracted locally. Its SHA-256 matched [the archived formula](https://github.com/Homebrew/homebrew-core/blob/eb16972c05dc252989cab45b3fbdddc79d71492e/Formula/m/mysql-client.rb) (`a60550ca6925d3ad75ffefb38b782800f58511f586e607faa73273a41355841d`). Dynamic libraries came from the installed Homebrew OpenSSL 3, Zstandard and zlib-compatible packages.

Built main with `go build -tags duckdb_arrow`. On a fresh data directory, the 9.0.1 CLI ran `mysql --no-defaults -h127.0.0.1 -P43147 -uroot -e 'SELECT 1'` and exited 1. The client itself truncated the final path below.

```text
ERROR 2059 (HY000): Authentication plugin 'mysql_native_password' cannot be loaded: dlopen(/opt/homebrew/Cellar/mysql-client/9.0.1/lib/plugin/mysql_native_password.so, 0x0002): tried: '/opt/homebrew/opt/openssl@3/lib/mysql_native_password.so' (no such file), '/opt/homebrew/opt/zstd/lib/mysql_native_password.so' (no such file), '/opt/homebrew/opt/zlib-ng-compat/lib/mysql_native_password.so' (no such file), '/opt/homebrew/Cellar/mysql-client/9.0.1/lib/plugin/mysql_native_password.so' (no such file), '/System/Volumes/Preboot/Cr
```

## After the fix

The same 9.0.1 executable ran with the same library paths. All clients queried the MySQL TCP port with `SELECT CURRENT_USER(), 42`. The two test accounts were created with separate plugin declarations: `matrix_sha2` used `IDENTIFIED WITH caching_sha2_password BY …`; `matrix_native` used ordinary `IDENTIFIED BY …`. Both had a nonempty temporary password. The CLI and PyMySQL used their default TLS negotiation. The Go driver ran with TLS and native-password support disabled, then with its default unencrypted/native settings for the last row. Versions were go-sql-driver/mysql 1.9.3 and PyMySQL 1.2.4.

```text
.mydu14/mysql-client/9.0.1/bin/mysql  Ver 9.0.1 for macos14.4 on arm64 (Homebrew)
Homebrew 9.0.1 root (exit 0)
account	answer
root@%	42
Homebrew 9.0.1 matrix_sha2 (exit 0)
account	answer
matrix_sha2@%	42
Homebrew 9.0.1 matrix_native (exit 0)
account	answer
matrix_native@%	42
/opt/homebrew/opt/mysql-client@9.7/bin/mysql  Ver 9.7.4 for macos26.7 on arm64 (Homebrew)
Homebrew 9.7 root (exit 0)
account	answer
root@%	42
Homebrew 9.7 matrix_sha2 (exit 0)
account	answer
matrix_sha2@%	42
Homebrew 9.7 matrix_native (exit 0)
account	answer
matrix_native@%	42
/opt/homebrew/opt/mysql-client@8.4/bin/mysql  Ver 8.4.13 for macos26.7 on arm64 (Homebrew)
Homebrew 8.4 root (exit 0)
account	answer
root@%	42
Homebrew 8.4 matrix_sha2 (exit 0)
account	answer
matrix_sha2@%	42
Homebrew 8.4 matrix_native (exit 0)
account	answer
matrix_native@%	42
PyMySQL root root@% 42
PyMySQL matrix_sha2 matrix_sha2@% 42
PyMySQL matrix_native matrix_native@% 42
go-sql-driver root legacy=false root@% 42
go-sql-driver matrix_sha2 legacy=false matrix_sha2@% 42
go-sql-driver matrix_native legacy=false matrix_native@% 42
go-sql-driver matrix_native legacy=true matrix_native@% 42
```

After restarting MyDuck with the same data and an operator-supplied certificate/key, the 9.0.1 CLI also passed `--ssl-mode=VERIFY_IDENTITY --ssl-ca=<test-cert.pem>` against the certificate's IP SAN. Output:

```text
account	answer
root@%	42
```

## Go regressions

Local setup used `GOFLAGS='-tags=duckdb_arrow -ldflags=-w'`, `LIBRARY_PATH=/opt/homebrew/opt/icu4c@78/lib` and the repository's pinned SQLGlot in a Python virtual environment. Each command below used `-count=1`.

```sh
go test -count=1 -v -run '^(TestMySQLCachingSHA2Login|TestUserAuthentication|TestUserPrivileges|TestPrivilegePersistence)$' .
CI=true go test -count=1 -v -run '^(TestIssue341PgAuthRejectsWrongPassword|TestNewServerInitializesAuthOnce)$' ./pgserver
```

The root package passed in 2.090s. All nine SHA-2 wire cases passed, including wrong or missing credentials, a locked native account and an unknown user. The existing authentication, privileges and persistence suites have unconditional skips on main and reported SKIP here. Both PostgreSQL authentication tests passed (package 67.532s), including a server restart with a password-protected root for the MySQL readiness check.

## Initial PR verification (r1)

Verified PR head commit `d2359de4120fbedeadfba52c0f6f84b21d395094`. GitHub completed all 21 checks. Twenty passed, including Password Auth, all three client-compatibility jobs and all four binlog replication jobs. The Go job passed `TestMySQLCachingSHA2Login` and failed in `TestQueriesSimple`. Comparing the complete failing test names against the push run for the PR's main parent `660e6b6d` gave exactly the same 38 leaf failures, with zero additions or removals. MYDU-3 tracks the existing query-engine baseline. [PR checks](https://github.com/apecloud/myduckserver/pull/516/checks) · [PR Go log](https://github.com/apecloud/myduckserver/actions/runs/46581539141/job/142417065381) · [main Go log](https://github.com/apecloud/myduckserver/actions/runs/46580400318)

## Pre-merge check for persisted SHA-2 accounts

The macOS Homebrew 9.7.4 client tested two fresh data directories on loopback, using the reviewed PR code and a separately built `3fc4d707` server. Each directory contained its own temporary password. In each case, the creating server ran `CREATE USER u IDENTIFIED WITH caching_sha2_password BY '<temporary password>'`. The account metadata query returned `u   caching_sha2_password`.

For the fresh case, the PR server created and authenticated the account. For the upgrade case, the old server created the account, exited cleanly, and the PR server reopened exactly the same directory. The byte content of `mysql.bin` matched before and after the upgrade and logins.

For each case, the test ran this command twice with the correct and incorrect passwords supplied privately through the client's environment.

```sh
mysql --no-defaults --no-login-paths --protocol=TCP -h127.0.0.1 -P"$port" -uu \
  --batch --ssl-mode=REQUIRED -e 'SELECT CURRENT_USER() AS account, 42 AS answer'
```

| Account created on | Correct password (exit 0) | Incorrect password (exit 1) |
| --- | --- | --- |
| PR build | `u@%   42` | `ERROR 1045 (28000): Access denied for user 'u'` |
| main `3fc4d707`, then restarted on PR | `u@%   42` | `ERROR 1045 (28000): Access denied for user 'u'` |
