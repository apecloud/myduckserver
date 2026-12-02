package backend_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apecloud/myduckserver/testutil"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestLoadDataWire(t *testing.T) {
	dir := t.TempDir()
	env := testutil.NewTestEnv()
	env.ExtraArgs = []string{"--address=127.0.0.1", "--socket=" + filepath.Join(dir, "mysql.sock")}
	require.NoError(t, testutil.StartDuckSqlServer(t, dir, nil, env))
	t.Cleanup(func() {
		require.NoError(t, env.MyDuckServer.Close())
		testutil.StopDuckSqlServer(t, env.DuckProcess)
	})

	ctx := context.Background()
	conn, err := env.MyDuckServer.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	exec := func(stmt string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	exec("CREATE DATABASE load_test")
	exec("USE load_test")
	exec("SET GLOBAL local_infile=1")
	exec("CREATE TABLE imported (i INT, s VARCHAR(100), j INT)")

	tsv := func(fields ...string) string {
		var rows strings.Builder
		for i, s := range fields {
			fmt.Fprintf(&rows, "%d\t%s\t%d\n", i, s, i)
		}
		return rows.String()
	}
	controls := []string{`\N`, `\\N`, `abc\tdef`, `abc\ndef`, `\0`, `\Z`}
	cases := []struct {
		name, data, options string
		hex                 []string
	}{
		{"physical", tsv(`\\`, "\\\t", "\\\n", "a\\\ta", "b\\\nb", `c\\c`), "", []string{"5C", "09", "0A", "610961", "620A62", "635C63"}},
		{"controls", tsv(controls...), "", []string{"NULL", "5C4E", "61626309646566", "6162630A646566", "00", "1A"}},
		{"empty", "", "", nil},
		{"empty-csv", "", "FIELDS TERMINATED BY ',' ESCAPED BY ''", nil},
		{"no-escape", tsv(append(controls, "NULL", "")...), "FIELDS ESCAPED BY ''", []string{"5C4E", "5C5C4E", "6162635C74646566", "6162635C6E646566", "5C30", "5C5A", "NULL", ""}},
		{"custom", "0|\"a|b\"|0\r\n1|\"NULL\"|1\r\n2|NULL|2\r\n3|\"a\\tb\"|3\r\n", `FIELDS TERMINATED BY '|' ENCLOSED BY '"' LINES TERMINATED BY '\r\n'`, []string{"617C62", "4E554C4C", "NULL", "610962"}},
		{"gms", `0::"a::b"::0||1::b::1||`, `FIELDS TERMINATED BY '::' ENCLOSED BY '"' LINES TERMINATED BY '||'`, []string{"613A3A62", "62"}},
	}
	for _, test := range cases {
		for _, source := range []string{"server", "local"} {
			t.Run(test.name+"/"+source, func(t *testing.T) {
				path := filepath.Join(dir, test.name+".tsv")
				keyword := ""
				if source == "local" {
					mysql.RegisterReaderHandler(test.name, func() io.Reader { return strings.NewReader(test.data) })
					defer mysql.DeregisterReaderHandler(test.name)
					path = "Reader::" + test.name
					keyword = "LOCAL "
				} else {
					require.NoError(t, os.WriteFile(path, []byte(test.data), 0600))
				}
				_, err := conn.ExecContext(ctx, "DELETE FROM imported")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, fmt.Sprintf("LOAD DATA %sINFILE '%s' INTO TABLE imported %s", keyword, strings.ReplaceAll(path, "'", "''"), test.options))
				require.NoError(t, err)
				var n int
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM imported").Scan(&n))
				require.Equal(t, len(test.hex), n)
				rows, err := conn.QueryContext(ctx, "SELECT i,COALESCE(HEX(s),'NULL'),j FROM imported ORDER BY i")
				require.NoError(t, err)
				defer rows.Close()
				for k, want := range test.hex {
					require.True(t, rows.Next())
					var i, j int
					var hex string
					require.NoError(t, rows.Scan(&i, &hex, &j))
					require.Equal(t, k, i)
					require.Equal(t, want, hex)
					require.Equal(t, k, j)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			})
		}
	}
	t.Run("compressed/server", func(t *testing.T) {
		var data bytes.Buffer
		writer := gzip.NewWriter(&data)
		_, err := io.WriteString(writer, tsv(`abc\tdef`, `\N`))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		path := filepath.Join(dir, "controls.tsv.gz")
		require.NoError(t, os.WriteFile(path, data.Bytes(), 0600))
		exec("DELETE FROM imported")
		exec(fmt.Sprintf("LOAD DATA INFILE '%s' INTO TABLE imported", strings.ReplaceAll(path, "'", "''")))
		rows, err := conn.QueryContext(ctx, "SELECT i, COALESCE(HEX(s),'NULL'), j FROM imported ORDER BY i")
		require.NoError(t, err)
		defer rows.Close()
		// DuckDB decompresses the file and retains the legacy backslash semantics.
		for k, want := range []string{"6162635C74646566", "NULL"} {
			require.True(t, rows.Next())
			var i, j int
			var hex string
			require.NoError(t, rows.Scan(&i, &hex, &j))
			require.Equal(t, k, i)
			require.Equal(t, k, j)
			require.Equal(t, want, hex)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
	})

	t.Run("line width before padding", func(t *testing.T) {
		exec("CREATE TABLE widths (i INT, s TEXT, j INT)")
		path := filepath.Join(dir, "width.tsv")
		stmt := fmt.Sprintf("LOAD DATA INFILE '%s' INTO TABLE widths", strings.ReplaceAll(path, "'", "''"))
		// The unpadded CSV is "1","<payload>""". Its framing and doubled
		// quote use eight bytes. The missing j adds five more bytes after validation.
		const limit = 2_000_000
		payload := strings.Repeat("a", limit-8)
		require.NoError(t, os.WriteFile(path, []byte("1\t"+payload+"\"\n"), 0600))
		exec(stmt)
		var size int
		var last string
		var padded bool
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT LENGTH(s), RIGHT(s, 1), j IS NULL FROM widths").Scan(&size, &last, &padded))
		require.Equal(t, len(payload)+1, size)
		require.Equal(t, "\"", last)
		require.True(t, padded)
		require.NoError(t, os.WriteFile(path, []byte("1\t"+payload+"a\"\n"), 0600))
		_, err := conn.ExecContext(ctx, stmt)
		require.ErrorContains(t, err, "row exceeds max_line_size")
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM widths").Scan(&n))
		require.Equal(t, 1, n)
	})

	t.Run("parallel quoted newlines", func(t *testing.T) {
		const count = 1_000_000
		const plain = "ordinary-text-without-escapes"
		// Span multiple CSV scan buffers, with a short row after each embedded LF.
		path := filepath.Join(dir, "mixed.tsv")
		f, err := os.Create(path)
		require.NoError(t, err)
		t.Cleanup(func() { f.Close() })
		buf := bufio.NewWriter(f)
		for i := 0; i < count; i++ {
			switch i % 8009 {
			case 199:
				_, err = fmt.Fprintf(buf, "%d\tleft\\\nright\t%d\n", i, i)
			case 200:
				_, err = fmt.Fprintf(buf, "%d\t%s\n", i, plain)
			default:
				_, err = fmt.Fprintf(buf, "%d\t%s\t%d\n", i, plain, i)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		require.NoError(t, buf.Flush())
		require.NoError(t, f.Close())
		mysql.RegisterLocalFile(path)
		defer mysql.DeregisterLocalFile(path)
		for _, source := range []string{"server", "local"} {
			t.Run(source, func(t *testing.T) {
				exec("DELETE FROM imported")
				keyword := ""
				if source == "local" {
					keyword = "LOCAL "
				}
				exec(fmt.Sprintf("LOAD DATA %sINFILE '%s' INTO TABLE imported", keyword, strings.ReplaceAll(path, "'", "''")))
				rows, err := conn.QueryContext(ctx, "SELECT i, s, j FROM imported ORDER BY i")
				require.NoError(t, err)
				defer rows.Close()
				var k int
				for rows.Next() {
					var i int
					var s string
					var j sql.NullInt64
					if err := rows.Scan(&i, &s, &j); err != nil {
						t.Fatal(err)
					}
					wantS := plain
					if k%8009 == 199 {
						wantS = "left\nright"
					}
					wantJ := sql.NullInt64{Int64: int64(k), Valid: true}
					if k%8009 == 200 {
						wantJ = sql.NullInt64{}
					}
					if i != k || s != wantS || j != wantJ {
						t.Fatalf("row %d: got (%d,%q,%v), want (%d,%q,%v)", k, i, s, j, k, wantS, wantJ)
					}
					k++
				}
				require.NoError(t, rows.Err())
				require.Equal(t, count, k)
			})
		}
	})

}
