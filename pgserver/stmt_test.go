package pgserver

import (
	"database/sql"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestGuessStatementTag(t *testing.T) {
	tests := []struct {
		query string
		want  string
	}{
		{"SELECT * FROM table;", "SELECT"},
		{"insert into table values (1);", "INSERT"},
		{"  UPDATE table SET col = 1;", "UPDATE"},
		{"DELETE FROM table;", "DELETE"},
		{"-- comment\nSELECT * FROM table;", "SELECT"},
		{"/* block comment */ INSERT INTO table VALUES (1);", "INSERT"},
		{"\n\n", ""},
		{"INVALID QUERY", "INVALID"},
		{"SELECT/* comment */FROM table;", "SELECT"},
		{"UPDATE-- comment\n table SET col = 1;", "UPDATE"},
		{"DELETE/* multi\nline\ncomment */FROM table;", "DELETE"},
		{"INSERT/* c1 */-- c2\n/* c3 */INTO table;", "INSERT"},
		{"CREATE/* comment */TABLE t1;", "CREATE"},
		{"select from t", "SELECT"},
		{"", ""},
		{"UPDATE(", "UPDATE"},
		{"DELETE.", "DELETE"},
		{"INSERT\n", "INSERT"},
		{"CREATE[", "CREATE"},
		{"drop_table", "DROP_TABLE"},
		{"select", "SELECT"},
	}

	for _, tt := range tests {
		got := GuessStatementTag(tt.query)
		if got != tt.want {
			t.Errorf("GuessStatementTag(%q) = %q; want %q", tt.query, got, tt.want)
		}
	}
}

func TestConvertToDuckDBMacroUsesWritableSchema(t *testing.T) {
	query := `SELECT (information_schema._pg_expandarray(i.indkey)).n`
	require.Equal(t, `SELECT (unnest(ARRAY(FROM __sys__._pg_expandarray(i.indkey)))).n`, ConvertToDuckDBMacro(query))
}

func TestRemoveLeadingComments(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{
			name:  "basic line comment",
			query: "-- comment\nSELECT * FROM table;",
			want:  "SELECT * FROM table;",
		},
		{
			name:  "basic block comment",
			query: "/* block comment */ SELECT * FROM table;",
			want:  "SELECT * FROM table;",
		},
		{
			name:  "nested block comments",
			query: "/* outer /* inner */ comment */ SELECT * FROM table;",
			want:  "SELECT * FROM table;",
		},
		{
			name:  "multiple leading comments",
			query: "/* c1 */-- c2\n/* c3 */ SELECT * FROM table;",
			want:  "SELECT * FROM table;",
		},
		{
			name:  "only whitespace",
			query: "   \t\n  ",
			want:  "",
		},
		{
			name:  "unclosed block comment",
			query: "/* unclosed comment SELECT 1;",
			want:  "",
		},
		{
			name:  "not a leading comment",
			query: "SELECT /* not leading */ 1;",
			want:  "SELECT /* not leading */ 1;",
		},
		{
			name:  "empty input",
			query: "",
			want:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RemoveLeadingComments(tt.query)
			if got != tt.want {
				t.Errorf("RemoveLeadingComments(%q) = %q; want %q", tt.query, got, tt.want)
			}
		})
	}
}

func TestRemoveComments(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{
			name:  "line comments",
			query: "SELECT 1; -- comment\n-- another comment\nSELECT 2;",
			want:  "SELECT 1; \n\nSELECT 2;",
		},
		{
			name:  "block comments",
			query: "SELECT /* in-line */ 1; /* multi\nline\ncomment */ SELECT 2;",
			want:  "SELECT  1;  SELECT 2;",
		},
		{
			name:  "nested block comments",
			query: "SELECT /* outer /* inner */ rest */ 1;",
			want:  "SELECT  1;",
		},
		{
			name:  "comments in string literals",
			query: "SELECT '-- not a comment' AS c1, '/* also not */ a comment' AS c2;",
			want:  "SELECT '-- not a comment' AS c1, '/* also not */ a comment' AS c2;",
		},
		{
			name:  "comments in quoted identifiers",
			query: `SELECT "-- not /* a */ comment" FROM t1;`,
			want:  `SELECT "-- not /* a */ comment" FROM t1;`,
		},
		{
			name:  "dollar quoted strings",
			query: "SELECT $tag$-- not /* a */ comment$tag$, $$ /* not */ comment $$;",
			want:  "SELECT $tag$-- not /* a */ comment$tag$, $$ /* not */ comment $$;",
		},
		{
			name:  "complex dollar quotes",
			query: "SELECT $a$b$/* not $a$b$ comment */$$a$b$, $tag$$tag$;",
			want:  "SELECT $a$b$/* not $a$b$ comment */$$a$b$, $tag$$tag$;",
		},
		{
			name:  "escaped quotes in strings",
			query: "SELECT 'string with \\'-- not a comment\\' continues';",
			want:  "SELECT 'string with \\'-- not a comment\\' continues';",
		},
		{
			name:  "mixed comments and quotes",
			query: "/* c1 */ SELECT -- c2\n'/* c3 */' /* c4 */ FROM /* c5 */ t1;",
			want:  " SELECT \n'/* c3 */'  FROM  t1;",
		},
		{
			name:  "postgres escape string",
			query: "SELECT E'\\t' /* comment */ AS tab;",
			want:  "SELECT E'\\t'  AS tab;",
		},
		{
			name:  "postgres escape string with embedded comments",
			query: "SELECT E'-- not/*a*/comment\\n' FROM t1;",
			want:  "SELECT E'-- not/*a*/comment\\n' FROM t1;",
		},
		{
			name:  "mixed postgres strings",
			query: "SELECT E'\\t', '\\t', /* comment */ E'\\n';",
			want:  "SELECT E'\\t', '\\t',  E'\\n';",
		},
		{
			name:  "empty input",
			query: "",
			want:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RemoveComments(tt.query)
			if got != tt.want {
				t.Errorf("RemoveComments(%q) = %q; want %q", tt.query, got, tt.want)
			}
		})
	}
}

func TestConvertToSysRewritesQuotedPgCatalog(t *testing.T) {
	got := ConvertToSys(`SELECT n.nspname FROM "pg_catalog"."pg_namespace" AS n`)
	require.Equal(t, `SELECT n.nspname FROM __sys__.pg_namespace AS n`, got)

	got = ConvertToSys(`FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS n ON c.relnamespace = n.oid`)
	require.Equal(t, `FROM __sys__.pg_class AS c JOIN __sys__.pg_namespace AS n ON c.relnamespace = n.oid`, got)
}

func TestPGCatalogReflectionRewrites(t *testing.T) {
	cases := []struct{ query, want string }{
		{`SELECT "pg_catalog"."pg_class"."oid" FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c`,
			`SELECT __sys__.pg_class."oid" FROM __sys__.pg_namespace n, __sys__.pg_class c`},
		{`FROM app.t t, pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace`,
			`FROM app.t t, __sys__.pg_class c JOIN __sys__.pg_namespace n ON n.oid=c.relnamespace`},
		{`SELECT CAST(CAST('pg_class' AS REGCLASS) AS TEXT), CAST((x + f(y)) AS REGTYPE)`,
			`SELECT CAST(CAST('pg_class' AS VARCHAR) AS TEXT), CAST((x + f(y)) AS VARCHAR)`},
		{`SELECT pg_catalog.replace('pg_temp_a','pg_temp_','pg_toast_temp_')`,
			`SELECT replace('pg_temp_a','pg_temp_','pg_toast_temp_')`},
		{`SELECT 'pg_catalog.pg_class.oid', $$FROM pg_class$$ FROM pg_class`,
			`SELECT 'pg_catalog.pg_class.oid', $$FROM pg_class$$ FROM __sys__.pg_class`},
		{`SELECT 'slash\', $$-- pg_catalog.pg_class.oid$$ FROM/* between tokens */pg_class`,
			`SELECT 'slash\', $$-- pg_catalog.pg_class.oid$$ FROM __sys__.pg_class`},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, ConvertToSys(tc.query), tc.query)
	}
	for _, op := range []string{"=", "<>", "<", "<=", ">", ">="} {
		require.Equal(t, "n.oid "+op+" $1", ConvertToSys("n.oid OPERATOR(pg_catalog."+op+") $1"))
	}
	for op, want := range map[string]string{
		"~~": "n.name LIKE $1", "!~~": "n.name NOT LIKE $1", "~~*": "n.name ILIKE $1", "!~~*": "n.name NOT ILIKE $1",
		"~": "regexp_matches(n.name, $1)", "!~": "NOT regexp_matches(n.name, $1)",
		"~*": "regexp_matches(n.name, $1, 'i')", "!~*": "NOT regexp_matches(n.name, $1, 'i')",
	} {
		require.Equal(t, want, ConvertToSys("n.name OPERATOR(pg_catalog."+op+") $1"), op)
	}
}

func TestPGCatalogOrdinaryQueries(t *testing.T) {
	for _, query := range []string{
		`SELECT 'FROM pg_catalog.pg_class', 'x'' OPERATOR(pg_catalog.~) y', $tag$CAST(a AS regclass)$tag$`,
		`SELECT "from pg_class", "pg_catalog.pg_namespace.oid", 'proargtypes' FROM public.pg_class`,
		`SELECT pg_class, pg_catalog.pg_class FROM app.t AS pg_catalog`,
		`SELECT (SELECT id AS regclass) FROM pg_class.user_table`,
		`SELECT my_pg_catalog.pg_class.oid, user_schema.json_build_object(1,2) FROM public.t`,
		`SELECT 'pg_catalog' AS v /* FROM pg_catalog.pg_class */`,
	} {
		require.Equal(t, query, ConvertToSys(query))
	}

	t.Run("distinct_from", func(t *testing.T) {
		db, err := sql.Open("duckdb", "")
		require.NoError(t, err)
		defer db.Close()
		for _, tc := range []struct {
			query string
			want  bool
		}{
			{`SELECT 1 IS DISTINCT FROM 2, pg_class FROM (VALUES (7)) t(pg_class)`, true},
			{`SELECT 1 IS NOT DISTINCT FROM pg_class, pg_class FROM (VALUES (7)) t(pg_class)`, false},
		} {
			converted := ConvertToSys(tc.query)
			require.Equal(t, tc.query, converted)
			var comparison bool
			var column int
			require.NoError(t, db.QueryRow(converted).Scan(&comparison, &column))
			require.Equal(t, tc.want, comparison)
			require.Equal(t, 7, column)
		}
	})
}

func TestGrafanaParseIdentLiteral(t *testing.T) {
	for input, want := range map[string][]string{
		"SomeTable": {"sometable"}, ` "Case.Schema" . "A""b" `: {"Case.Schema", `A"b`},
		`select.a$1.ÉFoo`: {"select", "a$1", "Éfoo"}, `"a'b"`: {"a'b"},
	} {
		got, err := parseIdentLiteral(input)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for _, input := range []string{"", `""`, `"unfinished`, ".a", "a.", "a..b", "2a", "a+b", "a b", "\va", "a/*x*/", "a--x"} {
		_, _, err := rewriteGrafanaSelect("SELECT parse_ident('"+input+"')", nil)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "22023", pgErr.Code)
	}
	for _, query := range []string{`SELECT parse_ident($1)`, `SELECT parse_ident(name) FROM t`,
		`SELECT 'parse_ident(''x'')'`, `SELECT other.parse_ident('X')`, `SELECT parse_ident('a', false)`,
		`SELECT x FROM (VALUES (1)) AS parse_ident('x')`, `SELECT x FROM (VALUES (1)) parse_ident('x')`,
		`SELECT x FROM (VALUES (1)) AS quote_ident(x)`, `SELECT x FROM (VALUES (1)) quote_ident(x)`,
		`WITH t AS (SELECT 1), quote_ident(x) AS (SELECT 2) SELECT * FROM quote_ident`} {
		got, _, err := rewriteGrafanaSelect(query, nil)
		require.NoError(t, err)
		require.Equal(t, query, got)
	}
}

func TestGrafanaSearchPathMatch(t *testing.T) {
	sqlBytes, err := os.ReadFile("testdata/grafana/showTables.sql")
	require.NoError(t, err)
	query := string(sqlBytes)
	rewritten, matched, err := rewriteGrafanaSelect(strings.ReplaceAll(query, "generate_series(", "GENERATE_SERIES /* compatibility */ ("), nil)
	require.NoError(t, err)
	require.True(t, matched)
	require.Equal(t, 2, strings.Count(rewritten, "IN (SELECT unnest("))
	for _, other := range []string{strings.ReplaceAll(query, " s\n", " s WHERE false\n"),
		strings.ReplaceAll(query, "'search_path'", "'SEARCH_PATH'"), strings.ReplaceAll(query, "trim(s[i])", `trim("S"[i])`),
		"SELECT $sql$" + query + "$sql$"} {
		_, matched, err := rewriteGrafanaSelect(other, nil)
		require.NoError(t, err)
		require.False(t, matched)
	}
}
