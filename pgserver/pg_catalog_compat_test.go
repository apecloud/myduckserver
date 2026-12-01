package pgserver

import (
	"context"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/apecloud/myduckserver/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestPGCatalogMetabaseAndSupersetCompat(t *testing.T) {
	testDir := testutil.CreateTestDir(t)
	testEnv := testutil.NewTestEnv()
	require.NoError(t, testutil.StartDuckSqlServer(t, testDir, nil, testEnv))
	defer testutil.StopDuckSqlServer(t, testEnv.DuckProcess)

	_, err := testEnv.MyDuckServer.Exec("CREATE DATABASE app")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("CREATE TABLE app.pg_local (id INT, v VARCHAR(32))")
	require.NoError(t, err)
	_, err = testEnv.MyDuckServer.Exec("INSERT INTO app.pg_local VALUES (1, 'local-pg')")
	require.NoError(t, err)

	ctx := context.Background()
	queryExecModes := []string{"cache_statement", "simple_protocol"}
	for _, mode := range queryExecModes {
		t.Run(mode, func(t *testing.T) {
			conn, err := pgx.Connect(ctx, "postgresql://postgres@127.0.0.1:"+strconv.Itoa(testEnv.DuckPgPort)+"/postgres?default_query_exec_mode="+mode)
			require.NoError(t, err)
			defer conn.Close(ctx)

			var nspname string
			require.NoError(t, conn.QueryRow(ctx, `SELECT nspname FROM pg_namespace WHERE nspname = 'app'`).Scan(&nspname))
			require.Equal(t, "app", nspname)

			var quoted string
			require.NoError(t, conn.QueryRow(ctx, `SELECT nspname FROM "pg_catalog"."pg_namespace" WHERE nspname = 'app'`).Scan(&quoted))
			require.Equal(t, "app", quoted)

			var relname, schema string
			require.NoError(t, conn.QueryRow(ctx, `
SELECT c.relname, n.nspname
FROM pg_catalog.pg_class AS c
INNER JOIN pg_catalog.pg_namespace AS n ON c.relnamespace = n.oid
WHERE c.relkind IN ('r', 'p', 'v', 'f', 'm')
  AND n.nspname = 'app'
  AND c.relname = 'pg_local'`).Scan(&relname, &schema))
			require.Equal(t, "pg_local", relname)
			require.Equal(t, "app", schema)

			var banner string
			require.NoError(t, conn.QueryRow(ctx, `select pg_catalog.version()`).Scan(&banner))
			require.True(t, strings.HasPrefix(banner, "PostgreSQL "), "got %q", banner)

			var duckVersion string
			require.NoError(t, conn.QueryRow(ctx, `select version()`).Scan(&duckVersion))
			require.NotEmpty(t, duckVersion)
			require.NotEqual(t, banner, duckVersion)

			_, err = conn.Exec(ctx, `BEGIN READ ONLY`)
			require.NoError(t, err)
			var one int
			require.NoError(t, conn.QueryRow(ctx, `SELECT 1`).Scan(&one))
			require.Equal(t, 1, one)
			_, err = conn.Exec(ctx, `COMMIT`)
			require.NoError(t, err)

			var tz string
			require.NoError(t, conn.QueryRow(ctx, `SHOW timezone`).Scan(&tz))
			require.NotEqual(t, "Local", tz)
			require.NotEmpty(t, tz)

			_, err = conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS app.pk_t (id INT PRIMARY KEY, v VARCHAR(32))`)
			require.NoError(t, err)

			rows, err := conn.Query(ctx, `
SELECT
    result.TABLE_SCHEM, result.TABLE_NAME, result.COLUMN_NAME, result.KEY_SEQ, result.PK_NAME
FROM (SELECT
          n.nspname AS TABLE_SCHEM,
          ct.relname AS TABLE_NAME,
          a.attname AS COLUMN_NAME,
          (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ,
          ci.relname AS PK_NAME,
          information_schema._pg_expandarray(i.indkey) AS KEYS,
          a.attnum AS A_ATTNUM,
          i.indnkeyatts AS KEY_COUNT
      FROM pg_catalog.pg_class ct
           JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid)
           JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid)
           JOIN pg_catalog.pg_index i ON ( a.attrelid = i.indrelid)
           JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid)
      WHERE n.nspname = 'app' AND ct.relname = 'pk_t' AND i.indisprimary) result
WHERE result.A_ATTNUM = (result.KEYS).x AND result.KEY_SEQ <= result.KEY_COUNT
ORDER BY result.table_name, result.pk_name, result.key_seq`)
			require.NoError(t, err)
			defer rows.Close()
			found := 0
			for rows.Next() {
				var schem, name, col string
				var keySeq int64
				var pkName string
				require.NoError(t, rows.Scan(&schem, &name, &col, &keySeq, &pkName))
				require.Equal(t, "app", schem)
				require.Equal(t, "pk_t", name)
				require.Equal(t, "id", col)
				require.Equal(t, int64(1), keySeq)
				require.NotEmpty(t, pkName)
				found++
			}
			require.NoError(t, rows.Err())
			require.Equal(t, 1, found, "JDBC PK / _pg_expandarray must return app.pk_t.id")
		})
	}
}

func TestPGCatalogMemoryNamespace(t *testing.T) {
	env := testutil.NewTestEnv()
	env.ExtraArgs = []string{"--default-db=memory"}
	require.NoError(t, testutil.StartDuckSqlServer(t, testutil.CreateTestDir(t), nil, env))
	defer testutil.StopDuckSqlServer(t, env.DuckProcess)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, "postgresql://postgres@127.0.0.1:"+strconv.Itoa(env.DuckPgPort)+"/postgres")
	require.NoError(t, err)
	defer conn.Close(ctx)

	var db string
	var public, sample int
	err = conn.QueryRow(ctx, `SELECT current_database(), count(*) FILTER (WHERE nspname='public'),
		count(*) FILTER (WHERE nspname='test_schema') FROM pg_catalog.pg_namespace`).Scan(&db, &public, &sample)
	require.NoError(t, err)
	require.Equal(t, "memory", db)
	require.Equal(t, 1, public)
	require.Zero(t, sample)
}

// Test the two wire paths with the projections, operators and array expansion
// used by SQLAlchemy 2.1.9 and pgJDBC 42.7.15.
func TestPGCatalogDriverReflection(t *testing.T) {
	env := testutil.NewTestEnv()
	require.NoError(t, testutil.StartDuckSqlServer(t, testutil.CreateTestDir(t), nil, env))
	defer testutil.StopDuckSqlServer(t, env.DuckProcess)
	ctx := context.Background()
	dsn := "postgresql://postgres@127.0.0.1:" + strconv.Itoa(env.DuckPgPort) + "/postgres"
	seed, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer seed.Close(ctx)
	for _, ddl := range []string{
		`CREATE TABLE public.mydu4_account (id INTEGER PRIMARY KEY, label VARCHAR NOT NULL, active BOOLEAN DEFAULT true)`,
		`CREATE TABLE public.mydu4_entry (account_id INTEGER REFERENCES public.mydu4_account(id),
			entry_no BIGINT, amount NUMERIC(12,2) NOT NULL, booked DATE, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (account_id, entry_no))`,
		`CREATE INDEX mydu4_entry_booked_idx ON public.mydu4_entry(booked)`,
	} {
		_, err := seed.Exec(ctx, ddl)
		require.NoError(t, err)
	}

	for _, mode := range []string{"simple_protocol", "cache_statement"} {
		t.Run(mode, func(t *testing.T) {
			conn, err := pgx.Connect(ctx, dsn+"?default_query_exec_mode="+mode)
			require.NoError(t, err)
			defer conn.Close(ctx)

			// SQLAlchemy schema/table reflection, including its fully qualified column names.
			rows, err := conn.Query(ctx, `SELECT pg_catalog.pg_namespace.nspname
				FROM pg_catalog.pg_namespace WHERE (pg_catalog.pg_namespace.nspname NOT LIKE 'pg/_' || '%' ESCAPE '/')
				ORDER BY pg_catalog.pg_namespace.nspname`)
			require.NoError(t, err)
			schemas, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"public", "information_schema"}, schemas)
			rows, err = conn.Query(ctx, `SELECT pg_catalog.pg_class.relname
				FROM pg_catalog.pg_class JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace
				WHERE pg_catalog.pg_class.relkind = ANY (ARRAY['r','p']) AND pg_catalog.pg_class.relpersistence != 't'
				AND pg_catalog.pg_namespace.nspname = $1`, "public")
			require.NoError(t, err)
			tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"mydu4_account", "mydu4_entry"}, tables)

			// Captured SQLAlchemy get_table_names() without an explicit schema.
			rows, err = conn.Query(ctx, `SELECT pg_catalog.pg_class.relname FROM pg_catalog.pg_class
				JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace
				WHERE pg_catalog.pg_class.relkind = ANY (ARRAY['r','p']) AND pg_catalog.pg_class.relpersistence != 't'
				AND pg_catalog.pg_table_is_visible(pg_catalog.pg_class.oid) AND pg_catalog.pg_namespace.nspname != 'pg_catalog'`)
			require.NoError(t, err)
			tables, err = pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"mydu4_account", "mydu4_entry"}, tables)

			type column struct {
				Name                string
				TypeOID             int64
				Mod                 int32
				NotNull, HasDefault bool
				Default             *string
			}
			rows, err = conn.Query(ctx, `SELECT a.attname,a.atttypid,a.atttypmod,a.attnotnull,a.atthasdef,
				pg_catalog.pg_get_expr(d.adbin,d.adrelid)
				FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c
				JOIN pg_catalog.pg_attribute a ON c.oid=a.attrelid
				LEFT JOIN pg_catalog.pg_attrdef d ON (d.adrelid=a.attrelid AND d.adnum=a.attnum)
				WHERE c.relnamespace=n.oid AND n.nspname OPERATOR(pg_catalog.=) $1
				AND c.relname OPERATOR(pg_catalog.~~) $2 ORDER BY c.relname,a.attnum`, "public", "mydu4%")
			require.NoError(t, err)
			cols, err := pgx.CollectRows(rows, pgx.RowToStructByPos[column])
			require.NoError(t, err)
			trueDefault, timestampDefault := "CAST('t' AS BOOLEAN)", "CURRENT_TIMESTAMP"
			require.Equal(t, []column{
				{"id", 23, -1, true, false, nil}, {"label", 1043, -1, true, false, nil}, {"active", 16, -1, false, true, &trueDefault},
				{"account_id", 23, -1, true, false, nil}, {"entry_no", 20, -1, true, false, nil},
				{"amount", 1700, (12<<16 | 2) + 4, true, false, nil}, {"booked", 1082, -1, false, false, nil},
				{"created_at", 1114, -1, false, true, &timestampDefault},
			}, cols)

			rows, err = conn.Query(ctx, sqlalchemyColumnsSQL, "public", "mydu4_entry")
			require.NoError(t, err)
			var reflectedTypes []string
			for rows.Next() {
				var typeName string
				require.NoError(t, rows.Scan(nil, &typeName, nil, nil, nil, nil, nil, nil, nil))
				reflectedTypes = append(reflectedTypes, typeName)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"integer", "bigint", "numeric(12,2)", "date", "timestamp without time zone"}, reflectedTypes)

			for table, expected := range map[string][]string{"mydu4_account": {"id"}, "mydu4_entry": {"account_id", "entry_no"}} {
				rows, err := conn.Query(ctx, jdbcPrimaryKeysSQL, "public", table)
				require.NoError(t, err)
				var fields []string
				for rows.Next() {
					var name, pk string
					var seq int
					require.NoError(t, rows.Scan(nil, nil, nil, &name, &seq, &pk))
					fields = append(fields, name)
					require.Equal(t, len(fields), seq)
					require.NotEmpty(t, pk)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, expected, fields)
			}
			var source, target, targetSchema, name, definition string
			err = conn.QueryRow(ctx, `SELECT fa.attname, pc.relname, nsp_ref.nspname, pa.attname, pg_catalog.pg_get_constraintdef(con.oid,true)
				FROM pg_catalog.pg_constraint con
				JOIN pg_catalog.pg_class fc ON fc.oid=con.conrelid JOIN pg_catalog.pg_class pc ON pc.oid=con.confrelid
				JOIN pg_catalog.pg_namespace nsp_ref ON pc.relnamespace=nsp_ref.oid
				JOIN pg_catalog.pg_attribute fa ON fa.attrelid=fc.oid AND fa.attnum=con.conkey[1]
				JOIN pg_catalog.pg_attribute pa ON pa.attrelid=pc.oid AND pa.attnum=con.confkey[1]
				JOIN pg_catalog.pg_class pi ON pi.oid=con.conindid AND pi.relkind='i'
				WHERE fc.relname=$1 AND con.contype='f'`, "mydu4_entry").Scan(&source, &target, &targetSchema, &name, &definition)
			require.NoError(t, err)
			require.Equal(t, []string{"account_id", "mydu4_account", "id"}, []string{source, target, name})
			require.Equal(t, "public", targetSchema) // SQLAlchemy uses this for explicit-schema reflection.
			require.Equal(t, "FOREIGN KEY (account_id) REFERENCES mydu4_account(id)", definition)
			var index string
			var attnum int
			var unique bool
			err = conn.QueryRow(ctx, `SELECT ci.relname,i.indkey[1],pg_catalog.pg_get_indexdef(ci.oid,1,false),i.indisunique
				FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ci ON ci.oid=i.indexrelid
				JOIN pg_catalog.pg_class ct ON ct.oid=i.indrelid
				WHERE ct.relname=$1 AND NOT i.indisprimary`, "mydu4_entry").Scan(&index, &attnum, &name, &unique)
			require.NoError(t, err)
			require.Equal(t, "mydu4_entry_booked_idx", index)
			require.Equal(t, "booked", name)
			require.Equal(t, 4, attnum)
			require.False(t, unique)

			t.Run("sqlalchemy_get_indexes", func(t *testing.T) {
				var tableOID int64
				err := conn.QueryRow(ctx, `SELECT c.oid FROM pg_catalog.pg_class c
					JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
					WHERE n.nspname='public' AND c.relname='mydu4_entry'`).Scan(&tableOID)
				require.NoError(t, err)
				rows, err := conn.Query(ctx, sqlalchemyIndexesSQL, tableOID)
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				field := rows.FieldDescriptions()[5]
				require.Equal(t, "indoption", field.Name)
				require.Equal(t, uint32(25), field.DataTypeOID) // PG text
				var name, options string
				var unique bool
				var columns []string
				require.NoError(t, rows.Scan(nil, &name, &unique, nil, nil, &options, nil, nil, nil, nil, nil, &columns, nil, nil))
				require.Equal(t, "mydu4_entry_booked_idx", name)
				require.False(t, unique)
				require.Equal(t, "0", options) // SQLAlchemy expects int2vector text.
				require.Equal(t, []string{"booked"}, columns)
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			})
		})
	}

	t.Run("remaining_type_oids", func(t *testing.T) {
		_, err := seed.Exec(ctx, `CREATE TABLE public.mydu4_types (s SMALLINT, r REAL, d DOUBLE PRECISION,
			z TIMESTAMPTZ, b BYTEA, j JSON, fallback UUID, amount DECIMAL(12,2), amounts DECIMAL(12,2)[])`)
		require.NoError(t, err)
		rows, err := seed.Query(ctx, `SELECT a.atttypid, a.atttypmod, pg_catalog.format_type(a.atttypid, a.atttypmod)
			FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
			WHERE c.relname='mydu4_types' ORDER BY a.attnum`)
		require.NoError(t, err)
		type pgType struct {
			OID  int64
			Mod  int32
			Name string
		}
		types, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pgType])
		require.NoError(t, err)
		require.Equal(t, []pgType{
			{21, -1, "smallint"}, {700, -1, "real"}, {701, -1, "double precision"}, {1184, -1, "timestamp with time zone"},
			{17, -1, "bytea"}, {114, -1, "json"}, {25, -1, "text"},
			{1700, (12<<16 | 2) + 4, "numeric(12,2)"}, {25, -1, "text"},
		}, types)
	})

	t.Run("foreign_key_definitions", func(t *testing.T) {
		for _, ddl := range []string{
			`CREATE TABLE public.node (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES node(id))`,
			`CREATE TABLE public."ledger.account" (id INTEGER PRIMARY KEY)`,
			`CREATE TABLE public."MixedEntry" ("KeyID" INTEGER, "select" INTEGER, "Parent ID" INTEGER, "a""b" INTEGER,
				account_id INTEGER REFERENCES public."LEDGER.account"(id), PRIMARY KEY ("select", keyid),
				FOREIGN KEY ("parent id", "a""b") REFERENCES public."MixedEntry"("select", keyid))`,
		} {
			_, err := seed.Exec(ctx, ddl)
			require.NoError(t, err)
		}

		// SQLAlchemy reads the optional schema and table as separate, possibly quoted tokens.
		const identifier = `(?:"(?:[^"]|"")+"|\w+)`
		target := regexp.MustCompile(` REFERENCES (?:(` + identifier + `)\.)?(` + identifier + `)\(`)
		for _, tc := range []struct {
			name, child, schema, table, definition string
			firstColumn                            int
		}{
			{"self_reference", "node", "", "node", `FOREIGN KEY (parent_id) REFERENCES node(id)`, 2},
			{"dotted_table_default", "MixedEntry", "", "ledger.account", `FOREIGN KEY (account_id) REFERENCES "ledger.account"(id)`, 5},
			{"dotted_table_public", "MixedEntry", "public", "ledger.account", `FOREIGN KEY (account_id) REFERENCES "ledger.account"(id)`, 5},
			{"mixed_identifiers", "MixedEntry", "", "MixedEntry", `FOREIGN KEY ("Parent ID", "a""b") REFERENCES "MixedEntry"("select", "KeyID")`, 3},
		} {
			t.Run(tc.name, func(t *testing.T) {
				filter := `pg_catalog.pg_table_is_visible(child.oid)`
				args := []any{tc.child, tc.firstColumn}
				if tc.schema != "" {
					filter = `n.nspname = $3`
					args = append(args, tc.schema)
				}
				var definition, referencedSchema string
				err := seed.QueryRow(ctx, `SELECT pg_catalog.pg_get_constraintdef(c.oid, true), ref.nspname
					FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class child ON child.oid = c.conrelid
					JOIN pg_catalog.pg_namespace n ON n.oid = child.relnamespace
					JOIN pg_catalog.pg_class parent ON parent.oid = c.confrelid
					JOIN pg_catalog.pg_namespace ref ON ref.oid = parent.relnamespace
					WHERE c.contype = 'f' AND child.relname = $1 AND c.conkey[1] = $2 AND `+filter, args...).Scan(&definition, &referencedSchema)
				require.NoError(t, err)
				require.Equal(t, tc.definition, definition)
				m := target.FindStringSubmatch(definition)
				require.Len(t, m, 3)
				require.Empty(t, m[1]) // A visible target has no qualifier in the definition.
				require.Equal(t, tc.table, strings.Trim(m[2], `"`))
				require.Equal(t, "public", referencedSchema) // Used by SQLAlchemy for explicit schema="public".
			})
		}
	})

	t.Run("foreign_key_search_path", func(t *testing.T) {
		_, err := seed.Exec(ctx, `CREATE SCHEMA fk_other`)
		require.NoError(t, err)
		for _, tc := range []struct{ use, target string }{
			{"USE public", "mydu4_account"},
			{"USE fk_other", "public.mydu4_account"},
		} {
			_, err := seed.Exec(ctx, tc.use)
			require.NoError(t, err)
			var plain, pretty string
			err = seed.QueryRow(ctx, `SELECT pg_catalog.pg_get_constraintdef(c.oid), pg_catalog.pg_get_constraintdef(c.oid,true)
				FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class child ON child.oid=c.conrelid
				WHERE child.relname='mydu4_entry' AND c.contype='f'`).Scan(&plain, &pretty)
			require.NoError(t, err)
			require.Equal(t, "FOREIGN KEY (account_id) REFERENCES "+tc.target+"(id)", pretty)
			require.Equal(t, pretty, plain)
		}
	})
	t.Run("grafana", func(t *testing.T) {
		// Captured from the Grafana PostgreSQL datasource v13.0.7 (2dce5aa2).
		show, err := os.ReadFile("testdata/grafana/showTables.sql")
		require.NoError(t, err)
		schema, err := os.ReadFile("testdata/grafana/getSchema.sql")
		require.NoError(t, err)
		for _, ddl := range []string{
			`CREATE SCHEMA postgres`, `CREATE TABLE postgres.user_table (id INTEGER)`,
			`CREATE SCHEMA "Case.Schema"`, `CREATE TABLE "Case.Schema"."Mixed.Table" ("Mixed.Col" INTEGER)`,
		} {
			_, err = seed.Exec(ctx, ddl)
			require.NoError(t, err)
		}
		for _, mode := range []string{"simple_protocol", "cache_statement"} {
			t.Run(mode, func(t *testing.T) {
				conn, err := pgx.Connect(ctx, dsn+"?default_query_exec_mode="+mode)
				require.NoError(t, err)
				defer conn.Close(ctx)
				for _, query := range []string{
					`SELECT x FROM (VALUES (1)) AS parse_ident('x')`,
					`SELECT x FROM (VALUES (1)) parse_ident('x')`,
				} {
					var x int
					require.NoError(t, conn.QueryRow(ctx, query).Scan(&x), query)
					require.Equal(t, 1, x, query)
				}

				showTables := func() []string {
					rows, err := conn.Query(ctx, string(show))
					require.NoError(t, err)
					names, err := pgx.CollectRows(rows, pgx.RowTo[string])
					require.NoError(t, err)
					return names
				}
				type column struct{ Name, Type string }
				getSchema := func(table string) []column {
					query := strings.ReplaceAll(string(schema), "'mydu4_account'", "'"+sqlStringLiteral(table)+"'")
					rows, err := conn.Query(ctx, query)
					require.NoError(t, err)
					cols, err := pgx.CollectRows(rows, pgx.RowToStructByPos[column])
					require.NoError(t, err)
					return cols
				}
				names := showTables()
				require.Contains(t, names, "mydu4_account")
				require.Contains(t, names, "mydu4_entry")
				require.Contains(t, names, "user_table") // "$user" expands to postgres.
				require.Contains(t, names, `"Case.Schema"."Mixed.Table"`)
				require.ElementsMatch(t, []column{{"id", "INTEGER"}, {"label", "VARCHAR"}, {"active", "BOOLEAN"}}, getSchema("mydu4_account"))
				entry := []column{{"account_id", "INTEGER"}, {"entry_no", "BIGINT"}, {"amount", "DECIMAL(12,2)"}, {"booked", "DATE"}, {"created_at", "TIMESTAMP"}}
				require.ElementsMatch(t, entry, getSchema("public.mydu4_entry"))
				// PostgreSQL 16 also compares the quoted spelling to the parsed, unquoted component.
				require.Empty(t, getSchema(`"Case.Schema"."Mixed.Table"`))

				_, err = conn.Exec(ctx, `SET search_path TO ' "Case.Schema" '`)
				require.NoError(t, err)
				names = showTables() // Reuse the cached statement after SET.
				require.Contains(t, names, "public.mydu4_account")
				require.NotContains(t, names, "mydu4_account")
				require.Contains(t, names, "postgres.user_table")
				require.Contains(t, names, `"Mixed.Table"`)
				require.Empty(t, getSchema("mydu4_account"))
				require.ElementsMatch(t, entry, getSchema("public.mydu4_entry"))
				require.Equal(t, []column{{`"Mixed.Col"`, "INTEGER"}}, getSchema(`"Mixed.Table"`))
			})
		}
	})

}

// Captured pgJDBC getPrimaryKeys query, with whitespace normalized.
const jdbcPrimaryKeysSQL = `SELECT
    result.TABLE_CAT AS "TABLE_CAT", result.TABLE_SCHEM AS "TABLE_SCHEM", result.TABLE_NAME AS "TABLE_NAME",
    result.COLUMN_NAME AS "COLUMN_NAME", result.KEY_SEQ AS "KEY_SEQ", result.PK_NAME AS "PK_NAME"
FROM (
    SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM, ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME,
        (information_schema._pg_expandarray(con.conkey)).n AS KEY_SEQ, con.conname AS PK_NAME,
        information_schema._pg_expandarray(con.conkey) AS KEYS, a.attnum AS A_ATTNUM
    FROM pg_catalog.pg_constraint con
        JOIN pg_catalog.pg_class ct ON (con.conrelid = ct.oid)
        JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid)
        JOIN pg_catalog.pg_attribute a ON (a.attrelid = ct.oid)
    WHERE con.contype = 'p' AND n.nspname OPERATOR(pg_catalog.=) $1 AND ct.relname OPERATOR(pg_catalog.=) $2
) result WHERE result.A_ATTNUM = (result.KEYS).x ORDER BY result.table_name, result.pk_name, result.key_seq`

// Captured SQLAlchemy 2.1.9 get_columns query with bind parameters restored.
const sqlalchemyColumnsSQL = `SELECT pg_catalog.pg_attribute.attname AS name,
    pg_catalog.format_type(pg_catalog.pg_attribute.atttypid, pg_catalog.pg_attribute.atttypmod) AS format_type,
    CASE WHEN pg_catalog.pg_attribute.atthasdef THEN (SELECT pg_catalog.pg_get_expr(pg_catalog.pg_attrdef.adbin, pg_catalog.pg_attrdef.adrelid) AS pg_get_expr_1
FROM pg_catalog.pg_attrdef
WHERE pg_catalog.pg_attribute.atthasdef
      AND pg_catalog.pg_attrdef.adrelid = pg_catalog.pg_attribute.attrelid
      AND pg_catalog.pg_attrdef.adnum = pg_catalog.pg_attribute.attnum) ELSE NULL END AS "default",
    pg_catalog.pg_attribute.attnotnull AS not_null, pg_catalog.pg_class.relname AS table_name, pg_catalog.pg_description.description AS comment, pg_catalog.pg_attribute.attgenerated AS generated,
    CASE WHEN (pg_catalog.pg_attribute.attidentity != '') THEN (SELECT json_build_object('always', pg_catalog.pg_attribute.attidentity = 'a', 'start', pg_catalog.pg_sequence.seqstart, 'increment', pg_catalog.pg_sequence.seqincrement, 'minvalue', pg_catalog.pg_sequence.seqmin, 'maxvalue', pg_catalog.pg_sequence.seqmax, 'cache', pg_catalog.pg_sequence.seqcache, 'cycle', pg_catalog.pg_sequence.seqcycle) AS json_build_object_1
FROM pg_catalog.pg_sequence
WHERE pg_catalog.pg_attribute.attidentity != ''
      AND pg_catalog.pg_sequence.seqrelid = CAST(CAST(pg_catalog.pg_get_serial_sequence(CAST(CAST(pg_catalog.pg_attribute.attrelid AS REGCLASS) AS TEXT), pg_catalog.pg_attribute.attname) AS REGCLASS) AS OID)) ELSE NULL END AS identity_options,
    CASE WHEN (pg_catalog.pg_attribute.attcollation != 0 AND (SELECT pg_catalog.pg_type.typcollation
FROM pg_catalog.pg_type
WHERE pg_catalog.pg_type.oid = pg_catalog.pg_attribute.atttypid) != pg_catalog.pg_attribute.attcollation) THEN (SELECT json_build_object('name', pg_catalog.pg_collation.collname, 'schema',
    CASE WHEN pg_catalog.pg_collation_is_visible(pg_catalog.pg_collation.oid) THEN NULL ELSE pg_catalog.pg_namespace.nspname END) AS json_build_object_9
FROM pg_catalog.pg_collation
JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_collation.collnamespace
WHERE pg_catalog.pg_collation.oid = pg_catalog.pg_attribute.attcollation) ELSE NULL END AS collation
FROM pg_catalog.pg_class
LEFT OUTER JOIN pg_catalog.pg_attribute ON pg_catalog.pg_class.oid = pg_catalog.pg_attribute.attrelid
      AND pg_catalog.pg_attribute.attnum > 0 AND NOT pg_catalog.pg_attribute.attisdropped
LEFT OUTER JOIN pg_catalog.pg_description ON pg_catalog.pg_description.objoid = pg_catalog.pg_attribute.attrelid
      AND pg_catalog.pg_description.objsubid = pg_catalog.pg_attribute.attnum
JOIN pg_catalog.pg_namespace ON pg_catalog.pg_namespace.oid = pg_catalog.pg_class.relnamespace
WHERE pg_catalog.pg_class.relkind = ANY (ARRAY['r', 'p', 'f', 'v', 'm'])
      AND pg_catalog.pg_namespace.nspname = $1
      AND pg_catalog.pg_class.relname IN ($2)
ORDER BY pg_catalog.pg_class.relname, pg_catalog.pg_attribute.attnum`

// Captured SQLAlchemy 2.1.9 get_indexes query, parameterized by table OID.
const sqlalchemyIndexesSQL = `SELECT pg_catalog.pg_index.indrelid, pg_catalog.pg_class.relname,
    pg_catalog.pg_index.indisunique, pg_catalog.pg_index.indisvalid,
    pg_catalog.pg_constraint.conrelid IS NOT NULL AS has_constraint,
    pg_catalog.pg_index.indoption, pg_catalog.pg_class.reloptions, pg_catalog.pg_class.relam,
    CASE WHEN (pg_catalog.pg_index.indpred IS NOT NULL) THEN pg_catalog.pg_get_expr(pg_catalog.pg_index.indpred, pg_catalog.pg_index.indrelid) END AS filter_definition,
    pg_catalog.pg_index.indnkeyatts, pg_catalog.pg_index.indnullsnotdistinct,
    idx_cols.elements, idx_cols.elements_is_expr, idx_cols.elements_opclass
FROM pg_catalog.pg_index JOIN pg_catalog.pg_class ON pg_catalog.pg_index.indexrelid = pg_catalog.pg_class.oid
LEFT OUTER JOIN (SELECT idx_attr.indexrelid AS indexrelid, min(idx_attr.indrelid) AS min_1,
    array_agg(idx_attr.element ORDER BY idx_attr.ord) AS elements,
    array_agg(idx_attr.is_expr ORDER BY idx_attr.ord) AS elements_is_expr,
    array_agg(idx_attr.att_opclass ORDER BY idx_attr.ord) AS elements_opclass
FROM (SELECT idx.indexrelid AS indexrelid, idx.indrelid AS indrelid, idx.ord AS ord,
    CASE WHEN (idx.attnum = 0) THEN pg_catalog.pg_get_indexdef(idx.indexrelid, idx.ord + 1, true) ELSE CAST(pg_catalog.pg_attribute.attname AS TEXT) END AS element,
    idx.attnum = 0 AS is_expr, CAST(idx.att_opclass AS BIGINT) AS att_opclass
FROM (SELECT pg_catalog.pg_index.indexrelid AS indexrelid, pg_catalog.pg_index.indrelid AS indrelid,
    unnest(pg_catalog.pg_index.indkey) AS attnum,
    unnest(pg_catalog.pg_index.indclass) AS att_opclass, generate_subscripts(pg_catalog.pg_index.indkey, 1) AS ord
FROM pg_catalog.pg_index
WHERE NOT pg_catalog.pg_index.indisprimary
    AND pg_catalog.pg_index.indrelid IN ($1)) AS idx
LEFT OUTER JOIN pg_catalog.pg_attribute ON pg_catalog.pg_attribute.attnum = idx.attnum
    AND pg_catalog.pg_attribute.attrelid = idx.indrelid
WHERE idx.indrelid IN ($1)) AS idx_attr GROUP BY idx_attr.indexrelid) AS idx_cols ON pg_catalog.pg_index.indexrelid = idx_cols.indexrelid
LEFT OUTER JOIN pg_catalog.pg_constraint ON pg_catalog.pg_index.indrelid = pg_catalog.pg_constraint.conrelid
    AND pg_catalog.pg_index.indexrelid = pg_catalog.pg_constraint.conindid
    AND pg_catalog.pg_constraint.contype = ANY (ARRAY['p', 'u', 'x'])
WHERE pg_catalog.pg_index.indrelid IN ($1) AND NOT pg_catalog.pg_index.indisprimary
ORDER BY pg_catalog.pg_index.indrelid, pg_catalog.pg_class.relname`
