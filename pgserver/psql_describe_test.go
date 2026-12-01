package pgserver

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/apecloud/myduckserver/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestPSQL17Describe(t *testing.T) {
	testPSQL17Describe(t, "myduck")
}

func TestPSQL17DescribeMemory(t *testing.T) {
	testPSQL17Describe(t, "memory")
}

// Replay the simple-query messages from psql -E. Read text rows as psql does,
// including the positional fields and the t/f booleans used to choose footers.
func testPSQL17Describe(t *testing.T, database string) {
	raw, err := os.ReadFile("testdata/psql17_describe.sql")
	require.NoError(t, err)
	queries := make(map[string]string)
	for _, block := range strings.Split(strings.TrimSpace(string(raw)), "\n\n") {
		name, query, ok := strings.Cut(block, "\n")
		require.True(t, ok)
		queries[strings.TrimPrefix(name, "-- ")] = query
	}

	env := testutil.NewTestEnv()
	env.ExtraArgs = []string{"--address=127.0.0.1", "--default-db=" + database}
	dir := testutil.CreateTestDir(t)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	require.NoError(t, testutil.StartDuckSqlServer(t, dir, nil, env))
	defer testutil.StopDuckSqlServer(t, env.DuckProcess)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, "postgresql://postgres@127.0.0.1:"+strconv.Itoa(env.DuckPgPort)+"/postgres")
	require.NoError(t, err)
	defer conn.Close(ctx)
	var currentDatabase string
	require.NoError(t, conn.QueryRow(ctx, "SELECT current_database()").Scan(&currentDatabase))
	require.Equal(t, database, currentDatabase)

	exec := func(statement string) {
		t.Helper()
		_, err := conn.PgConn().Exec(ctx, statement).ReadAll()
		require.NoError(t, err)
	}
	read := func(name, oid string) [][]string {
		t.Helper()
		require.Contains(t, queries, name)
		stmt := strings.ReplaceAll(queries[name], "$OID", oid)
		results, err := conn.PgConn().Exec(ctx, stmt).ReadAll()
		require.NoError(t, err, "%s", name)
		require.Len(t, results, 1)
		var rows [][]string
		for _, row := range results[0].Rows {
			fields := make([]string, len(row))
			for i, field := range row {
				fields[i] = string(field)
			}
			rows = append(rows, fields)
		}
		return rows
	}
	for _, ddl := range []string{
		"CREATE SCHEMA shop",
		"CREATE TABLE public.customers (shadow INTEGER)",
		"CREATE TABLE shop.customers (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, active BOOLEAN DEFAULT true)",
		"CREATE TABLE shop.orders (order_id BIGINT, line_no INTEGER, customer_id INTEGER NOT NULL REFERENCES shop.customers(id), amount NUMERIC(12,2) DEFAULT 0, booked DATE, PRIMARY KEY(order_id,line_no))",
		"CREATE INDEX orders_booked_idx ON shop.orders(booked)",
	} {
		exec(ddl)
	}

	require.Equal(t, [][]string{{"public", "pg_database_owner"}, {"shop", "postgres"}}, read("schemas", ""))
	require.Equal(t, [][]string{{"public", "customers", "table", "postgres"}}, read("tables", ""))

	exec("SET search_path TO shop, public")
	require.Equal(t, [][]string{{"shop", "customers", "table", "postgres"}, {"shop", "orders", "table", "postgres"}}, read("tables", ""))
	orders := read("qualified", "")
	require.Len(t, orders, 1)
	require.Equal(t, []string{"shop", "orders"}, orders[0][1:])
	customers := read("unqualified", "")
	require.Len(t, customers, 1)
	require.Equal(t, []string{"shop", "customers"}, customers[0][1:])
	orderOID, customerOID := orders[0][0], customers[0][0]
	require.NotEqual(t, orderOID, customerOID)

	for _, oid := range []string{orderOID, customerOID} {
		relation := read("relation", oid)
		require.Len(t, relation, 1)
		require.Equal(t, []string{"r", "t", "f", "t"}, relation[0][1:5])
		for _, name := range []string{"policies", "statistics", "publications", "triggers", "parents", "children"} {
			require.Empty(t, read(name, oid), name)
		}
	}
	require.Equal(t, [][]string{
		{"order_id", "bigint", "", "t", "", "", ""},
		{"line_no", "integer", "", "t", "", "", ""},
		{"customer_id", "integer", "", "t", "", "", ""},
		{"amount", "numeric(12,2)", "0", "f", "", "", ""},
		{"booked", "date", "", "f", "", "", ""},
	}, read("columns", orderOID))
	require.Equal(t, [][]string{
		{"id", "integer", "", "t", "", "", ""},
		{"name", "character varying", "", "t", "", "", ""},
		{"active", "boolean", "CAST('t' AS BOOLEAN)", "f", "", "", ""},
	}, read("columns", customerOID))

	indexes := read("indexes", orderOID)
	require.Len(t, indexes, 2)
	require.Equal(t, []string{"orders_order_id_line_no_pkey", "t", "t"}, indexes[0][:3])
	require.Contains(t, indexes[0][5], "(order_id, line_no)")
	require.Equal(t, []string{"orders_booked_idx", "f", "f"}, indexes[1][:3])
	require.Contains(t, indexes[1][5], "(booked)")
	customerIndexes := read("indexes", customerOID)
	require.Len(t, customerIndexes, 1)
	require.Equal(t, "customers_id_pkey", customerIndexes[0][0])

	fks := read("foreign_keys", orderOID)
	require.Len(t, fks, 1)
	require.Equal(t, "orders_customer_id_id_fkey", fks[0][1])
	require.Regexp(t, `^FOREIGN KEY \(customer_id\) REFERENCES (shop\.)?customers\(id\)$`, fks[0][2])
	incoming := read("referenced_by", customerOID)
	require.Len(t, incoming, 1)
	require.Equal(t, fks[0][1], incoming[0][0])
	require.Regexp(t, `^(shop\.)?orders$`, incoming[0][1])
	require.Equal(t, fks[0][2], incoming[0][2])
	require.Empty(t, read("referenced_by", orderOID))
	require.Empty(t, read("foreign_keys", customerOID))

	exec("SET search_path TO public, shop")
	require.Equal(t, [][]string{{"public", "customers", "table", "postgres"}, {"shop", "orders", "table", "postgres"}}, read("tables", ""))
	require.Equal(t, "public", read("unqualified", "")[0][1])
	// A qualified description must still identify the referenced table when a
	// different schema shadows its name in PG and the physical path is shop.
	exec("USE shop")
	require.Contains(t, read("foreign_keys", orderOID)[0][2], "REFERENCES shop.customers(id)")
	exec("USE public")
	exec(`CREATE SCHEMA "Shop, North"`)
	exec(`CREATE TABLE "Shop, North".customers (id INTEGER)`)
	exec(`SET search_path TO 'Shop, North', __sys__, performance_schema, shop`)
	require.Equal(t, [][]string{{"Shop, North", "customers", "table", "postgres"}, {"shop", "orders", "table", "postgres"}}, read("tables", ""))
	exec("RESET search_path")
	require.Equal(t, [][]string{{"public", "customers", "table", "postgres"}}, read("tables", ""))
}
