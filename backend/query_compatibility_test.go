package backend_test

import (
	"testing"

	"github.com/apecloud/myduckserver/harness"
	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

func TestMySQLQueryCompatibility(t *testing.T) {
	h := harness.NewDefaultDuckHarness()
	e, err := h.NewEngine(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })

	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE t (i INT PRIMARY KEY, s VARCHAR(16), bin BLOB, v VARCHAR(16))")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO t VALUES (1, 'b', 'b', '1x'), (2, 'a', 'a', '0x'), (3, 'a', NULL, NULL)")

	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE u (id INT, b BLOB, n INT)")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO u VALUES (1, '01', NULL), (2, '01', 7)")
	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE v (b BLOB)")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO v VALUES (UNHEX('0931'))")
	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE probe (id INT, needle VARCHAR(8), code INT)")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO probe VALUES (1, NULL, 169), (2, 'b', 65)")

	tests := []struct {
		name, query string
		want        []sql.Row
	}{
		{
			"grouped order by projection alias",
			"SELECT s AS label, i AS s FROM t GROUP BY i ORDER BY s LIMIT 1",
			[]sql.Row{{"b", 1}},
		},
		{
			"derived group by source column",
			"SELECT d.i FROM (SELECT s AS i, COUNT(*) AS n FROM t GROUP BY i) AS d",
			[]sql.Row{{"b"}, {"a"}, {"a"}},
		},
		{
			"sibling derived group aliases",
			"SELECT d.i, e.n FROM (SELECT s AS i, COUNT(*) AS n FROM t GROUP BY i) AS d " +
				"JOIN (SELECT s AS k, COUNT(*) AS n FROM t GROUP BY k) AS e ON d.i = e.k ORDER BY d.i",
			[]sql.Row{{"a", 2}, {"a", 2}, {"b", 1}},
		},
		{
			"TRIM nested input",
			"SELECT TRIM('x' FROM SUBSTRING_INDEX(CONCAT('xx', s, 'xx,rest'), ',', 1)) FROM t WHERE i = 1",
			[]sql.Row{{"b"}},
		},
		{
			"TRIM nested removal string",
			"SELECT TRIM(SUBSTRING_INDEX(CONCAT(s, ',rest'), ',', 1) FROM 'bbabb') FROM t WHERE i = 1",
			[]sql.Row{{"a"}},
		},
		{
			"FIELD binary strings",
			"SELECT FIELD('never', bin, 'other'), FIELD('A', bin, 'A'), FIELD(bin, 'a', 'b') FROM t ORDER BY i",
			[]sql.Row{{0, 2, 2}, {0, 2, 1}, {0, 2, 0}},
		},
		{
			"XOR parenthesized NOT",
			"SELECT v XOR NOT v, v XOR (NOT v) FROM t ORDER BY i",
			[]sql.Row{{true, true}, {true, true}, {nil, nil}},
		},
		{
			"TRIM binary CHAR input",
			"SELECT HEX(TRIM('x' FROM CHAR(i+64))) FROM t WHERE i=1",
			[]sql.Row{{"41"}},
		},
		{
			"TRIM binary CHAR removal string",
			"SELECT HEX(TRIM(CHAR(i+119) FROM 'xxAxx')) FROM t WHERE i=1",
			[]sql.Row{{"41"}},
		},
		{
			"FIELD nullable numeric column",
			"SELECT id, FIELD('1', b, n) FROM u ORDER BY id",
			[]sql.Row{{1, 1}, {2, 1}},
		},
		{
			"FIELD numeric comparison uses raw bytes",
			"SELECT HEX(b), FIELD(1,b), FIELD(0,b) FROM v",
			[]sql.Row{{"0931", 1, 0}},
		},
		{
			"FIELD scalar subquery as lookup value",
			"SELECT id, FIELD((SELECT MAX(id) FROM u), id, 2) FROM u ORDER BY id",
			[]sql.Row{{1, 2}, {2, 1}},
		},
		{
			"FIELD scalar subquery as candidate",
			"SELECT id, FIELD(id, (SELECT MAX(id) FROM u)) FROM u ORDER BY id",
			[]sql.Row{{1, 0}, {2, 1}},
		},
		{
			"FIELD skips candidates for a NULL lookup value",
			"SELECT id, FIELD(needle, TRIM(CHAR(code) FROM 'b'), (SELECT MAX(needle) FROM probe)) FROM probe ORDER BY id",
			[]sql.Row{{1, 0}, {2, 1}},
		},
		{
			"FIELD skips a correlated candidate for a NULL lookup value",
			"SELECT p.id, FIELD(p.needle, (SELECT TRIM(CHAR(p.code) FROM 'b'))) FROM probe p ORDER BY p.id",
			[]sql.Row{{1, 0}, {2, 1}},
		},
		{
			"derived UNION ALL with an empty branch",
			"SELECT d.i FROM (SELECT s AS i, COUNT(*) AS n FROM t GROUP BY i " +
				"UNION ALL SELECT s, 1 FROM t WHERE i=0) AS d ORDER BY d.i",
			[]sql.Row{{"a"}, {"a"}, {"b"}},
		},
		{
			"derived UNION ALL group by source columns",
			"SELECT d.i, d.n FROM (SELECT s AS i, COUNT(*) AS n FROM t AS l GROUP BY i " +
				"UNION ALL SELECT s AS i, COUNT(*) AS n FROM t AS r GROUP BY i) AS d ORDER BY d.i",
			[]sql.Row{{"a", 1}, {"a", 1}, {"a", 1}, {"a", 1}, {"b", 1}, {"b", 1}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := enginetest.NewContext(h)
			enginetest.TestQueryWithContext(t, ctx, e, h, tc.query, tc.want, nil, nil, nil)
		})
	}
}
