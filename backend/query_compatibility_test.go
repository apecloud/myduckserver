package backend_test

import (
	"testing"

	"github.com/apecloud/myduckserver/harness"
	"github.com/apecloud/myduckserver/transpiler"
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
	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE extrema (i BIGINT, s VARCHAR(16))")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO extrema VALUES (-3, '12.5'), (7, 'word'), (8, NULL), (NULL, '5')")

	tests := []struct {
		name, query string
		want        []sql.Row
	}{
		{
			"GREATEST and LEAST mixed columns",
			"SELECT GREATEST(i, s), LEAST(s, i), GREATEST(s, '2'), LEAST(i, 0) " +
				"FROM extrema WHERE i IN (-3, 7) ORDER BY i",
			[]sql.Row{{12.5, -3.0, "2", -3}, {7.0, 7.0, "word", 0}},
		},
		{
			"GREATEST and LEAST homogeneous columns",
			"SELECT GREATEST(s, '2'), LEAST(s, '2'), GREATEST(i, 9007199254740993), LEAST(i, 0) " +
				"FROM extrema WHERE i = -3",
			[]sql.Row{{"2", "12.5", int64(9007199254740993), -3}},
		},
		{
			"GREATEST and LEAST propagate NULL",
			"SELECT GREATEST(i, s), LEAST(i, s), GREATEST(s, '2'), LEAST(i, 0) " +
				"FROM extrema WHERE i IS NULL OR s IS NULL ORDER BY i IS NULL",
			[]sql.Row{{nil, nil, nil, 0}, {nil, nil, "5", nil}},
		},
		{
			"GREATEST and LEAST derived columns",
			"SELECT GREATEST(d.S, d.I, 10), LEAST(d.I, d.S, 10) FROM (SELECT * FROM extrema) AS d WHERE d.i = -3",
			[]sql.Row{{12.5, -3.0}},
		},
		{
			"GREATEST and LEAST union column coercion",
			"SELECT d.x, d.s, GREATEST(d.x, d.s), LEAST(d.x, d.s) FROM " +
				"(SELECT i AS x, s FROM extrema WHERE i=7 UNION ALL SELECT s AS x, s FROM extrema WHERE i=7) AS d ORDER BY d.x",
			[]sql.Row{{"7", "word", "word", "7"}, {"word", "word", "word", "word"}},
		},
		{
			"GREATEST and LEAST union scalar subquery projection",
			"SELECT d.x, d.s, GREATEST(d.x, d.s), LEAST(d.x, d.s) FROM " +
				"(SELECT (SELECT e.i), e.s FROM extrema AS e WHERE e.i=7 " +
				"UNION ALL SELECT s AS x, s FROM extrema WHERE i=7) AS d(x,s) ORDER BY d.x",
			[]sql.Row{{"7", "word", "word", "7"}, {"word", "word", "word", "word"}},
		},
		{
			"GREATEST and LEAST union with VALUES star",
			"SELECT d.x, GREATEST(d.x,'10'), LEAST(d.x,'10') FROM " +
				"(SELECT BIT_COUNT(i) AS k, i AS x FROM extrema WHERE i=7 " +
				"UNION ALL SELECT * FROM (VALUES ROW(3,'word')) AS v) AS d ORDER BY d.x",
			[]sql.Row{{"7", "7", "10"}, {"word", "word", "10"}},
		},
		{
			"GREATEST and LEAST scalar subquery arguments",
			"SELECT GREATEST((SELECT e.i), '2'), LEAST('2', (SELECT e.i)) FROM extrema AS e WHERE i=7",
			[]sql.Row{{7.0, 2.0}},
		},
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
			"FIELD grouped by position",
			"SELECT FIELD(id + 1, (SELECT 2)) AS pos FROM u GROUP BY 1 ORDER BY pos",
			[]sql.Row{{0}, {1}},
		},
		{
			"FIELD correlated lookup in a scalar subquery",
			"SELECT p.id, (SELECT FIELD(p.id, (SELECT 2))) FROM u AS p ORDER BY p.id",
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
	t.Run("FIELD volatile lookup in a correlated SELECT without FROM", func(t *testing.T) {
		db := h.Provider().Storage()
		_, err := db.Exec("CREATE SEQUENCE field_lookup_seq")
		require.NoError(t, err)
		query, err := transpiler.TranslateWithSQLGlot(
			"SELECT (SELECT FIELD(NEXTVAL('field_lookup_seq'), (SELECT 2)) WHERE p.id > 0) AS pos " +
				"FROM (SELECT 1 AS id UNION ALL SELECT 2) AS p")
		require.NoError(t, err)

		var misses, matches, calls int
		err = db.QueryRow("SELECT countif(pos = 0), countif(pos = 1) FROM ("+query+") AS results").Scan(&misses, &matches)
		require.NoError(t, err)
		require.NoError(t, db.QueryRow("SELECT currval('field_lookup_seq')").Scan(&calls))
		require.Equal(t, [3]int{1, 1, 2}, [3]int{misses, matches, calls}, "misses, matches, sequence calls")
	})
}
