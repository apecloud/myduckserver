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

	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE t (i INT PRIMARY KEY, s VARCHAR(16))")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO t VALUES (1, 'b'), (2, 'a'), (3, 'a')")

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
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := enginetest.NewContext(h)
			enginetest.TestQueryWithContext(t, ctx, e, h, tc.query, tc.want, nil, nil, nil)
		})
	}
}
