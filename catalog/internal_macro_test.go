package catalog

import (
	"testing"

	"github.com/apecloud/myduckserver/transpiler"
	"github.com/stretchr/testify/require"
)

func TestMySQLFieldCoercions(t *testing.T) {
	provider, err := NewDBProvider("", t.TempDir(), "memory")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, provider.Close()) })

	cases := []struct {
		query string
		want  int
	}{
		{"SELECT FIELD('a', NULL, 'b', 'A')", 3},
		{"SELECT FIELD(1, '001', 2)", 1},
		{"SELECT FIELD(0, 'junk', NULL)", 1},
		{"SELECT FIELD(9007199254740993, 9007199254740992, 9007199254740993)", 2},
		{"SELECT FIELD(NULL, NULL, 1)", 0},
		{"SELECT FIELD(1, UNHEX('0B31'))", 1},
		{"SELECT FIELD(0, UNHEX('0B31'))", 0},
		{"SELECT FIELD(COUNT(*), (SELECT 0)) FROM range(0)", 1},
		{"SELECT FIELD(2, (SELECT 8), COUNT(*)) FROM range(2)", 2},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			query, err := transpiler.TranslateWithSQLGlot(tc.query)
			require.NoError(t, err)
			var got int
			require.NoError(t, provider.Storage().QueryRow(query).Scan(&got))
			require.Equal(t, tc.want, got)
		})
	}
	t.Run("nullable volatile lookup with a candidate subquery", func(t *testing.T) {
		_, err := provider.Storage().Exec("CREATE SEQUENCE field_lookups")
		require.NoError(t, err)
		_, err = provider.Storage().Exec("CREATE SEQUENCE field_candidates")
		require.NoError(t, err)
		_, err = provider.Storage().Exec("CREATE SEQUENCE field_subqueries")
		require.NoError(t, err)
		query, err := transpiler.TranslateWithSQLGlot(
			"SELECT FIELD(IF(NEXTVAL('field_lookups') % 2 = 0, 7, NULL), " +
				"NEXTVAL('field_candidates') * 0 + 9, " +
				"(SELECT NEXTVAL('field_subqueries') * 0 + r * 0 + 7 FROM range(1))) FROM range(10) t(r)")
		require.NoError(t, err)
		var misses, matches, lookups, candidates, subqueries int
		err = provider.Storage().QueryRow("SELECT countif(pos = 0), countif(pos = 2) FROM ("+query+") AS results(pos)").Scan(&misses, &matches)
		require.NoError(t, err)
		require.Equal(t, 5, misses)
		require.Equal(t, 5, matches)
		err = provider.Storage().QueryRow("SELECT currval('field_lookups'), currval('field_candidates'), currval('field_subqueries')").Scan(&lookups, &candidates, &subqueries)
		require.NoError(t, err)
		require.Equal(t, 10, lookups)
		require.Equal(t, 5, candidates)
		require.Equal(t, 5, subqueries)
	})

	t.Run("volatile lookup value", func(t *testing.T) {
		query, err := transpiler.TranslateWithSQLGlot("SELECT FIELD(IF(RAND() < 0.5, 1, 2), 1, 2) FROM range(10000)")
		require.NoError(t, err)
		rows, err := provider.Storage().Query(query)
		require.NoError(t, err)
		defer rows.Close()
		counts := make(map[int]int)
		for rows.Next() {
			var pos int
			require.NoError(t, rows.Scan(&pos))
			counts[pos]++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 10000, counts[1]+counts[2], "FIELD positions: %v", counts)
	})
}

func TestMySQLByteFunctionInputs(t *testing.T) {
	provider, err := NewDBProvider("", t.TempDir(), "memory")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, provider.Close()) })

	cases := []struct{ query, want string }{
		{"SELECT CHAR(i, 66 USING utf8mb4) FROM (SELECT 65 AS i) t", "AB"},
		{"SELECT CHAR(195, 169 USING utf8mb4)", "é"},
		{"SELECT CHAR(255 USING utf8mb4) IS NULL", "true"},
		{"SELECT CHAR(65, 66 USING latin1)", "AB"},
		{"SELECT HEX(TRIM(CHAR(0) FROM CHAR(0, 255, 0)))", "FF"},
		{"SELECT HEX(TRIM(CHAR(255) FROM CHAR(255, 65, 255)))", "41"},
		{"SELECT TRIM(TRAILING 'é.' FROM 'é.xé.é.')", "é.x"},
		{"SELECT UNHEX((SELECT '61'))", "a"},
		{"SELECT HEX(UNHEX(IF(RAND() > 0.5, '41', '42'))) REGEXP '^4[12]$'", "true"},
		{"SELECT HEX(UNHEX(MAX(i))) FROM (SELECT 'f' AS i) t", "0F"},
		{"SELECT UNHEX('')", ""},
		{"SELECT UNHEX('ab ') IS NULL", "true"},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			query, err := transpiler.TranslateWithSQLGlot(tc.query)
			require.NoError(t, err)
			var got string
			require.NoError(t, provider.Storage().QueryRow(query).Scan(&got))
			require.Equal(t, tc.want, got)
		})
	}
	t.Run("text TRIM validates the binary removal string", func(t *testing.T) {
		query, err := transpiler.TranslateWithSQLGlot("SELECT HEX(TRIM(CHAR(169) FROM 'abc'))")
		require.NoError(t, err)
		var got string
		err = provider.Storage().QueryRow(query).Scan(&got)
		require.ErrorContains(t, err, "decode")
	})
}
