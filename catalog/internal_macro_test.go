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
}
