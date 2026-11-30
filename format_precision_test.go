package main

import (
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/enginetest/scriptgen/setup"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

func TestFormatPreservesNumericPrecision(t *testing.T) {
	h := NewDefaultDuckHarness()
	h.Setup(setup.MydbData, setup.MytableData)
	e, err := h.NewEngine(t)
	require.NoError(t, err)
	defer e.Close()

	for _, test := range []queries.QueryTest{
		{
			Query:    "SELECT FORMAT(9007199254740993, 0) FROM mytable LIMIT 1",
			Expected: []sql.Row{{"9,007,199,254,740,993"}},
		},
		{
			Query:    "SELECT FORMAT(CAST('1234567890123456789012345678.12' AS DECIMAL(30, 2)), 2) FROM mytable LIMIT 1",
			Expected: []sql.Row{{"1,234,567,890,123,456,789,012,345,678.12"}},
		},
	} {
		enginetest.TestQueryWithEngine(t, h, e, test)
	}
}

func TestFormatPrecisionWithTableInputs(t *testing.T) {
	h := NewDefaultDuckHarness()
	h.Setup(setup.MydbData)
	e, err := h.NewEngine(t)
	require.NoError(t, err)
	defer e.Close()

	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE format_inputs (x DECIMAL(12,4), places INT, i INT)")
	enginetest.RunQueryWithContext(t, e, h, nil, "INSERT INTO format_inputs VALUES (1234.5678, 4, NULL), (1234.5678, 2, 1234)")

	for _, test := range []queries.QueryTest{
		{
			Query:    "SELECT FORMAT(x, 4) FROM format_inputs LIMIT 1",
			Expected: []sql.Row{{"1,234.5678"}},
		},
		{
			Query:    "SELECT FORMAT(x, places) FROM format_inputs ORDER BY places DESC",
			Expected: []sql.Row{{"1,234.5678"}, {"1,234.57"}},
		},
		{
			Query:    "SELECT FORMAT(x, 1+1) FROM format_inputs LIMIT 1",
			Expected: []sql.Row{{"1,234.57"}},
		},
		{
			Query:    "SELECT FORMAT(i, 2) FROM format_inputs WHERE i IS NULL",
			Expected: []sql.Row{{nil}},
		},
	} {
		enginetest.TestQueryWithEngine(t, h, e, test)
	}
}

func TestFormatPrecisionWithStringsAndRand(t *testing.T) {
	h := NewDefaultDuckHarness()
	h.Setup(setup.MydbData)
	e, err := h.NewEngine(t)
	require.NoError(t, err)
	defer e.Close()

	const samples = 128
	enginetest.RunQueryWithContext(t, e, h, nil, "CREATE TABLE format_samples (s VARCHAR(32))")
	enginetest.RunQueryWithContext(t, e, h, nil,
		"INSERT INTO format_samples VALUES ('1234.5678')"+strings.Repeat(", (NULL)", samples-1))
	enginetest.TestQueryWithEngine(t, h, e, queries.QueryTest{
		Query:    "SELECT FORMAT(s, 2) FROM format_samples WHERE s IS NULL LIMIT 1",
		Expected: []sql.Row{{nil}},
	})
	// main's numeric format string rejects a non-NULL VARCHAR at execution.
	enginetest.TestQueryWithEngine(t, h, e, queries.QueryTest{
		Query:          "SELECT FORMAT(s, 2) FROM format_samples WHERE s IS NOT NULL",
		ExpectedErrStr: `Invalid Input Error: Invalid type specifier "f" for formatting a value of type string`,
	})
	t.Run("volatile decimal", func(t *testing.T) {
		const query = "SELECT FORMAT(IF(RAND() < 0.5, 1.11, 2.22), 2) FROM format_samples"
		ctx := enginetest.NewContext(h).WithQuery(query)
		_, iter, _, err := e.Query(ctx, query)
		require.NoError(t, err)
		rows, err := sql.RowIterToRows(ctx, iter)
		require.NoError(t, err)
		require.Len(t, rows, samples)
		for _, row := range rows {
			require.Contains(t, []string{"1.11", "2.22"}, row[0])
		}
	})
}
