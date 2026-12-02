package pgserver

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/apecloud/myduckserver/testutil"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestPostgresCommentOnlyQuery(t *testing.T) {
	env := testutil.NewTestEnv()
	require.NoError(t, testutil.StartDuckSqlServer(t, testutil.CreateTestDir(t), nil, env))
	defer testutil.StopDuckSqlServer(t, env.DuckProcess)
	defer env.MyDuckServer.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, "postgresql://postgres@127.0.0.1:"+strconv.Itoa(env.DuckPgPort)+"/postgres")
	require.NoError(t, err)
	defer conn.Close(ctx)

	requireEmptyQuery := func(query string, txStatus byte) {
		t.Helper()
		frontend := conn.Frontend()
		frontend.SendQuery(&pgproto3.Query{String: query})
		require.NoError(t, frontend.Flush())
		msg, err := conn.ReceiveMessage(ctx)
		require.NoError(t, err)
		require.IsType(t, &pgproto3.EmptyQueryResponse{}, msg, "query %q", query)
		msg, err = conn.ReceiveMessage(ctx)
		require.NoError(t, err)
		require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: txStatus}, msg)
	}

	for _, query := range []string{"-- ping", "/* x */", "; /* a */; -- b\n ;"} {
		requireEmptyQuery(query, 'I')
	}
	_, err = conn.Exec(ctx, "BEGIN").ReadAll()
	require.NoError(t, err)
	requireEmptyQuery("-- ping", 'T')
	_, err = conn.Exec(ctx, "ROLLBACK").ReadAll()
	require.NoError(t, err)

	result := conn.ExecParams(ctx, "/* x */", nil, nil, nil, nil).Read()
	require.NoError(t, result.Err)
	rows, err := conn.Exec(ctx, "-- ping\nSELECT 1 /* x */").ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, [][][]byte{{[]byte("1")}}, rows[0].Rows)
}
