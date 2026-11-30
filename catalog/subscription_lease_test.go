package catalog_test

import (
	"context"
	stdsql "database/sql"
	"testing"

	"github.com/apecloud/myduckserver/adapter"
	"github.com/apecloud/myduckserver/backend"
	"github.com/apecloud/myduckserver/catalog"
	"github.com/apecloud/myduckserver/configuration"
	"github.com/apecloud/myduckserver/pgserver/logrepl"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

type subscriptionLeaseSession struct {
	*backend.Session
	acquired, released int
}

func (s *subscriptionLeaseSession) GetExecutionSnapshotLease(ctx context.Context, catalogOnly bool) (*stdsql.Conn, *stdsql.Tx, func(), error) {
	conn, tx, release, err := s.Session.GetExecutionSnapshotLease(ctx, catalogOnly)
	if catalogOnly {
		s.acquired++
	}
	return conn, tx, func() {
		release()
		s.released++
	}, err
}

func TestDuckLakeSubscriptionCheckUsesSessionLease(t *testing.T) {
	provider := catalog.NewDuckLakeTestProvider(t)
	session := &subscriptionLeaseSession{Session: backend.NewSession(memory.NewSession(sql.NewBaseSession(), provider), provider)}
	ctx := sql.NewContext(t.Context(), sql.WithSession(session))
	sub := catalog.InternalTables.PgSubscription
	_, err := provider.Storage().Exec("CREATE SCHEMA " + sub.Schema + "; CREATE TABLE " + sub.QualifiedName() + " (" + sub.DDL + ")")
	require.NoError(t, err)

	// Only the session's pinned transaction can see the enabled row.
	tx, err := adapter.GetCatalogTxn(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _, err := adapter.FinalizeRollback(ctx, tx)
		require.NoError(t, err)
	})
	_, err = tx.ExecContext(ctx, sub.UpsertStmt(), "fixture", "", "", "", true)
	require.NoError(t, err)
	err = logrepl.UpdateSubscriptions(ctx)
	require.ErrorIs(t, err, configuration.ErrDuckLakeReplication)
	require.Equal(t, 1, session.acquired)
	require.Equal(t, 1, session.released)
}
