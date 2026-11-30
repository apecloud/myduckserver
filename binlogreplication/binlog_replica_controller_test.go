package binlogreplication

import (
	"testing"

	"github.com/apecloud/myduckserver/configuration"
	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"
)

type duckLakeReplicaTestProvider struct {
	*memory.DbProvider
	dir string
}

func (p duckLakeReplicaTestProvider) DataDir() string       { return p.dir }
func (p duckLakeReplicaTestProvider) DuckLakeEnabled() bool { return true }

func TestDuckLakeBlocksReplicaStartAndAutoStart(t *testing.T) {
	engine := sqle.NewDefault(duckLakeReplicaTestProvider{memory.NewDBProvider(), t.TempDir()})
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	ctx := sql.NewEmptyContext()
	controller := newMyBinlogReplicaController()
	controller.SetEngine(engine)
	controller.SetExecutionContext(ctx)

	require.NoError(t, controller.AutoStart(ctx))
	require.ErrorIs(t, controller.StartReplica(ctx), configuration.ErrDuckLakeReplication)
	require.NoError(t, persistReplicaRunningState(ctx, engine, running))
	require.ErrorIs(t, controller.AutoStart(ctx), configuration.ErrDuckLakeReplication)
	require.False(t, controller.applier.IsRunning())
}
