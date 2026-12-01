package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apecloud/myduckserver/configuration"
	"github.com/stretchr/testify/require"
)

func TestDuckLakeReplicaConflictPreservesRestoreTarget(t *testing.T) {
	const childDir = "MYDUCK_TEST_RESTORE_TARGET_DIR"
	if dir := os.Getenv(childDir); dir != "" {
		dataDirectory, defaultDb = dir, "fixture"
		restoreFile = "s3c://fixture-bucket/fixture.db"
		restoreEndpoint = os.Getenv("MYDUCK_TEST_RESTORE_ENDPOINT")
		restoreAccessKeyId, restoreSecretAccessKey = "fixture-id", "fixture-value"
		main()
		return
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "fixture.db")
	original := []byte("existing database fixture")
	require.NoError(t, os.WriteFile(path, original, 0600))
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDuckLakeReplicaConflictPreservesRestoreTarget$")
	cmd.Env = append(os.Environ(), childDir+"="+dir, "SETUP_MODE=REPLICA",
		configuration.DuckLakeEnabledEnv+"=true", "MYDUCK_TEST_RESTORE_ENDPOINT="+strings.TrimPrefix(server.URL, "http://"))
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 1, exit.ExitCode())
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, got)
	require.Contains(t, string(output), configuration.ErrDuckLakeReplication.Error())
}
