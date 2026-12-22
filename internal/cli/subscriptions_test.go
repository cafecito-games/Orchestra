package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/subscriptions"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func TestSubscriptionsCLI(t *testing.T) {
	home, repo := t.TempDir(), t.TempDir()
	git, err := workspace.FindGit()
	require.NoError(t, err)
	_, err = git.Run(t.Context(), repo, "init", "-b", "main")
	require.NoError(t, err)
	t.Chdir(repo)
	run := func(want int, args ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		code := Run(t.Context(), append([]string{"subscriptions"}, args...), nil, &out, &stderr, func(key string) (string, bool) { return home, key == "HOME" })
		require.Equal(t, want, code, stderr.String())
		if want != 0 {
			assert.Empty(t, out.String())
			return stderr.String()
		}
		assert.Empty(t, stderr.String())
		return out.String()
	}
	assert.JSONEq(t, "[]", run(0, "list", "--json"))
	assert.Contains(t, run(0, "--help"), "validate")
	assert.Contains(t, run(2, "unknown"), "Usage")
	assert.Contains(t, run(2, "validate", "--json"), "Usage")
	for _, dir := range []string{repo, home} {
		require.NoError(t, os.Mkdir(filepath.Join(dir, ".orchestra"), 0o700))
	}
	require.NoError(t, os.WriteFile(filepath.Join(home, ".orchestra", "subscriptions.yaml"), []byte("subscriptions: {engine: {repository: team/engine, events: [merged]}}"), 0o600))
	file := filepath.Join(repo, ".orchestra", "subscriptions.yaml")
	require.NoError(t, os.WriteFile(file, []byte("subscriptions: {engine: {issue: 7576, paths: [api/**]}}"), 0o600))
	assert.Contains(t, run(0, "validate"), "1 active")
	text := run(0, "list")
	assert.Contains(t, text, "team/engine#7576")
	assert.Contains(t, text, "api/**")
	assert.Contains(t, text, "~/.orchestra/subscriptions.yaml -> .orchestra/subscriptions.yaml")
	var entries []subscriptions.Entry
	require.NoError(t, json.Unmarshal([]byte(run(0, "list", "--json")), &entries))
	require.Len(t, entries, 1)
	assert.Equal(t, "engine", entries[0].Name)
	assert.Equal(t, []string{"merged"}, entries[0].Events)
	assert.Equal(t, 7576, entries[0].Issue)
	require.NoError(t, os.WriteFile(file, []byte("subscriptions: {engine: {endpoint: private-value}}"), 0o600))
	for _, command := range []string{"validate", "list"} {
		detail := run(1, command)
		assert.Contains(t, detail, ".orchestra/subscriptions.yaml")
		assert.Contains(t, detail, "unknown field")
		assert.NotContains(t, detail, "private-value")
	}
}
