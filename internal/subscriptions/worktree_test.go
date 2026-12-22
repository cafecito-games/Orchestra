package subscriptions

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func TestLoadLinkedWorktree(t *testing.T) {
	home, main := t.TempDir(), checkout(t)
	linked := filepath.Join(t.TempDir(), "linked checkout")
	git, err := workspace.FindGit()
	require.NoError(t, err)
	_, err = git.Run(t.Context(), main, "-c", "user.name=Orchestra", "-c", "user.email=test@example.com", "commit", "--no-gpg-sign", "--allow-empty", "-m", "Initial")
	require.NoError(t, err)
	_, err = git.Run(t.Context(), main, "worktree", "add", "-b", "feature", linked)
	require.NoError(t, err)
	nested := filepath.Join(linked, "src", "api")
	require.NoError(t, os.MkdirAll(nested, 0o700))
	writeConfig(t, home, sharedFile, "subscriptions: {engine: {repository: org/engine, events: [merged]}}")
	writeConfig(t, main, sharedFile, "subscriptions: {engine: {enabled: false}}")
	writeConfig(t, linked, sharedFile, "subscriptions: {engine: {events: [contract_changed]}}")
	writeConfig(t, linked, localFile, "subscriptions: {engine: {paths: [api/**]}}")

	entries, err := Load(t.Context(), home, nested)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "org/engine", entries[0].Repository)
	assert.Equal(t, []string{"contract_changed"}, entries[0].Events)
	assert.Equal(t, []string{"api/**"}, entries[0].Paths)
}

func TestLoadDoesNotReactivateGlobalOnGitFailure(t *testing.T) {
	home, repo := t.TempDir(), checkout(t)
	writeConfig(t, home, sharedFile, "subscriptions: {engine: {repository: org/engine, events: [merged]}}")
	writeConfig(t, repo, localFile, "subscriptions: {engine: {enabled: false}}")
	entries, err := Load(t.Context(), home, repo)
	require.NoError(t, err)
	require.Empty(t, entries)

	writeConfig(t, repo, ".git/config", "[incomplete section\n")
	entries, err = Load(t.Context(), home, repo)
	require.Error(t, err)
	assert.Empty(t, entries)
}

func TestLoadMissingGit(t *testing.T) {
	home, repo := t.TempDir(), checkout(t)
	writeConfig(t, home, sharedFile, "subscriptions: {engine: {repository: org/engine, events: [merged]}}")
	writeConfig(t, repo, localFile, "subscriptions: {engine: {enabled: false}}")
	t.Setenv("PATH", t.TempDir())
	entries, err := Load(t.Context(), home, repo)
	require.ErrorContains(t, err, "without Git on PATH")
	assert.Empty(t, entries)
}
