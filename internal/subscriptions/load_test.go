package subscriptions

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func checkout(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	git, err := workspace.FindGit()
	require.NoError(t, err)
	_, err = git.Run(t.Context(), dir, "init", "-b", "main")
	require.NoError(t, err)
	return dir
}

func writeConfig(t *testing.T, dir, file, data string) {
	t.Helper()
	path := filepath.Join(dir, file)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
}

func TestLoadLayers(t *testing.T) {
	home, repo := t.TempDir(), checkout(t)
	nested := filepath.Join(repo, "src")
	require.NoError(t, os.Mkdir(nested, 0o700))
	writeConfig(t, home, sharedFile, `subscriptions:
  release: {repository: team/engine, events: [merged], paths: [v1/**], issue: 42}
  skip: {repository: team/other, events: [merged]}
  paused: {repository: team/paused, events: [merged]}
  unchanged: {repository: team/extra, events: [integration_ready]}
`)
	writeConfig(t, repo, sharedFile, `subscriptions:
  release: {events: [ci_failing, contract_changed], paths: [v2/**]}
  skip: {enabled: false}
  paused: {enabled: false}
  api: {repository: team/api, events: [contract_changed]}
`)
	writeConfig(t, repo, localFile, `subscriptions:
  release: {paths: [], issue: 0}
  paused: {enabled: true}
  api: {paths: [protocol/**]}
`)
	entries, err := Load(t.Context(), home, nested)
	require.NoError(t, err)
	require.Len(t, entries, 4)
	assert.Equal(t, "api", entries[0].Name)
	assert.Equal(t, []string{sharedFile, localFile}, entries[0].Sources)
	assert.Equal(t, []string{"protocol/**"}, entries[0].Paths)
	assert.Equal(t, "paused", entries[1].Name)
	assert.Equal(t, "team/paused", entries[1].Repository)
	assert.Equal(t, Entry{Name: "release", Sources: []string{"~/" + sharedFile, sharedFile, localFile},
		ContractWatch: protocol.ContractWatch{Repository: "team/engine", Events: []string{"ci_failing", "contract_changed"}, Paths: []string{}}}, entries[2])
	assert.Equal(t, "unchanged", entries[3].Name)
	assert.Equal(t, []string{"~/" + sharedFile}, entries[3].Sources)
	global, err := Load(t.Context(), home, t.TempDir())
	require.NoError(t, err)
	require.Len(t, global, 4)
	assert.Equal(t, 42, global[1].Issue)
	assert.Equal(t, []string{"v1/**"}, global[1].Paths)
}

func TestLegacyFallback(t *testing.T) {
	repo := checkout(t)
	writeConfig(t, repo, LegacyFile, `{"subscriptions":[{"repository":"org/old","events":["merged"]}]}`)
	writeConfig(t, repo, localFile, "subscriptions:\n  legacy-1: {issue: 7}")
	entries, err := Load(t.Context(), "", repo)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "org/old", entries[0].Repository)
	assert.Equal(t, 7, entries[0].Issue)
	assert.Equal(t, []string{LegacyFile, localFile}, entries[0].Sources)
	require.NoError(t, os.Remove(filepath.Join(repo, localFile)))
	writeConfig(t, repo, sharedFile, "subscriptions: {}")
	entries, err = Load(t.Context(), "", repo)
	require.NoError(t, err)
	assert.Empty(t, entries)
	writeConfig(t, repo, sharedFile, "subscriptions: [")
	entries, err = Load(t.Context(), "", repo)
	require.ErrorContains(t, err, sharedFile)
	assert.Empty(t, entries)
}

func TestInvalidOverrides(t *testing.T) {
	home, repo := t.TempDir(), checkout(t)
	writeConfig(t, home, sharedFile, "subscriptions:\n  api: {repository: team/api, events: [merged]}")
	for name, data := range map[string]string{
		"empty":              "",
		"root key":           "endpoint: https://example.org",
		"unknown field":      "subscriptions: {api: {token: private-value}}",
		"duplicate name":     "subscriptions: {api: {issue: 1}, api: {issue: 2}}",
		"duplicate field":    "subscriptions: {api: {issue: 1, issue: 2}}",
		"temporary":          "subscriptions: {api: {id: private-value}}",
		"invalid event":      "subscriptions: {api: {events: [invalid]}}",
		"empty events":       "subscriptions: {api: {events: []}}",
		"empty rule":         "subscriptions: {api: {}}",
		"invalid paths":      "subscriptions: {api: {paths: [../private-value]}}",
		"null paths":         "subscriptions: {api: {paths: null}}",
		"no repository":      "subscriptions: {other: {events: [merged]}}",
		"bad issue":          "subscriptions: {api: {issue: -1}}",
		"bad bool":           "subscriptions: {api: {enabled: 'false'}}",
		"alias":              "subscriptions: {api: {events: [&x merged, *x]}}",
		"multiple documents": "subscriptions: {}\n---\nsubscriptions: {}",
		"oversize":           strings.Repeat(" ", MaxBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			writeConfig(t, repo, localFile, data)
			entries, err := Load(t.Context(), home, repo)
			require.ErrorContains(t, err, localFile)
			assert.NotContains(t, err.Error(), "private-value")
			assert.Empty(t, entries)
		})
	}
}

func TestSubscriptionSymlinks(t *testing.T) {
	repo, outside := checkout(t), t.TempDir()
	writeConfig(t, outside, sharedFile, "subscriptions: {}")
	dir := filepath.Join(repo, ".orchestra")
	require.NoError(t, os.Symlink(filepath.Join(outside, ".orchestra"), dir))
	_, err := Load(t.Context(), "", repo)
	require.ErrorContains(t, err, sharedFile)
	require.NoError(t, os.Remove(dir))
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, os.Symlink(filepath.Join(outside, sharedFile), filepath.Join(repo, localFile)))
	_, err = Load(t.Context(), "", repo)
	require.ErrorContains(t, err, localFile)
}

func TestCombinedLimitAfterDisabling(t *testing.T) {
	home, repo := t.TempDir(), checkout(t)
	var global strings.Builder
	global.WriteString("subscriptions:\n")
	for i := range protocol.MaxContractWatches {
		fmt.Fprintf(&global, "  watch-%d: {repository: team/api, events: [merged]}\n", i)
	}
	writeConfig(t, home, sharedFile, global.String())
	writeConfig(t, repo, sharedFile, "subscriptions: {extra: {repository: api, events: [merged]}}")
	_, err := Load(t.Context(), home, repo)
	require.ErrorContains(t, err, "limit")
	writeConfig(t, repo, localFile, "subscriptions: {watch-1: {enabled: false}}")
	entries, err := Load(t.Context(), home, repo)
	require.NoError(t, err)
	assert.Len(t, entries, protocol.MaxContractWatches)
}
