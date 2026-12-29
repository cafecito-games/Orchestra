package localstate_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

type statusLineFixture struct {
	home    string
	version string
}

func (fixture statusLineFixture) options(target string) localstate.MCPInstallOptions {
	return localstate.MCPInstallOptions{
		Targets:           []string{target},
		BinaryPath:        filepath.Join(fixture.home, "My Tools", "orchestra"),
		StatusLine:        true,
		LookupEnvironment: lookupFromMap(map[string]string{"HOME": fixture.home}),
		LookPath:          func(string) (string, error) { return "", errors.New("not found") },
		ClientVersion:     func(string, string) (string, error) { return fixture.version, nil },
	}
}

func (fixture statusLineFixture) install(t *testing.T, target string, dryRun bool) *localstate.StatusLineStatus {
	t.Helper()
	options := fixture.options(target)
	options.DryRun = dryRun
	results, err := localstate.InstallHarnessMCPConfigs(options)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.NotNil(t, results[0].StatusLine)
	return results[0].StatusLine
}

func (fixture statusLineFixture) uninstall(t *testing.T, target string) *localstate.StatusLineStatus {
	t.Helper()
	results, err := localstate.UninstallHarnessMCPConfigs(fixture.options(target))
	require.NoError(t, err)
	require.Len(t, results, 1)
	return results[0].StatusLine
}

func (fixture statusLineFixture) inspect(t *testing.T, target string) *localstate.StatusLineStatus {
	t.Helper()
	options := fixture.options(target)
	statuses, err := localstate.InspectHarnessMCPConfigs(options.LookupEnvironment, options.LookPath)
	require.NoError(t, err)
	for _, status := range statuses {
		if status.Target == target {
			return status.StatusLine
		}
	}
	require.Fail(t, "target not reported", target)
	return nil
}

func TestStatusLine_ClaudeLifecycle(t *testing.T) {
	fixture := statusLineFixture{home: t.TempDir(), version: "2.1.358 (Claude Code)"}
	directory := filepath.Join(fixture.home, ".claude", "skills", "orchestra-status")

	assert.Equal(t, "would-configure", fixture.install(t, "claude", true).Action)
	assert.NoDirExists(t, directory)

	assert.Equal(t, "configured", fixture.install(t, "claude", false).Action)
	var manifest struct {
		Name string `json:"name"`
	}
	rawManifest, err := os.ReadFile(filepath.Join(directory, ".claude-plugin", "plugin.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(rawManifest, &manifest))
	assert.Equal(t, "orchestra-status", manifest.Name)
	assert.FileExists(t, filepath.Join(directory, "hooks", "hooks.json"))
	modulePath := filepath.Join(directory, "hooks", "register.ts")
	module, err := os.ReadFile(modulePath)
	require.NoError(t, err)
	assert.Contains(t, string(module), "'mcp', 'statusline', 'claude'")
	command, err := os.ReadFile(filepath.Join(directory, "hooks", "command.ts"))
	require.NoError(t, err)
	assert.Contains(t, string(command), "My Tools/orchestra")

	assert.Equal(t, "unchanged", fixture.install(t, "claude", false).Action)
	require.NoError(t, os.WriteFile(modulePath, []byte("outdated"), 0o600))
	assert.Equal(t, "configured", fixture.install(t, "claude", false).Action)
	assert.True(t, fixture.inspect(t, "claude").Configured)

	assert.Equal(t, "removed", fixture.uninstall(t, "claude").Action)
	assert.NoDirExists(t, directory)
	assert.Equal(t, "not-present", fixture.uninstall(t, "claude").Action)
}

func TestStatusLine_ClaudePreservesForeignFiles(t *testing.T) {
	fixture := statusLineFixture{home: t.TempDir(), version: "2.1.358"}
	directory := filepath.Join(fixture.home, ".claude", "skills", "orchestra-status")
	require.NoError(t, os.MkdirAll(directory, 0o755))
	notesPath := filepath.Join(directory, "notes.md")
	require.NoError(t, os.WriteFile(notesPath, []byte("mine"), 0o600))

	installed := fixture.install(t, "claude", false)
	assert.Equal(t, "skipped", installed.Action)
	assert.Contains(t, installed.Reason, "not managed by Orchestra")
	assert.Equal(t, "skipped", fixture.uninstall(t, "claude").Action)
	assert.FileExists(t, notesPath)

	require.NoError(t, os.Remove(notesPath))
	require.NoError(t, os.Remove(directory))
	fixture.install(t, "claude", false)
	require.NoError(t, os.WriteFile(notesPath, []byte("mine"), 0o600))
	assert.Equal(t, "removed", fixture.uninstall(t, "claude").Action)
	assert.FileExists(t, notesPath)
	assert.NoDirExists(t, filepath.Join(directory, "hooks"))
}

func TestStatusLine_AntigravityLifecycleAndForeignSettings(t *testing.T) {
	testCases := []struct {
		name            string
		settings        string
		expectedInstall string
		expectedRemove  string
	}{
		{name: "no file", expectedInstall: "configured", expectedRemove: "removed"},
		{name: "unrelated settings", settings: `{"largeId":9007199254740993}`, expectedInstall: "configured", expectedRemove: "removed"},
		{name: "custom command", settings: `{"statusLine":{"command":"~/mine.sh"}}`, expectedInstall: "skipped", expectedRemove: "skipped"},
		{name: "command composed around Orchestra", settings: `{"statusLine":{"command":"~/mine.sh && /usr/local/bin/orchestra mcp statusline antigravity"}}`, expectedInstall: "skipped", expectedRemove: "skipped"},
		{name: "quoted parts around Orchestra", settings: `{"statusLine":{"command":"'/bin/echo' hi; '/usr/local/bin/orchestra' mcp statusline antigravity"}}`, expectedInstall: "skipped", expectedRemove: "skipped"},
		{name: "earlier Orchestra binary", settings: `{"statusLine":{"command":"/old/orchestra mcp statusline antigravity","stack_with_default":true}}`, expectedInstall: "configured", expectedRemove: "removed"},
		{name: "options without a command", settings: `{"statusLine":{"enabled":false}}`, expectedInstall: "skipped", expectedRemove: "skipped"},
		{name: "malformed", settings: `{"statusLine":`, expectedInstall: "skipped", expectedRemove: "skipped"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := statusLineFixture{home: t.TempDir(), version: "1.6.4"}
			settingsPath := filepath.Join(fixture.home, ".gemini", "antigravity-cli", "settings.json")
			if testCase.settings != "" {
				require.NoError(t, os.MkdirAll(filepath.Dir(settingsPath), 0o755))
				require.NoError(t, os.WriteFile(settingsPath, []byte(testCase.settings), 0o600))
			}
			assert.Equal(t, testCase.expectedInstall, fixture.install(t, "antigravity", false).Action)
			if testCase.expectedInstall == "configured" {
				content, err := os.ReadFile(settingsPath)
				require.NoError(t, err)
				assert.Contains(t, string(content), "My Tools/orchestra' mcp statusline antigravity")
				assert.Contains(t, string(content), `"stack_with_default": true`)
				assert.Equal(t, "unchanged", fixture.install(t, "antigravity", false).Action)
				assert.True(t, fixture.inspect(t, "antigravity").Configured)
			}
			assert.Equal(t, testCase.expectedRemove, fixture.uninstall(t, "antigravity").Action)
			content, err := os.ReadFile(settingsPath)
			require.NoError(t, err)
			if testCase.expectedRemove == "skipped" {
				assert.Equal(t, testCase.settings, string(content))
				return
			}
			assert.NotContains(t, string(content), "statusLine")
			if strings.Contains(testCase.settings, "largeId") {
				assert.Contains(t, string(content), "9007199254740993")
			}
		})
	}
}

func TestStatusLine_CodexOpenCodeAndOldClients(t *testing.T) {
	fixture := statusLineFixture{home: t.TempDir(), version: "0.180.0"}
	codex := fixture.install(t, "codex", false)
	assert.Equal(t, "available", codex.Action)
	assert.Contains(t, codex.Notice, "/statusline")
	if runtime.GOOS != "windows" {
		for _, testCase := range []struct {
			version   string
			available bool
		}{{version: "0.179.0"}, {version: "0.180.0", available: true}} {
			binaryPath := filepath.Join(t.TempDir(), "codex")
			require.NoError(t, os.WriteFile(binaryPath, []byte("#!/bin/sh\necho codex-cli "+testCase.version+"\n"), 0o700))
			statuses, err := localstate.InspectHarnessMCPConfigs(fixture.options("codex").LookupEnvironment, func(name string) (string, error) {
				if name == "codex" {
					return binaryPath, nil
				}
				return "", errors.New("not found")
			})
			require.NoError(t, err)
			for _, status := range statuses {
				if status.Target == localstate.HarnessTargetCodex {
					assert.Equal(t, testCase.available, status.StatusLine.Configured, testCase.version)
					assert.Equal(t, testCase.available, status.StatusLine.Notice != "", testCase.version)
				}
			}
		}
	}
	assert.Contains(t, fixture.uninstall(t, "codex").Notice, "Default status line")

	openCode := fixture.install(t, "opencode", false)
	assert.False(t, openCode.Supported)
	assert.Equal(t, "unavailable", openCode.Action)

	fixture.version = "0.0.1"
	for _, target := range []string{"antigravity", "claude", "codex"} {
		outdated := fixture.install(t, target, false)
		assert.Equal(t, "skipped", outdated.Action, target)
		assert.Contains(t, outdated.Reason, "below minimum version", target)
		assert.False(t, outdated.Configured, target)
	}
}
