package localstate_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

func TestCheckpointHook_OpenCodeInstallInspectReinstallAndUninstall(t *testing.T) {
	home := t.TempDir()
	xdgConfig := filepath.Join(home, "custom-xdg")
	lookupEnv := lookupFromMap(map[string]string{
		"HOME":            home,
		"XDG_CONFIG_HOME": xdgConfig,
	})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
	binaryPath := filepath.Join(home, "bin", "orchestra")

	openCodeDir := filepath.Join(xdgConfig, "opencode")
	pluginsDir := filepath.Join(openCodeDir, "plugins")
	otherPluginPath := filepath.Join(pluginsDir, "user-custom-plugin.js")
	managedPluginPath := filepath.Join(pluginsDir, "orchestra-inbox-checkpoint.js")
	openCodeConfigPath := filepath.Join(openCodeDir, "opencode.json")

	require.NoError(t, os.MkdirAll(pluginsDir, 0o755))
	const otherPluginContent = "export default { id: \"user.custom\", setup() {} };\n"
	require.NoError(t, os.WriteFile(otherPluginPath, []byte(otherPluginContent), 0o600))

	versionProbe := func(target string, _ string) (string, error) {
		if target == localstate.HarnessTargetOpenCode {
			return "opencode v2.2.5", nil
		}
		return "", errors.New("unsupported")
	}

	// 1. Dry run creates nothing and reports would-configure.
	dryResults, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		DryRun:            true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     versionProbe,
	})
	require.NoError(t, err)
	require.Len(t, dryResults, 1)
	require.NotNil(t, dryResults[0].CheckpointHook)
	assert.True(t, dryResults[0].CheckpointHook.Supported)
	assert.Equal(t, "would-configure", dryResults[0].CheckpointHook.Action)
	assert.Equal(t, managedPluginPath, dryResults[0].CheckpointHook.ConfigPath)
	assert.Equal(t, "2.2.5", dryResults[0].CheckpointHook.ClientVersion)
	_, err = os.Stat(managedPluginPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	// 2. Real install writes the managed plugin and preserves other plugins.
	installed, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     versionProbe,
	})
	require.NoError(t, err)
	require.Len(t, installed, 1)
	require.NotNil(t, installed[0].CheckpointHook)
	assert.Equal(t, "configured", installed[0].CheckpointHook.Action)
	assert.True(t, installed[0].CheckpointHook.Configured)
	assert.Contains(t, installed[0].CheckpointHook.Notice, "Restart OpenCode")

	pluginBytes, err := os.ReadFile(managedPluginPath)
	require.NoError(t, err)
	assert.Contains(t, string(pluginBytes), "orchestra.inbox-checkpoint")
	assert.Contains(t, string(pluginBytes), "orchestra_inbox_checkpoint")
	assert.Contains(t, string(pluginBytes), `ctx.session.hook("context"`)
	assert.Contains(t, string(pluginBytes), `ctx.tool.hook("execute.after"`)
	assert.Contains(t, string(pluginBytes), "parentID")

	otherAfterInstall, err := os.ReadFile(otherPluginPath)
	require.NoError(t, err)
	assert.Equal(t, otherPluginContent, string(otherAfterInstall))

	// 3. Status reports configured.
	statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	var openCodeStatus *localstate.HarnessMCPStatus
	for index := range statuses {
		if statuses[index].Target == localstate.HarnessTargetOpenCode {
			openCodeStatus = &statuses[index]
			break
		}
	}
	require.NotNil(t, openCodeStatus)
	require.NotNil(t, openCodeStatus.CheckpointHook)
	assert.True(t, openCodeStatus.CheckpointHook.Supported)
	assert.True(t, openCodeStatus.CheckpointHook.Configured)
	assert.Equal(t, managedPluginPath, openCodeStatus.CheckpointHook.ConfigPath)

	// 4. Repeat install reports unchanged and does not rewrite.
	reinstalled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     versionProbe,
	})
	require.NoError(t, err)
	assert.Equal(t, "unchanged", reinstalled[0].CheckpointHook.Action)
	assert.Empty(t, reinstalled[0].CheckpointHook.Notice)

	// 5. Outdated managed plugin gets updated cleanly on reinstall.
	require.NoError(t, os.WriteFile(managedPluginPath, []byte("// Managed by Orchestra\nexport default { id: \"orchestra.inbox-checkpoint\" };\n"), 0o600))
	upgraded, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     versionProbe,
	})
	require.NoError(t, err)
	assert.Equal(t, "configured", upgraded[0].CheckpointHook.Action)

	// 6. Dry-run uninstall reports would-remove and keeps the file.
	dryRemoved, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		DryRun:            true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, dryRemoved, 1)
	assert.Equal(t, "would-remove", dryRemoved[0].CheckpointHook.Action)
	assert.True(t, dryRemoved[0].CheckpointHook.Configured)
	_, err = os.Stat(managedPluginPath)
	require.NoError(t, err)

	// 7. Real uninstall removes only the Orchestra plugin and preserves other plugins.
	removed, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, removed, 1)
	assert.Equal(t, "removed", removed[0].CheckpointHook.Action)
	assert.False(t, removed[0].CheckpointHook.Configured)
	_, err = os.Stat(managedPluginPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	otherAfterUninstall, err := os.ReadFile(otherPluginPath)
	require.NoError(t, err)
	assert.Equal(t, otherPluginContent, string(otherAfterUninstall))
	_, err = os.Stat(openCodeConfigPath)
	require.NoError(t, err)

	// 8. Repeat uninstall reports not-present.
	removedAgain, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	assert.Equal(t, "not-present", removedAgain[0].CheckpointHook.Action)
}

func TestCheckpointHook_OpenCodeVersionGating(t *testing.T) {
	testCases := []struct {
		name           string
		versionOutput  string
		versionErr     error
		expectedAction string
		expectedReason string
	}{
		{
			name:           "below minimum v2",
			versionOutput:  "opencode v2.2.4",
			expectedAction: "skipped",
			expectedReason: "below minimum version 2.2.5",
		},
		{
			name:           "legacy v1",
			versionOutput:  "opencode v1.4.3",
			expectedAction: "skipped",
			expectedReason: "below minimum version 2.2.5",
		},
		{
			name:           "exact minimum",
			versionOutput:  "opencode v2.2.5",
			expectedAction: "configured",
		},
		{
			name:           "newer version without v prefix",
			versionOutput:  "opencode 2.3.1",
			expectedAction: "configured",
		},
		{
			name:           "unparseable version",
			versionOutput:  "opencode dev",
			expectedAction: "skipped",
			expectedReason: "could not parse OpenCode version",
		},
		{
			name:           "missing binary",
			versionErr:     errors.New("executable file not found"),
			expectedAction: "skipped",
			expectedReason: "could not determine OpenCode version",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			home := t.TempDir()
			lookupEnv := lookupFromMap(map[string]string{"HOME": home})
			lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
			pluginPath := filepath.Join(home, ".config", "opencode", "plugins", "orchestra-inbox-checkpoint.js")

			results, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{"opencode"},
				BinaryPath:        filepath.Join(home, "bin", "orchestra"),
				CheckpointHook:    true,
				LookupEnvironment: lookupEnv,
				LookPath:          lookPathNone,
				ClientVersion: func(string, string) (string, error) {
					return testCase.versionOutput, testCase.versionErr
				},
			})
			require.NoError(t, err)
			require.Len(t, results, 1)
			assert.True(t, results[0].Configured, "MCP entry must still be installed even when plugin is skipped")
			require.NotNil(t, results[0].CheckpointHook)
			assert.Equal(t, testCase.expectedAction, results[0].CheckpointHook.Action)
			if testCase.expectedReason != "" {
				assert.Contains(t, results[0].CheckpointHook.Reason, testCase.expectedReason)
				_, statErr := os.Stat(pluginPath)
				require.ErrorIs(t, statErr, os.ErrNotExist)
			} else {
				_, statErr := os.Stat(pluginPath)
				require.NoError(t, statErr)
			}
		})
	}
}

func TestCheckpointHook_OpenCodeRefusesUnmanagedPluginFile(t *testing.T) {
	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }

	openCodeDir := filepath.Join(home, ".config", "opencode")
	pluginsDir := filepath.Join(openCodeDir, "plugins")
	require.NoError(t, os.MkdirAll(pluginsDir, 0o755))

	unmanagedPath := filepath.Join(pluginsDir, "orchestra-inbox-checkpoint.js")
	const userContent = "export default { id: \"my.handwritten.plugin\" };\n"
	require.NoError(t, os.WriteFile(unmanagedPath, []byte(userContent), 0o600))

	// Pre-install validation fails closed BEFORE writing opencode.json.
	_, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        filepath.Join(home, "bin", "orchestra"),
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     func(string, string) (string, error) { return "opencode v2.2.5", nil },
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not managed by Orchestra")
	_, configErr := os.Stat(filepath.Join(openCodeDir, "opencode.json"))
	require.ErrorIs(t, configErr, os.ErrNotExist, "opencode.json must not be written when plugin validation fails")

	// Status and uninstall also fail closed and leave the user file intact.
	_, err = localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not managed by Orchestra")

	_, err = localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not managed by Orchestra")

	preserved, err := os.ReadFile(unmanagedPath)
	require.NoError(t, err)
	assert.Equal(t, userContent, string(preserved))
}
