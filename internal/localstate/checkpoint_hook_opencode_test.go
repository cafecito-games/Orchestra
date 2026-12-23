package localstate_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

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

func TestCheckpointHook_OpenCodeRefusesSymlinkPluginPath(t *testing.T) {
	testCases := []struct {
		name         string
		createTarget bool
	}{
		{name: "live symlink", createTarget: true},
		{name: "dangling symlink", createTarget: false},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			home := t.TempDir()
			lookupEnv := lookupFromMap(map[string]string{"HOME": home})
			lookPathNone := func(string) (string, error) { return "", errors.New("not found") }

			openCodeDir := filepath.Join(home, ".config", "opencode")
			pluginsDir := filepath.Join(openCodeDir, "plugins")
			require.NoError(t, os.MkdirAll(pluginsDir, 0o755))

			targetPath := filepath.Join(home, "target-plugin.js")
			if testCase.createTarget {
				require.NoError(t, os.WriteFile(targetPath, []byte("// Managed by Orchestra\norchestra.inbox-checkpoint\n"), 0o600))
			}
			symlinkPath := filepath.Join(pluginsDir, "orchestra-inbox-checkpoint.js")
			require.NoError(t, os.Symlink(targetPath, symlinkPath))

			_, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{"opencode"},
				BinaryPath:        filepath.Join(home, "bin", "orchestra"),
				CheckpointHook:    true,
				LookupEnvironment: lookupEnv,
				LookPath:          lookPathNone,
				ClientVersion:     func(string, string) (string, error) { return "opencode v2.2.5", nil },
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "symlink")
			_, configErr := os.Stat(filepath.Join(openCodeDir, "opencode.json"))
			require.ErrorIs(t, configErr, os.ErrNotExist)

			_, err = localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "symlink")

			_, err = localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{"opencode"},
				LookupEnvironment: lookupEnv,
				LookPath:          lookPathNone,
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "symlink")
		})
	}
}

func TestCheckpointHook_OpenCodePluginRuntimeWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node binary not available on PATH")
	}

	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }

	results, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"opencode"},
		BinaryPath:        filepath.Join(home, "bin", "orchestra"),
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     func(string, string) (string, error) { return "opencode v2.2.5", nil },
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	pluginPath := results[0].CheckpointHook.ConfigPath

	harnessScript := filepath.Join(t.TempDir(), "verify_plugin.mjs")
	const scriptBody = `
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const pluginPath = process.argv[2];
const mod = await import(pathToFileURL(pluginPath).href);
const plugin = mod.default;
assert.equal(plugin.id, "orchestra.inbox-checkpoint");
assert.equal(typeof plugin.setup, "function");

// 1. Unsupported/minimal ctx fails closed cleanly.
assert.equal(await plugin.setup({}), undefined);

// 2. Full mock OpenCode v2 ctx exercising all hooks and fail-closed paths.
const hooks = { before: null, after: null, context: null, permission: null };
let disposed = 0;
let sessions = {
  ses_main: { id: "ses_main" },
  ses_sub: { id: "ses_sub", parentID: "ses_main" },
  ses_err: "THROW",
  ses_hang: "HANG",
};
let toolMode = "hint";
const executedCalls = [];
let lastAbortSignal = null;

const mockTool = {
  id: "orchestra_inbox_checkpoint",
  async execute(input, execCtx) {
    executedCalls.push({ input, execCtx });
    lastAbortSignal = execCtx.signal;
    if (toolMode === "hint") {
      return {
        content: [{
          type: "text",
          text: JSON.stringify({
            hookSpecificOutput: {
              hookEventName: "session.context",
              additionalContext: "[Orchestra] Unread mail: 1. Use read_mail({\"unreadOnly\":true}).",
            },
          }),
        }],
      };
    }
    if (toolMode === "empty") return { content: [{ type: "text", text: "" }] };
    if (toolMode === "malformed") return { content: [{ type: "text", text: "{not-json" }] };
    if (toolMode === "wrong_event") {
      return {
        content: [{
          type: "text",
          text: JSON.stringify({
            hookSpecificOutput: { hookEventName: "PostToolUse", additionalContext: "should ignore" },
          }),
        }],
      };
    }
    if (toolMode === "throw") throw new Error("bridge exploded");
    if (toolMode === "hang") {
      return await new Promise(() => {});
    }
    return { content: [] };
  },
};

const ctx = {
  session: {
    async get({ sessionID }) {
      const entry = sessions[sessionID];
      if (entry === "THROW") throw new Error("session lookup failed");
      if (entry === "HANG") return await new Promise(() => {});
      return entry;
    },
    async hook(name, cb) {
      assert.equal(name, "context");
      hooks.context = cb;
      return { async dispose() { disposed += 1; } };
    },
  },
  tool: {
    async list() {
      if (toolMode === "missing") return [];
      return [mockTool];
    },
    async hook(name, cb) {
      if (name === "execute.before") hooks.before = cb;
      if (name === "execute.after") hooks.after = cb;
      return { async dispose() { disposed += 1; } };
    },
  },
  permission: {
    async hook(name, cb) {
      assert.equal(name, "evaluate");
      hooks.permission = cb;
      return { async dispose() { disposed += 1; } };
    },
  },
};

const cleanup = await plugin.setup(ctx);
assert.equal(typeof cleanup, "function");
assert.ok(hooks.before && hooks.after && hooks.context && hooks.permission);

// 2a. Permission hook allows only plugin's own checkpoint calls under "ask", preserving explicit deny and other calls.
const permInternalAsk = { action: "orchestra_inbox_checkpoint", effect: "ask", source: { id: "orchestra-checkpoint-1-1" } };
hooks.permission(permInternalAsk);
assert.equal(permInternalAsk.effect, "allow");

const permInternalDeny = { action: "orchestra_inbox_checkpoint", effect: "deny", source: { id: "orchestra-checkpoint-1-2" } };
hooks.permission(permInternalDeny);
assert.equal(permInternalDeny.effect, "deny");

const permModelAsk = { action: "orchestra_inbox_checkpoint", effect: "ask", source: { id: "call_model_99" } };
hooks.permission(permModelAsk);
assert.equal(permModelAsk.effect, "ask");

// 2b. Initial prompt (no execute.after) does NOT call inbox_checkpoint.
const initialEvent = { sessionID: "ses_main", agent: "build", messages: [{ role: "user", content: [] }] };
await hooks.context(initialEvent);
assert.equal(executedCalls.length, 0);
assert.equal(initialEvent.messages.length, 1);

// 2c. Normal post-tool hint injection pushes role="system" message once.
hooks.after({ sessionID: "ses_main", tool: "shell" });
const step2Event = { sessionID: "ses_main", agent: "build", messages: [{ role: "tool", content: [] }] };
await hooks.context(step2Event);
assert.equal(executedCalls.length, 1);
assert.deepEqual(executedCalls[0].input, { client: "opencode", event: "session.context", sessionId: "ses_main" });
assert.ok(executedCalls[0].execCtx.id.startsWith("orchestra-checkpoint-"));
assert.equal(step2Event.messages.length, 2);
assert.equal(step2Event.messages[1].role, "system");
assert.match(step2Event.messages[1].content[0].text, /Unread mail: 1\./);

// Calling context again without another execute.after is a no-op.
await hooks.context(step2Event);
assert.equal(executedCalls.length, 1);

// 2d. Empty, malformed, wrong_event, missing tool, and thrown errors all fail closed cleanly.
for (const mode of ["empty", "malformed", "wrong_event", "missing", "throw"]) {
  toolMode = mode;
  hooks.after({ sessionID: "ses_main", tool: "shell" });
  const ev = { sessionID: "ses_main", agent: "build", messages: [] };
  await hooks.context(ev);
  assert.equal(ev.messages.length, 0, "expected no injection in mode " + mode);
}

// 2e. Session lookup error fails closed without calling checkpoint tool.
toolMode = "hint";
const callsBeforeErr = executedCalls.length;
hooks.after({ sessionID: "ses_err", tool: "shell" });
const errEv = { sessionID: "ses_err", agent: "build", messages: [] };
await hooks.context(errEv);
assert.equal(executedCalls.length, callsBeforeErr);
assert.equal(errEv.messages.length, 0);

// 2f. Subagent skips context hint injection and reports parentSessionId once on execute.before for Orchestra/Code Mode.
const callsBeforeSub = executedCalls.length;
hooks.after({ sessionID: "ses_sub", tool: "shell" });
const subEv = { sessionID: "ses_sub", agent: "general", messages: [] };
await hooks.context(subEv);
assert.equal(executedCalls.length, callsBeforeSub);
assert.equal(subEv.messages.length, 0);

await hooks.before({ sessionID: "ses_sub", tool: "orchestra_get_mail_identity", agent: "general", messageID: "m1" });
assert.equal(executedCalls.length, callsBeforeSub + 1);
assert.deepEqual(executedCalls[executedCalls.length - 1].input, {
  client: "opencode",
  event: "session.context",
  sessionId: "ses_sub",
  parentSessionId: "ses_main",
});
// Second Orchestra tool call from same subagent re-reports so bridge idle-window
// expiry or bridge restarts never misclassify the subagent as a top-level session.
await hooks.before({ sessionID: "ses_sub", tool: "execute", agent: "general", messageID: "m2" });
assert.equal(executedCalls.length, callsBeforeSub + 2);
assert.deepEqual(executedCalls[executedCalls.length - 1].input, {
  client: "opencode",
  event: "session.context",
  sessionId: "ses_sub",
  parentSessionId: "ses_main",
});

// 2g. Hanging checkpoint execution AND hanging session.get both resolve within the 1.5s deadline (run in parallel).
toolMode = "hang";
hooks.after({ sessionID: "ses_main", tool: "shell" });
hooks.after({ sessionID: "ses_hang", tool: "shell" });
const t0 = Date.now();
const hangExecEv = { sessionID: "ses_main", agent: "build", messages: [] };
const hangGetEv = { sessionID: "ses_hang", agent: "build", messages: [] };
await Promise.all([hooks.context(hangExecEv), hooks.context(hangGetEv)]);
const elapsedMs = Date.now() - t0;
assert.ok(elapsedMs >= 1300 && elapsedMs < 3500, "unexpected deadline elapsedMs=" + elapsedMs);
assert.equal(lastAbortSignal?.aborted, true, "expected AbortSignal to abort on timeout");
assert.equal(hangExecEv.messages.length, 0);
assert.equal(hangGetEv.messages.length, 0);

// 3. Cleanup disposes all 4 hook registrations.
await cleanup();
assert.equal(disposed, 4);
console.log("NODE_PLUGIN_RUNTIME_OK");
`
	require.NoError(t, os.WriteFile(harnessScript, []byte(scriptBody), 0o600))

	runContext, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	output, runErr := exec.CommandContext(runContext, nodePath, harnessScript, pluginPath).CombinedOutput()
	require.NoError(t, runErr, "node plugin runtime verification failed:\n%s", string(output))
	assert.Contains(t, string(output), "NODE_PLUGIN_RUNTIME_OK")
}
