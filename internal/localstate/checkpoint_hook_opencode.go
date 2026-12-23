package localstate

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	CheckpointHookMinOpenCodeVersion = "2.2.5"

	openCodeCheckpointPluginFilename = "orchestra-inbox-checkpoint.js"
	openCodeCheckpointPluginMarker   = "orchestra.inbox-checkpoint"
)

// openCodeCheckpointPluginSource is the single-source-of-truth OpenCode v2
// server plugin installed by `orchestra mcp install --harness opencode --checkpoint-hook`.
// It has zero npm dependencies, fails closed on missing/unsupported APIs or
// unreachable/slow bridges, skips subagents (non-empty session.parentID), and
// injects unread hints at the next step boundary via session.hook("context").
const openCodeCheckpointPluginSource = `// Managed by Orchestra (` + "`orchestra mcp install --harness opencode --checkpoint-hook`" + `).
// Safe to remove with ` + "`orchestra mcp uninstall --harness opencode`" + `.
const ORCHESTRA_CHECKPOINT_PLUGIN_ID = "orchestra.inbox-checkpoint";
const CHECKPOINT_TOOL_ID = "orchestra_inbox_checkpoint";
const CHECKPOINT_EVENT = "session.context";
const CHECKPOINT_TIMEOUT_MS = 1500;
const MAX_TRACKED_SESSIONS = 256;

function extractCheckpointHint(result) {
  if (!result || typeof result !== "object") return "";
  const content = Array.isArray(result.content) ? result.content : [];
  for (const item of content) {
    if (!item || item.type !== "text" || typeof item.text !== "string") continue;
    const trimmed = item.text.trim();
    if (!trimmed) continue;
    try {
      const parsed = JSON.parse(trimmed);
      const output = parsed?.hookSpecificOutput;
      if (
        output &&
        output.hookEventName === CHECKPOINT_EVENT &&
        typeof output.additionalContext === "string" &&
        output.additionalContext.trim()
      ) {
        return output.additionalContext.trim();
      }
    } catch {
      // Fail closed on malformed or non-hook responses.
    }
    return "";
  }
  return "";
}

export default {
  id: ORCHESTRA_CHECKPOINT_PLUGIN_ID,
  async setup(ctx) {
    if (
      !ctx ||
      typeof ctx.session?.hook !== "function" ||
      typeof ctx.session?.get !== "function" ||
      typeof ctx.tool?.hook !== "function" ||
      typeof ctx.tool?.list !== "function"
    ) {
      return;
    }

    const afterToolSessions = new Set();
    const subagentCache = new Map();

    function rememberSubagent(sessionID, isSubagent) {
      if (subagentCache.size >= MAX_TRACKED_SESSIONS) {
        const oldestKey = subagentCache.keys().next().value;
        if (oldestKey !== undefined) subagentCache.delete(oldestKey);
      }
      subagentCache.set(sessionID, isSubagent);
    }

    async function isSubagentSession(sessionID) {
      if (subagentCache.has(sessionID)) return subagentCache.get(sessionID);
      try {
        const info = await ctx.session.get({ sessionID });
        if (!info || typeof info !== "object") return true;
        const isSubagent = typeof info.parentID === "string" && info.parentID.length > 0;
        rememberSubagent(sessionID, isSubagent);
        return isSubagent;
      } catch {
        // Fail closed when session ancestry cannot be verified.
        return true;
      }
    }

    const toolRegistration = await ctx.tool.hook("execute.after", (event) => {
      const sessionID = event?.sessionID;
      if (typeof sessionID !== "string" || !sessionID) return;
      if (afterToolSessions.size >= MAX_TRACKED_SESSIONS) {
        const oldestKey = afterToolSessions.values().next().value;
        if (oldestKey !== undefined) afterToolSessions.delete(oldestKey);
      }
      afterToolSessions.add(sessionID);
    });

    const contextRegistration = await ctx.session.hook("context", async (event) => {
      try {
        const sessionID = event?.sessionID;
        if (typeof sessionID !== "string" || !sessionID) return;
        if (!afterToolSessions.delete(sessionID)) return;
        if (await isSubagentSession(sessionID)) return;

        const tools = await ctx.tool.list();
        const checkpointTool = Array.isArray(tools)
          ? tools.find((tool) => tool && tool.id === CHECKPOINT_TOOL_ID)
          : null;
        if (!checkpointTool || typeof checkpointTool.execute !== "function") return;

        const abortController = new AbortController();
        const timeoutHandle = setTimeout(
          () => abortController.abort(new Error("orchestra checkpoint timeout")),
          CHECKPOINT_TIMEOUT_MS,
        );
        let result;
        try {
          result = await checkpointTool.execute(
            {
              client: "opencode",
              event: CHECKPOINT_EVENT,
              sessionId: sessionID,
            },
            {
              sessionID,
              messageID: "",
              agent: typeof event.agent === "string" ? event.agent : "",
              id: ` + "`orchestra-checkpoint-${Date.now()}`" + `,
              signal: abortController.signal,
              progress: async () => {},
            },
          );
        } finally {
          clearTimeout(timeoutHandle);
        }

        const hint = extractCheckpointHint(result);
        if (!hint || !Array.isArray(event.messages)) return;
        event.messages.push({
          role: "system",
          content: [{ type: "text", text: hint }],
        });
      } catch {
        // Fail closed: never block or inject errors into a turn.
      }
    });

    return async () => {
      afterToolSessions.clear();
      subagentCache.clear();
      if (toolRegistration && typeof toolRegistration.dispose === "function") {
        await toolRegistration.dispose().catch(() => {});
      }
      if (contextRegistration && typeof contextRegistration.dispose === "function") {
        await contextRegistration.dispose().catch(() => {});
      }
    };
  },
};
`

func openCodeCheckpointHookSpec(openCodeDirectory string) checkpointHookSpec {
	return checkpointHookSpec{
		target:         HarnessTargetOpenCode,
		binaryName:     "opencode",
		minimumVersion: CheckpointHookMinOpenCodeVersion,
		events:         []string{"tool.execute.after", "session.context"},
		configPath:     filepath.Join(openCodeDirectory, "plugins", openCodeCheckpointPluginFilename),
	}
}

func isManagedOpenCodeCheckpointPlugin(content []byte) bool {
	return bytes.Contains(content, []byte(openCodeCheckpointPluginMarker)) &&
		bytes.Contains(content, []byte("Managed by Orchestra"))
}

func readOpenCodeCheckpointPluginFile(pluginPath string) ([]byte, bool, error) {
	info, statErr := os.Stat(pluginPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, statErr
	}
	if info.IsDir() {
		return nil, true, errors.New("checkpoint plugin path is a directory")
	}
	rawBytes, readErr := os.ReadFile(pluginPath)
	if readErr != nil {
		return nil, true, readErr
	}
	if !isManagedOpenCodeCheckpointPlugin(rawBytes) {
		return nil, true, errors.New("existing plugin file is not managed by Orchestra")
	}
	return rawBytes, true, nil
}

func inspectOpenCodeCheckpointHook(spec checkpointHookSpec) (*CheckpointHookStatus, error) {
	status := &CheckpointHookStatus{
		Supported:      true,
		Configured:     false,
		ConfigPath:     spec.configPath,
		Events:         slices.Clone(spec.events),
		MinimumVersion: spec.minimumVersion,
	}
	_, exists, err := readOpenCodeCheckpointPluginFile(spec.configPath)
	if err != nil {
		return nil, err
	}
	status.Configured = exists
	return status, nil
}

func validateOpenCodeCheckpointHookBeforeInstall(
	spec checkpointHookSpec,
	versionProbe func(target string, binaryName string) (string, error),
) error {
	minimumSemver, _ := parseClientSemver(spec.minimumVersion)
	rawVersion, versionErr := versionProbe(spec.target, spec.binaryName)
	if versionErr != nil {
		return nil
	}
	detectedSemver, parsed := parseClientSemver(rawVersion)
	if !parsed || detectedSemver.lessThan(minimumSemver) {
		return nil
	}
	_, _, err := readOpenCodeCheckpointPluginFile(spec.configPath)
	return err
}

func installOpenCodeCheckpointHook(
	spec checkpointHookSpec,
	label string,
	versionProbe func(target string, binaryName string) (string, error),
	dryRun bool,
) (*CheckpointHookStatus, error) {
	status := &CheckpointHookStatus{
		Supported:      true,
		ConfigPath:     spec.configPath,
		Events:         slices.Clone(spec.events),
		MinimumVersion: spec.minimumVersion,
	}

	minimumSemver, _ := parseClientSemver(spec.minimumVersion)
	rawVersion, versionErr := versionProbe(spec.target, spec.binaryName)
	if versionErr != nil {
		status.Action = "skipped"
		status.Reason = fmt.Sprintf("could not determine %s version (minimum %s required for checkpoint hooks)", label, spec.minimumVersion)
		return status, nil
	}
	detectedSemver, parsed := parseClientSemver(rawVersion)
	if !parsed {
		status.Action = "skipped"
		status.Reason = fmt.Sprintf("could not parse %s version %q (minimum %s required for checkpoint hooks)", label, strings.TrimSpace(rawVersion), spec.minimumVersion)
		return status, nil
	}
	status.ClientVersion = detectedSemver.String()
	if detectedSemver.lessThan(minimumSemver) {
		status.Action = "skipped"
		status.Reason = fmt.Sprintf("%s %s is below minimum version %s required for checkpoint hooks", label, detectedSemver.String(), spec.minimumVersion)
		return status, nil
	}

	existingBytes, exists, readErr := readOpenCodeCheckpointPluginFile(spec.configPath)
	if readErr != nil {
		return nil, readErr
	}

	desiredBytes := []byte(openCodeCheckpointPluginSource)
	status.Configured = true
	if exists && bytes.Equal(existingBytes, desiredBytes) {
		status.Action = "unchanged"
		return status, nil
	}

	status.Notice = "Restart OpenCode (or run `opencode service restart`) for the Orchestra checkpoint plugin to take effect."
	if dryRun {
		status.Action = "would-configure"
		return status, nil
	}

	if writeErr := writeConfigFilePreservingMode(spec.configPath, desiredBytes); writeErr != nil {
		return nil, writeErr
	}
	status.Action = "configured"
	return status, nil
}

func uninstallOpenCodeCheckpointHook(spec checkpointHookSpec, dryRun bool) (*CheckpointHookStatus, error) {
	status := &CheckpointHookStatus{
		Supported:      true,
		ConfigPath:     spec.configPath,
		Events:         slices.Clone(spec.events),
		MinimumVersion: spec.minimumVersion,
	}

	_, exists, readErr := readOpenCodeCheckpointPluginFile(spec.configPath)
	if readErr != nil {
		return nil, readErr
	}
	if !exists {
		status.Action = "not-present"
		return status, nil
	}
	if dryRun {
		status.Configured = true
		status.Action = "would-remove"
		return status, nil
	}
	if removeErr := os.Remove(spec.configPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return nil, removeErr
	}
	status.Action = "removed"
	return status, nil
}
