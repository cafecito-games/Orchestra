package localstate

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// Minimum versions are those the status line contracts were verified against.
const (
	StatusLineMinAntigravityVersion = "1.6.4"
	StatusLineMinClaudeVersion      = "2.1.358"
	StatusLineMinCodexVersion       = "0.180.0"

	claudeStatusLineManifestPath       = ".claude-plugin/plugin.json"
	claudeStatusLineCommandPath        = "hooks/command.ts"
	claudeStatusLineManagedMarker      = "Managed by Orchestra"
	antigravityStatusLineCommandSuffix = "mcp statusline antigravity"

	codexStatusLineSelectNotice = "In Codex, open /statusline, choose \"Choose a status line provider\", and select Orchestra. It replaces the built-in footer."
	codexStatusLineResetNotice  = "If Orchestra is your Codex status line, open /statusline and select \"Default status line\"."
)

//go:embed claude_status_line/.claude-plugin/plugin.json claude_status_line/hooks/hooks.json claude_status_line/hooks/register.ts
var claudeStatusLineFiles embed.FS

var claudeStatusLinePaths = []string{
	claudeStatusLineManifestPath,
	"hooks/hooks.json",
	"hooks/register.ts",
	claudeStatusLineCommandPath,
}

type StatusLineStatus struct {
	Supported      bool   `json:"supported"`
	Configured     bool   `json:"configured"`
	ConfigPath     string `json:"configPath,omitempty"`
	Action         string `json:"action,omitempty"`
	Reason         string `json:"reason,omitempty"`
	ClientVersion  string `json:"clientVersion,omitempty"`
	MinimumVersion string `json:"minimumVersion,omitempty"`
	Notice         string `json:"notice,omitempty"`
}

type statusLineSpec struct {
	target         string
	binaryName     string
	minimumVersion string
	configPath     string
}

func statusLineSpecForTarget(target string, homeDirectory string) (statusLineSpec, bool) {
	switch target {
	case HarnessTargetAntigravity:
		return statusLineSpec{
			target:         target,
			binaryName:     "agy",
			minimumVersion: StatusLineMinAntigravityVersion,
			configPath:     filepath.Join(homeDirectory, ".gemini", "antigravity-cli", "settings.json"),
		}, true
	case HarnessTargetClaude:
		return statusLineSpec{
			target:         target,
			binaryName:     "claude",
			minimumVersion: StatusLineMinClaudeVersion,
			configPath:     filepath.Join(homeDirectory, ".claude", "skills", "orchestra-status"),
		}, true
	case HarnessTargetCodex:
		return statusLineSpec{
			target:         target,
			binaryName:     "codex",
			minimumVersion: StatusLineMinCodexVersion,
		}, true
	default:
		return statusLineSpec{}, false
	}
}

func (spec statusLineSpec) newStatus() *StatusLineStatus {
	return &StatusLineStatus{Supported: true, ConfigPath: spec.configPath, MinimumVersion: spec.minimumVersion}
}

// inspectStatusLine reports an unreadable or foreign configuration in Reason,
// because the status line is optional and must not fail MCP inspection.
// Codex needs nothing but the MCP entry and a client that supports providers.
func inspectStatusLine(
	spec statusLineSpec,
	label string,
	mcpConfigured bool,
	versionProbe func(target string, binaryName string) (string, error),
) *StatusLineStatus {
	status := spec.newStatus()
	var err error
	switch spec.target {
	case HarnessTargetAntigravity:
		var settings antigravityStatusLineSettings
		settings, err = readAntigravityStatusLine(spec.configPath)
		status.Configured = settings.isManaged() && settings.entry["enabled"] != false
	case HarnessTargetClaude:
		status.Configured, err = isClaudeStatusLineManaged(spec.configPath)
	case HarnessTargetCodex:
		if !mcpConfigured {
			break
		}
		status.ClientVersion, status.Reason = statusLineClientVersion(spec, label, versionProbe)
		if status.Reason == "" {
			status.Configured = true
			status.Notice = codexStatusLineSelectNotice
		}
	}
	if err != nil {
		status.Reason = err.Error()
	}
	return status
}

func installStatusLine(
	spec statusLineSpec,
	label string,
	binaryPath string,
	versionProbe func(target string, binaryName string) (string, error),
	dryRun bool,
) (*StatusLineStatus, error) {
	status := spec.newStatus()
	version, reason := statusLineClientVersion(spec, label, versionProbe)
	status.ClientVersion = version
	if reason != "" {
		status.Action = "skipped"
		status.Reason = reason
		return status, nil
	}
	var apply func() (bool, error)
	switch spec.target {
	case HarnessTargetCodex:
		status.Configured = true
		status.Action = "available"
		status.Notice = codexStatusLineSelectNotice
		return status, nil
	case HarnessTargetAntigravity:
		settings, err := readAntigravityStatusLine(spec.configPath)
		if err != nil {
			return skippedStatusLine(status, err), nil
		}
		apply = func() (bool, error) { return settings.install(binaryPath, dryRun) }
	case HarnessTargetClaude:
		if _, err := isClaudeStatusLineManaged(spec.configPath); err != nil {
			return skippedStatusLine(status, err), nil
		}
		apply = func() (bool, error) { return installClaudeStatusLine(spec.configPath, binaryPath, dryRun) }
	}
	changed, err := apply()
	if err != nil {
		return nil, err
	}
	status.Configured = true
	switch {
	case !changed:
		status.Action = "unchanged"
		return status, nil
	case dryRun:
		status.Action = "would-configure"
	default:
		status.Action = "configured"
	}
	status.Notice = "Restart " + label + " for the Orchestra status line to appear."
	return status, nil
}

func uninstallStatusLine(spec statusLineSpec, mcpConfigured bool, dryRun bool) (*StatusLineStatus, error) {
	status := spec.newStatus()
	status.Action = "not-present"
	var remove func() error
	switch spec.target {
	case HarnessTargetCodex:
		if mcpConfigured {
			status.Notice = codexStatusLineResetNotice
		}
		return status, nil
	case HarnessTargetAntigravity:
		settings, err := readAntigravityStatusLine(spec.configPath)
		if err != nil {
			return skippedStatusLine(status, err), nil
		}
		if !settings.isManaged() {
			return status, nil
		}
		remove = settings.uninstall
	case HarnessTargetClaude:
		managed, err := isClaudeStatusLineManaged(spec.configPath)
		if err != nil {
			return skippedStatusLine(status, err), nil
		}
		if !managed {
			return status, nil
		}
		remove = func() error { return uninstallClaudeStatusLine(spec.configPath) }
	}
	if dryRun {
		status.Configured = true
		status.Action = "would-remove"
		return status, nil
	}
	if err := remove(); err != nil {
		return nil, err
	}
	status.Action = "removed"
	return status, nil
}

func skippedStatusLine(status *StatusLineStatus, reason error) *StatusLineStatus {
	status.Action = "skipped"
	status.Reason = reason.Error()
	return status
}

// statusLineClientVersion returns a non-empty reason when the installed client
// cannot show the status line.
func statusLineClientVersion(
	spec statusLineSpec,
	label string,
	versionProbe func(target string, binaryName string) (string, error),
) (version string, reason string) {
	rawVersion, err := versionProbe(spec.target, spec.binaryName)
	if err != nil {
		return "", fmt.Sprintf("could not determine %s version (minimum %s required for the status line)", label, spec.minimumVersion)
	}
	detected, parsed := parseClientSemver(rawVersion)
	if !parsed {
		return "", fmt.Sprintf("could not parse %s version %q (minimum %s required for the status line)", label, strings.TrimSpace(rawVersion), spec.minimumVersion)
	}
	if minimum, _ := parseClientSemver(spec.minimumVersion); detected.lessThan(minimum) {
		return detected.String(), fmt.Sprintf("%s %s is below minimum version %s required for the status line", label, detected, spec.minimumVersion)
	}
	return detected.String(), ""
}

// isClaudeStatusLineManaged returns an error when something other than the
// Orchestra plugin occupies directory.
func isClaudeStatusLineManaged(directory string) (bool, error) {
	information, err := os.Lstat(directory)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !information.IsDir() {
		return false, errors.New("existing status line plugin path is not a regular directory")
	}
	rawManifest, err := os.ReadFile(filepath.Join(directory, filepath.FromSlash(claudeStatusLineManifestPath)))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	var manifest struct {
		Description string `json:"description"`
	}
	if json.Unmarshal(rawManifest, &manifest) != nil || !strings.Contains(manifest.Description, claudeStatusLineManagedMarker) {
		return false, errors.New("existing status line plugin directory is not managed by Orchestra")
	}
	return true, nil
}

// claudeStatusLineFile returns the content to install at relativePath. The
// command module names binaryPath because Claude Code may run without
// orchestra on its PATH.
func claudeStatusLineFile(relativePath string, binaryPath string) ([]byte, error) {
	if relativePath != claudeStatusLineCommandPath {
		return claudeStatusLineFiles.ReadFile("claude_status_line/" + relativePath)
	}
	encodedPath, err := json.Marshal(binaryPath)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "export const ORCHESTRA_BINARY = %s\n", encodedPath), nil
}

func installClaudeStatusLine(directory string, binaryPath string, dryRun bool) (bool, error) {
	changed := false
	for _, relativePath := range claudeStatusLinePaths {
		desired, err := claudeStatusLineFile(relativePath, binaryPath)
		if err != nil {
			return false, err
		}
		installedPath := filepath.Join(directory, filepath.FromSlash(relativePath))
		if existing, readErr := os.ReadFile(installedPath); readErr == nil && bytes.Equal(existing, desired) {
			continue
		}
		changed = true
		if dryRun {
			continue
		}
		if err := writeConfigFilePreservingMode(installedPath, desired); err != nil {
			return false, err
		}
	}
	return changed, nil
}

// uninstallClaudeStatusLine removes the installed files and any directory that
// leaves empty, so files someone else added survive.
func uninstallClaudeStatusLine(directory string) error {
	for _, relativePath := range claudeStatusLinePaths {
		if err := os.Remove(filepath.Join(directory, filepath.FromSlash(relativePath))); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	// Claude Code generates its editor type declarations here.
	if err := os.RemoveAll(filepath.Join(directory, ".claude-plugin", "types")); err != nil {
		return err
	}
	for _, relativePath := range []string{"hooks", ".claude-plugin", "."} {
		_ = os.Remove(filepath.Join(directory, relativePath))
	}
	return nil
}

type antigravityStatusLineSettings struct {
	path     string
	document map[string]any
	entry    map[string]any
}

// readAntigravityStatusLine returns an error when the settings are unreadable
// or already hold a status line that Orchestra did not write.
func readAntigravityStatusLine(settingsPath string) (antigravityStatusLineSettings, error) {
	settings := antigravityStatusLineSettings{path: settingsPath}
	document, exists, _, err := readStrictJSONObjectFile(settingsPath)
	if err != nil {
		return settings, err
	}
	if !exists {
		document = map[string]any{}
	}
	settings.document = document
	rawEntry, present := document["statusLine"]
	if !present || rawEntry == nil {
		return settings, nil
	}
	entry, ok := rawEntry.(map[string]any)
	if !ok {
		return settings, errors.New(`existing "statusLine" setting is not managed by Orchestra`)
	}
	settings.entry = entry
	if !settings.isManaged() {
		return settings, errors.New(`existing "statusLine" setting is not managed by Orchestra`)
	}
	return settings, nil
}

func (settings antigravityStatusLineSettings) isManaged() bool {
	command, _ := settings.entry["command"].(string)
	return isGeneratedAntigravityStatusLineCommand(command, runtime.GOOS)
}

// isGeneratedAntigravityStatusLineCommand accepts only one absolute binary path,
// quoted as install writes it, followed by the status line arguments. A command
// a user composed around Orchestra stays theirs.
func isGeneratedAntigravityStatusLineCommand(command string, goos string) bool {
	quotedPath, hasSuffix := strings.CutSuffix(command, " "+antigravityStatusLineCommandSuffix)
	if !hasSuffix {
		return false
	}
	binaryPath := quotedPath
	quote, escapedQuote := "'", `'\''`
	if goos == "windows" {
		quote, escapedQuote = `"`, `""`
	}
	if len(quotedPath) >= 2 && strings.HasPrefix(quotedPath, quote) && strings.HasSuffix(quotedPath, quote) {
		binaryPath = strings.ReplaceAll(quotedPath[1:len(quotedPath)-1], escapedQuote, quote)
	}
	return filepath.IsAbs(binaryPath) && quoteHookBinaryPath(binaryPath, goos) == quotedPath
}

// install keeps the options a user changed on an entry Orchestra wrote.
func (settings antigravityStatusLineSettings) install(binaryPath string, dryRun bool) (bool, error) {
	command := quoteHookBinaryPath(strings.TrimSpace(binaryPath), runtime.GOOS) + " " + antigravityStatusLineCommandSuffix
	if settings.entry["command"] == command {
		return false, nil
	}
	if dryRun {
		return true, nil
	}
	entry := settings.entry
	if entry == nil {
		entry = map[string]any{"type": "command", "stack_with_default": true}
	}
	entry["command"] = command
	settings.document["statusLine"] = entry
	return true, settings.write()
}

func (settings antigravityStatusLineSettings) uninstall() error {
	delete(settings.document, "statusLine")
	return settings.write()
}

func (settings antigravityStatusLineSettings) write() error {
	encoded, err := marshalIndentedJSON(settings.document)
	if err != nil {
		return err
	}
	return writeConfigFilePreservingMode(settings.path, encoded)
}
