package localstate

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
)

const (
	CheckpointHookMinAntigravityVersion = "1.6.3"
	AntigravityCheckpointHookName       = "orchestra-checkpoint"
	antigravityPreInvocationEvent       = "PreInvocation"
	antigravityHookCommandSuffix        = "mcp hook antigravity"
)

func antigravityHookCommand(binaryPath string) string {
	return quoteHookBinaryPath(strings.TrimSpace(binaryPath), runtime.GOOS) + " " + antigravityHookCommandSuffix
}

func quoteHookBinaryPath(binaryPath string, goos string) string {
	if binaryPath == "" {
		return "orchestra"
	}
	if goos == "windows" {
		if strings.ContainsAny(binaryPath, " \t&()^=;!+,`~\"%") {
			escaped := strings.ReplaceAll(binaryPath, `"`, `""`)
			return `"` + escaped + `"`
		}
		return binaryPath
	}
	if isSafeBarePOSIXToken(binaryPath) {
		return binaryPath
	}
	return "'" + strings.ReplaceAll(binaryPath, "'", `'\''`) + "'"
}

func isSafeBarePOSIXToken(value string) bool {
	for index := range len(value) {
		ch := value[index]
		isAlphaNum := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
		switch {
		case isAlphaNum, ch == '/', ch == '.', ch == '_', ch == '-', ch == ':', ch == '+':
		default:
			return false
		}
	}
	return len(value) > 0
}

func antigravityCheckpointHookEntry(binaryPath string) map[string]any {
	return map[string]any{
		antigravityPreInvocationEvent: []any{
			map[string]any{
				"type":    "command",
				"command": antigravityHookCommand(binaryPath),
				"timeout": CheckpointHookTimeout,
			},
		},
	}
}

func validateAntigravityHookDocument(document map[string]any) (map[string]any, bool, error) {
	rawHook, exists := document[AntigravityCheckpointHookName]
	if !exists {
		return nil, false, nil
	}
	hookObject, ok := rawHook.(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%q must be a JSON object", AntigravityCheckpointHookName)
	}
	if rawEnabled, hasEnabled := hookObject["enabled"]; hasEnabled {
		if _, ok := rawEnabled.(bool); !ok {
			return nil, false, fmt.Errorf("%q field \"enabled\" must be a boolean", AntigravityCheckpointHookName)
		}
	}
	if rawHandlers, hasHandlers := hookObject[antigravityPreInvocationEvent]; hasHandlers {
		handlers, ok := rawHandlers.([]any)
		if !ok {
			return nil, false, fmt.Errorf("%q event %q must be a JSON array", AntigravityCheckpointHookName, antigravityPreInvocationEvent)
		}
		for index, rawHandler := range handlers {
			if _, ok := rawHandler.(map[string]any); !ok {
				return nil, false, fmt.Errorf("%q event %q entry %d must be a JSON object", AntigravityCheckpointHookName, antigravityPreInvocationEvent, index)
			}
		}
	}
	return hookObject, true, nil
}

func isAntigravityOrchestraHandler(raw any) bool {
	handler, ok := raw.(map[string]any)
	if !ok {
		return false
	}
	hookType, _ := handler["type"].(string)
	if hookType != "" && hookType != "command" {
		return false
	}
	command, _ := handler["command"].(string)
	return strings.Contains(command, antigravityHookCommandSuffix)
}

func isExactAntigravityCheckpointHookEntry(hookObject map[string]any, binaryPath string) bool {
	if len(hookObject) != 1 {
		return false
	}
	handlers, ok := hookObject[antigravityPreInvocationEvent].([]any)
	if !ok || len(handlers) != 1 {
		return false
	}
	handler, ok := handlers[0].(map[string]any)
	if !ok || len(handler) != 3 {
		return false
	}
	hookType, _ := handler["type"].(string)
	command, _ := handler["command"].(string)
	timeout, hasTimeout := jsonNumberToInt(handler["timeout"])
	return hookType == "command" &&
		command == antigravityHookCommand(binaryPath) &&
		hasTimeout && timeout == CheckpointHookTimeout
}

func inspectAntigravityCheckpointHook(spec checkpointHookSpec) (*CheckpointHookStatus, error) {
	status := &CheckpointHookStatus{
		Supported:      true,
		Configured:     false,
		ConfigPath:     spec.configPath,
		Events:         slices.Clone(spec.events),
		MinimumVersion: spec.minimumVersion,
	}
	document, exists, _, err := readStrictJSONObjectFile(spec.configPath)
	if err != nil {
		return nil, err
	}
	if !exists {
		return status, nil
	}
	hookObject, present, err := validateAntigravityHookDocument(document)
	if err != nil {
		return nil, err
	}
	if !present {
		return status, nil
	}
	if enabled, hasEnabled := hookObject["enabled"].(bool); hasEnabled && !enabled {
		return status, nil
	}
	handlers, _ := hookObject[antigravityPreInvocationEvent].([]any)
	status.Configured = slices.ContainsFunc(handlers, isAntigravityOrchestraHandler)
	return status, nil
}

func validateAntigravityCheckpointHookBeforeInstall(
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
	document, exists, _, err := readStrictJSONObjectFile(spec.configPath)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	_, _, err = validateAntigravityHookDocument(document)
	return err
}

func installAntigravityCheckpointHook(
	spec checkpointHookSpec,
	label string,
	binaryPath string,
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

	if strings.TrimSpace(binaryPath) == "" {
		return nil, errors.New("orchestra binary path is required for Antigravity checkpoint hook")
	}

	document, exists, _, err := readStrictJSONObjectFile(spec.configPath)
	if err != nil {
		return nil, err
	}
	if !exists {
		document = map[string]any{}
	}
	existingHook, present, err := validateAntigravityHookDocument(document)
	if err != nil {
		return nil, err
	}

	status.Configured = true
	if present && isExactAntigravityCheckpointHookEntry(existingHook, binaryPath) {
		status.Action = "unchanged"
		return status, nil
	}

	document[AntigravityCheckpointHookName] = antigravityCheckpointHookEntry(binaryPath)
	status.Notice = "Restart Antigravity for the Orchestra checkpoint hook to take effect."
	if dryRun {
		status.Action = "would-configure"
		return status, nil
	}

	encodedBytes, marshalErr := marshalIndentedJSON(document)
	if marshalErr != nil {
		return nil, marshalErr
	}
	if writeErr := writeConfigFilePreservingMode(spec.configPath, encodedBytes); writeErr != nil {
		return nil, writeErr
	}
	status.Action = "configured"
	return status, nil
}

func uninstallAntigravityCheckpointHook(spec checkpointHookSpec, dryRun bool) (*CheckpointHookStatus, error) {
	status := &CheckpointHookStatus{
		Supported:      true,
		ConfigPath:     spec.configPath,
		Events:         slices.Clone(spec.events),
		MinimumVersion: spec.minimumVersion,
	}

	document, exists, _, err := readStrictJSONObjectFile(spec.configPath)
	if err != nil {
		return nil, err
	}
	if !exists {
		status.Action = "not-present"
		return status, nil
	}
	_, present, err := validateAntigravityHookDocument(document)
	if err != nil {
		return nil, err
	}
	if !present {
		status.Action = "not-present"
		return status, nil
	}

	if dryRun {
		status.Action = "would-remove"
		status.Configured = true
		return status, nil
	}

	delete(document, AntigravityCheckpointHookName)
	encodedBytes, marshalErr := marshalIndentedJSON(document)
	if marshalErr != nil {
		return nil, marshalErr
	}
	if writeErr := writeConfigFilePreservingMode(spec.configPath, encodedBytes); writeErr != nil {
		return nil, writeErr
	}
	status.Action = "removed"
	status.Configured = false
	return status, nil
}
