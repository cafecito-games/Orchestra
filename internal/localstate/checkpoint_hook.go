package localstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	CheckpointHookMinCodexVersion  = "0.148.0"
	CheckpointHookMinClaudeVersion = "2.1.357"

	CheckpointHookServerName = "orchestra"
	CheckpointHookToolName   = "inbox_checkpoint"
	CheckpointHookTimeout    = 3

	clientVersionProbeTimeout = 5 * time.Second
)

var clientSemverPattern = regexp.MustCompile(`(?:^|[^0-9.])(\d+)\.(\d+)\.(\d+)(?:[^0-9.]|$)`)

type CheckpointHookStatus struct {
	Supported          bool     `json:"supported"`
	Configured         bool     `json:"configured"`
	ConfigPath         string   `json:"configPath,omitempty"`
	Events             []string `json:"events,omitempty"`
	Action             string   `json:"action,omitempty"`
	Reason             string   `json:"reason,omitempty"`
	ClientVersion      string   `json:"clientVersion,omitempty"`
	MinimumVersion     string   `json:"minimumVersion,omitempty"`
	ShiftedLaterGroups bool     `json:"shiftedLaterGroups,omitempty"`
	Notice             string   `json:"notice,omitempty"`
}

type checkpointHookSpec struct {
	target         string
	binaryName     string
	minimumVersion string
	events         []string
	configPath     string
	input          map[string]any
}

// checkpointHookSpecForTarget is the single source of truth for checkpoint hook
// definitions used by install, status, and uninstall.
func checkpointHookSpecForTarget(target string, homeDirectory string) (checkpointHookSpec, bool) {
	switch target {
	case HarnessTargetAntigravity:
		return checkpointHookSpec{
			target:         HarnessTargetAntigravity,
			binaryName:     "agy",
			minimumVersion: CheckpointHookMinAntigravityVersion,
			events:         []string{antigravityPreInvocationEvent},
			configPath:     filepath.Join(homeDirectory, ".gemini", "config", "hooks.json"),
		}, true
	case HarnessTargetCodex:
		return checkpointHookSpec{
			target:         HarnessTargetCodex,
			binaryName:     "codex",
			minimumVersion: CheckpointHookMinCodexVersion,
			events:         []string{"PostToolUse"},
			configPath:     filepath.Join(homeDirectory, ".codex", "hooks.json"),
			input: map[string]any{
				"client":    "codex",
				"event":     "${hook_event_name}",
				"sessionId": "${session_id}",
			},
		}, true
	case HarnessTargetClaude:
		return checkpointHookSpec{
			target:         HarnessTargetClaude,
			binaryName:     "claude",
			minimumVersion: CheckpointHookMinClaudeVersion,
			events:         []string{"PostToolUse", "PostToolUseFailure"},
			configPath:     filepath.Join(homeDirectory, ".claude", "settings.json"),
			input: map[string]any{
				"client":    "claude",
				"event":     "${hook_event_name}",
				"sessionId": "${session_id}",
				"agentId":   "${agent_id}",
			},
		}, true
	default:
		return checkpointHookSpec{}, false
	}
}

func (spec checkpointHookSpec) handlerObject() map[string]any {
	return map[string]any{
		"type":    "mcp_tool",
		"server":  CheckpointHookServerName,
		"tool":    CheckpointHookToolName,
		"input":   maps.Clone(spec.input),
		"timeout": CheckpointHookTimeout,
	}
}

func (spec checkpointHookSpec) groupObject() map[string]any {
	return map[string]any{
		"matcher": "*",
		"hooks":   []any{spec.handlerObject()},
	}
}

func isOrchestraCheckpointHandler(raw any) bool {
	handler, ok := raw.(map[string]any)
	if !ok {
		return false
	}
	hookType, _ := handler["type"].(string)
	server, _ := handler["server"].(string)
	tool, _ := handler["tool"].(string)
	return hookType == "mcp_tool" && server == CheckpointHookServerName && tool == CheckpointHookToolName
}

func isExactOrchestraCheckpointHandler(raw any, spec checkpointHookSpec) bool {
	handler, ok := raw.(map[string]any)
	if !ok || !isOrchestraCheckpointHandler(handler) {
		return false
	}
	if len(handler) != 5 {
		return false
	}
	timeout, hasTimeout := jsonNumberToInt(handler["timeout"])
	if !hasTimeout || timeout != CheckpointHookTimeout {
		return false
	}
	inputMap, ok := handler["input"].(map[string]any)
	if !ok || len(inputMap) != len(spec.input) {
		return false
	}
	for key, expected := range spec.input {
		actual, exists := inputMap[key]
		if !exists || actual != expected {
			return false
		}
	}
	return true
}

func jsonNumberToInt(raw any) (int, bool) {
	switch value := raw.(type) {
	case int:
		return value, true
	case int64:
		return int(value), true
	case json.Number:
		parsed, err := value.Int64()
		if err == nil {
			return int(parsed), true
		}
		floatVal, floatErr := value.Float64()
		if floatErr == nil && floatVal == float64(int(floatVal)) {
			return int(floatVal), true
		}
		return 0, false
	case float64:
		if value == float64(int(value)) {
			return int(value), true
		}
		return 0, false
	default:
		return 0, false
	}
}

type semverTuple struct {
	major int
	minor int
	patch int
}

func (version semverTuple) String() string {
	return fmt.Sprintf("%d.%d.%d", version.major, version.minor, version.patch)
}

func (version semverTuple) lessThan(other semverTuple) bool {
	if version.major != other.major {
		return version.major < other.major
	}
	if version.minor != other.minor {
		return version.minor < other.minor
	}
	return version.patch < other.patch
}

func parseClientSemver(raw string) (semverTuple, bool) {
	matches := clientSemverPattern.FindStringSubmatch(raw)
	if len(matches) != 4 {
		return semverTuple{}, false
	}
	major, errMajor := strconv.Atoi(matches[1])
	minor, errMinor := strconv.Atoi(matches[2])
	patch, errPatch := strconv.Atoi(matches[3])
	if errMajor != nil || errMinor != nil || errPatch != nil {
		return semverTuple{}, false
	}
	return semverTuple{major: major, minor: minor, patch: patch}, true
}

func defaultClientVersionProbe(lookPath func(string) (string, error)) func(target string, binaryName string) (string, error) {
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	return func(_ string, binaryName string) (string, error) {
		binaryPath, err := lookPath(binaryName)
		if err != nil {
			return "", err
		}
		probeContext, cancel := context.WithTimeout(context.Background(), clientVersionProbeTimeout)
		defer cancel()
		output, runErr := exec.CommandContext(probeContext, binaryPath, "--version").Output()
		if runErr != nil {
			return "", runErr
		}
		return strings.TrimSpace(string(output)), nil
	}
}

func readStrictJSONObjectFile(filePath string) (map[string]any, bool, []byte, error) {
	rawBytes, err := os.ReadFile(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil, nil
		}
		return nil, false, nil, err
	}
	trimmed := bytes.TrimSpace(rawBytes)
	if len(trimmed) == 0 {
		return map[string]any{}, true, rawBytes, nil
	}
	if trimmed[0] != '{' {
		return nil, true, rawBytes, errors.New("invalid JSON: expected top-level JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(rawBytes))
	decoder.UseNumber()
	var document map[string]any
	if unmarshalErr := decoder.Decode(&document); unmarshalErr != nil {
		return nil, true, rawBytes, fmt.Errorf("invalid JSON: %w", unmarshalErr)
	}
	if document == nil {
		return nil, true, rawBytes, errors.New("invalid JSON: expected top-level JSON object")
	}
	var trailing any
	if trailingErr := decoder.Decode(&trailing); trailingErr == nil {
		return nil, true, rawBytes, errors.New("invalid JSON: unexpected trailing data")
	} else if !errors.Is(trailingErr, io.EOF) {
		return nil, true, rawBytes, fmt.Errorf("invalid JSON: %w", trailingErr)
	}
	return document, true, rawBytes, nil
}

func validateHookEventArrays(document map[string]any, events []string) (map[string]any, bool, error) {
	rawHooks, hasHooks := document["hooks"]
	if !hasHooks {
		return nil, false, nil
	}
	hooksMap, ok := rawHooks.(map[string]any)
	if !ok {
		return nil, false, errors.New(`"hooks" must be a JSON object`)
	}
	for _, event := range events {
		rawEvent, hasEvent := hooksMap[event]
		if !hasEvent {
			continue
		}
		groups, ok := rawEvent.([]any)
		if !ok {
			return nil, false, fmt.Errorf("hook event %q must be a JSON array", event)
		}
		for index, rawGroup := range groups {
			group, ok := rawGroup.(map[string]any)
			if !ok {
				return nil, false, fmt.Errorf("hook event %q entry %d must be a JSON object", event, index)
			}
			if rawGroupHooks, hasGroupHooks := group["hooks"]; hasGroupHooks {
				if _, ok := rawGroupHooks.([]any); !ok {
					return nil, false, fmt.Errorf("hook event %q entry %d field \"hooks\" must be a JSON array", event, index)
				}
			}
		}
	}
	return hooksMap, true, nil
}

func inspectCheckpointHook(spec checkpointHookSpec) (*CheckpointHookStatus, error) {
	switch spec.target {
	case HarnessTargetAntigravity:
		return inspectAntigravityCheckpointHook(spec)
	case HarnessTargetOpenCode:
		return inspectOpenCodeCheckpointHook(spec)
	}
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
	hooksMap, hasHooks, err := validateHookEventArrays(document, spec.events)
	if err != nil {
		return nil, err
	}
	if !hasHooks {
		return status, nil
	}
	allEventsConfigured := true
	for _, event := range spec.events {
		groups, _ := hooksMap[event].([]any)
		foundEventHandler := false
		for _, rawGroup := range groups {
			group, _ := rawGroup.(map[string]any)
			matcher, _ := group["matcher"].(string)
			if matcher != "*" {
				continue
			}
			handlers, _ := group["hooks"].([]any)
			if slices.ContainsFunc(handlers, isOrchestraCheckpointHandler) {
				foundEventHandler = true
				break
			}
		}
		if !foundEventHandler {
			allEventsConfigured = false
			break
		}
	}
	status.Configured = allEventsConfigured
	return status, nil
}

func validateCheckpointHookBeforeInstall(
	spec checkpointHookSpec,
	versionProbe func(target string, binaryName string) (string, error),
) error {
	switch spec.target {
	case HarnessTargetAntigravity:
		return validateAntigravityCheckpointHookBeforeInstall(spec, versionProbe)
	case HarnessTargetOpenCode:
		return validateOpenCodeCheckpointHookBeforeInstall(spec, versionProbe)
	}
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
	_, _, err = validateHookEventArrays(document, spec.events)
	return err
}

func installCheckpointHook(
	spec checkpointHookSpec,
	label string,
	binaryPath string,
	versionProbe func(target string, binaryName string) (string, error),
	dryRun bool,
) (*CheckpointHookStatus, error) {
	switch spec.target {
	case HarnessTargetAntigravity:
		return installAntigravityCheckpointHook(spec, label, binaryPath, versionProbe, dryRun)
	case HarnessTargetOpenCode:
		return installOpenCodeCheckpointHook(spec, label, versionProbe, dryRun)
	}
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

	document, exists, _, err := readStrictJSONObjectFile(spec.configPath)
	if err != nil {
		return nil, err
	}
	if !exists {
		document = map[string]any{}
	}
	hooksMap, hasHooks, err := validateHookEventArrays(document, spec.events)
	if err != nil {
		return nil, err
	}
	if !hasHooks {
		hooksMap = map[string]any{}
		document["hooks"] = hooksMap
	}

	changed := false
	for _, event := range spec.events {
		groups, _ := hooksMap[event].([]any)
		foundExisting := false
		for _, rawGroup := range groups {
			group, _ := rawGroup.(map[string]any)
			matcher, _ := group["matcher"].(string)
			if matcher != "*" {
				continue
			}
			handlers, _ := group["hooks"].([]any)
			for handlerIndex, handler := range handlers {
				if !isOrchestraCheckpointHandler(handler) {
					continue
				}
				foundExisting = true
				if !isExactOrchestraCheckpointHandler(handler, spec) {
					handlers[handlerIndex] = spec.handlerObject()
					group["hooks"] = handlers
					changed = true
				}
				break
			}
			if foundExisting {
				break
			}
		}
		if !foundExisting {
			groups = append(groups, spec.groupObject())
			hooksMap[event] = groups
			changed = true
		}
	}

	status.Configured = true
	if !changed {
		status.Action = "unchanged"
		return status, nil
	}
	switch spec.target {
	case HarnessTargetCodex:
		status.Notice = "Restart Codex and approve the Orchestra hook with /hooks."
	case HarnessTargetClaude:
		status.Notice = "Restart Claude Code for the Orchestra checkpoint hook to take effect."
	}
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

func uninstallCheckpointHook(spec checkpointHookSpec, dryRun bool) (*CheckpointHookStatus, error) {
	switch spec.target {
	case HarnessTargetAntigravity:
		return uninstallAntigravityCheckpointHook(spec, dryRun)
	case HarnessTargetOpenCode:
		return uninstallOpenCodeCheckpointHook(spec, dryRun)
	}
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
	hooksMap, hasHooks, err := validateHookEventArrays(document, spec.events)
	if err != nil {
		return nil, err
	}
	if !hasHooks {
		status.Action = "not-present"
		return status, nil
	}

	changed := false
	shiftedLaterGroups := false
	for _, event := range spec.events {
		rawEvent, hasEvent := hooksMap[event]
		if !hasEvent {
			continue
		}
		groups, _ := rawEvent.([]any)
		remainingGroups := make([]any, 0, len(groups))
		firstRemovedGroupIndex := -1
		for groupIndex, rawGroup := range groups {
			group, _ := rawGroup.(map[string]any)
			handlers, hasHandlers := group["hooks"].([]any)
			if !hasHandlers {
				if firstRemovedGroupIndex >= 0 && groupIndex > firstRemovedGroupIndex {
					shiftedLaterGroups = true
				}
				remainingGroups = append(remainingGroups, group)
				continue
			}
			filteredHandlers := make([]any, 0, len(handlers))
			removedFromGroup := false
			firstRemovedHandlerIndex := -1
			for handlerIndex, handler := range handlers {
				if isOrchestraCheckpointHandler(handler) {
					removedFromGroup = true
					changed = true
					if firstRemovedHandlerIndex < 0 {
						firstRemovedHandlerIndex = handlerIndex
					}
					continue
				}
				if firstRemovedHandlerIndex >= 0 && handlerIndex > firstRemovedHandlerIndex {
					shiftedLaterGroups = true
				}
				filteredHandlers = append(filteredHandlers, handler)
			}
			if !removedFromGroup {
				if firstRemovedGroupIndex >= 0 && groupIndex > firstRemovedGroupIndex {
					shiftedLaterGroups = true
				}
				remainingGroups = append(remainingGroups, group)
				continue
			}
			if len(filteredHandlers) > 0 {
				if firstRemovedGroupIndex >= 0 && groupIndex > firstRemovedGroupIndex {
					shiftedLaterGroups = true
				}
				group["hooks"] = filteredHandlers
				remainingGroups = append(remainingGroups, group)
				continue
			}
			if firstRemovedGroupIndex < 0 {
				firstRemovedGroupIndex = groupIndex
			}
		}
		if len(remainingGroups) == 0 {
			delete(hooksMap, event)
		} else {
			hooksMap[event] = remainingGroups
		}
	}

	if !changed {
		status.Action = "not-present"
		return status, nil
	}
	if len(hooksMap) == 0 {
		delete(document, "hooks")
	}

	if spec.target == HarnessTargetCodex && shiftedLaterGroups {
		status.ShiftedLaterGroups = true
		status.Notice = "Removing the Orchestra hook shifted later Codex hook groups; Codex may ask you to review them again with /hooks."
	}
	if dryRun {
		status.Action = "would-remove"
		status.Configured = true
		return status, nil
	}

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
