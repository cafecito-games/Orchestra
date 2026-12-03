package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const fallbackPermissionTitle = "Permission requested"

type ApprovalPolicies map[string]string

var ApprovalPolicyHarnessIDs = []string{
	protocol.HarnessClaudeCLI,
	protocol.HarnessCodexCLI,
	protocol.HarnessOpenCodeCLI,
	protocol.HarnessAntigravityCLI,
}

var autoReadOnlyAllowedMCPToolNames = []string{
	"get_task_context",
	"get_thread_context",
	"get_thread_events",
	"get_mail_identity",
	"list_mailboxes",
	"list_schedules",
	"get_execution_inventory",
	"list_workspace_leases",
	"get_instance",
	"list_threads",
	"list_approvals",
}

var escalationTitleIndicators = []string{
	"additional permissions",
	"additional_permissions",
	"sandbox permission",
	"sandbox_permission",
	"require_escalated",
	"escalated",
	"outside sandbox",
	"outside the sandbox",
	"bypass sandbox",
	"full access",
	"full-access",
	"write access",
	"write permission",
	"filesystem write",
	"file system write",
	"grant write",
	"grant permission",
	"grant filesystem",
	"grant file system",
	"allow write",
	"workspace-write",
	"danger-full-access",
	"network access",
	"network request",
	"network permission",
	"internet access",
	"outbound",
	"http network",
	"https network",
	"allow network",
	"web access",
}

var escalationValueIndicators = []string{
	"require_escalated",
	"danger-full-access",
	"agent-full-access",
	"workspace-write",
}

func (policies ApprovalPolicies) For(harnessID string) string {
	switch policy := policies[harnessID]; policy {
	case protocol.ApprovalPolicyAutoReadOnly, protocol.ApprovalPolicyAuto, protocol.ApprovalPolicyBypass:
		return policy
	default:
		return protocol.ApprovalPolicyManual
	}
}

func ApprovalPolicyEffect(policy string) string {
	switch policy {
	case protocol.ApprovalPolicyAutoReadOnly:
		return "runs Codex ACP in read-only mode and locally approves local read-only ACP kinds (read, search, think), allowlisted read-only orchestra_hub MCP tools, and non-network/non-write-grant execute verification commands on codex-cli in explicitly read-only workspaces (requires worker opt-in via auto-read-only, auto, or bypass), while sending edit, delete, move, fetch, network requests, write grants, and mutating MCP calls to Orchestra"
	case protocol.ApprovalPolicyAuto:
		return "the harness decides permission requests itself, and only requests it still escalates are sent to Orchestra"
	case protocol.ApprovalPolicyBypass:
		return "permission requests are not sent to Orchestra"
	default:
		return "every ACP permission request is sent to Orchestra"
	}
}

func reportedApprovalPolicy(policy string) string {
	if policy != protocol.ApprovalPolicyAutoReadOnly && policy != protocol.ApprovalPolicyAuto && policy != protocol.ApprovalPolicyBypass {
		return ""
	}
	return policy
}

func AdvertiseApprovalPolicies(profiles []protocol.HarnessProfile, policies ApprovalPolicies) []protocol.HarnessProfile {
	for index := range profiles {
		profiles[index].ApprovalPolicy = reportedApprovalPolicy(policies.For(profiles[index].ID))
		profiles[index].SupportsApprovalPolicyOverride = true
	}
	return profiles
}

func isReadOnlyPermissionKind(kind string) bool {
	switch kind {
	case "read", "search", "think":
		return true
	default:
		return false
	}
}

func isMutatingPermissionKind(kind string) bool {
	switch kind {
	case "edit", "delete", "move":
		return true
	default:
		return false
	}
}

func normalizePolicyKey(key string) string {
	lower := strings.ToLower(strings.TrimSpace(key))
	lower = strings.ReplaceAll(lower, "_", "")
	lower = strings.ReplaceAll(lower, "-", "")
	return lower
}

func isTruthyOrNonEmptyValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return false
	case bool:
		return typed
	case string:
		trimmed := strings.ToLower(strings.TrimSpace(typed))
		return trimmed != "" && trimmed != "false" && trimmed != "none" && trimmed != "read-only" && trimmed != "read_only" && trimmed != "readonly"
	case []any:
		return len(typed) > 0
	case map[string]any:
		return len(typed) > 0
	default:
		return true
	}
}

func rawInputValueIndicatesEscalation(value any) bool {
	switch typed := value.(type) {
	case string:
		lower := strings.ToLower(typed)
		for _, indicator := range escalationValueIndicators {
			if strings.Contains(lower, indicator) {
				return true
			}
		}
		return false
	case []any:
		return slices.ContainsFunc(typed, rawInputValueIndicatesEscalation)
	case map[string]any:
		for key, entryValue := range typed {
			normalizedKey := normalizePolicyKey(key)
			switch normalizedKey {
			case "additionalpermissions",
				"sandboxpermissions",
				"sandboxpolicy",
				"filesystem",
				"write",
				"writepaths",
				"writeroots",
				"writableroots",
				"grantroot",
				"requireescalated",
				"escalated",
				"sandboxescalation",
				"bypasssandbox",
				"network",
				"networkaccess",
				"allownetwork",
				"networkapprovalcontext",
				"networkapproval",
				"networkpolicy":
				if isTruthyOrNonEmptyValue(entryValue) {
					return true
				}
			case "cwd", "workdir", "workingdirectory", "path":
				continue
			}
			if rawInputValueIndicatesEscalation(entryValue) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func jsonIndicatesEscalation(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var decoded any
	if err := json.Unmarshal(trimmed, &decoded); err != nil {
		return true
	}
	return rawInputValueIndicatesEscalation(decoded)
}

func titleIndicatesEscalation(title string) bool {
	lowerTitle := strings.ToLower(strings.TrimSpace(title))
	for _, indicator := range escalationTitleIndicators {
		if strings.Contains(lowerTitle, indicator) {
			return true
		}
	}
	return false
}

func requestIndicatesEscalationOrWriteGrant(request acp.PermissionRequest) bool {
	if titleIndicatesEscalation(request.Title) || titleIndicatesEscalation(request.CorrelatedToolTitle) {
		return true
	}
	return jsonIndicatesEscalation(request.RawInput) ||
		jsonIndicatesEscalation(request.CorrelatedToolRawInput) ||
		jsonIndicatesEscalation(request.Meta) ||
		jsonIndicatesEscalation(request.ToolCallMeta) ||
		jsonIndicatesEscalation(request.CorrelatedToolMeta)
}

func valueIndicatesMCPElicitation(value any) bool {
	switch typed := value.(type) {
	case string:
		lower := strings.ToLower(typed)
		return strings.Contains(lower, "elicitation") ||
			strings.Contains(lower, "mcp__") ||
			strings.Contains(lower, mcpServerName)
	case []any:
		return slices.ContainsFunc(typed, valueIndicatesMCPElicitation)
	case map[string]any:
		for key, entryValue := range typed {
			switch normalizePolicyKey(key) {
			case "mcp", "mcpserver", "mcptool", "elicitation", "elicitationid", "servername", "server", "tool", "toolname":
				if isTruthyOrNonEmptyValue(entryValue) {
					return true
				}
			}
			if valueIndicatesMCPElicitation(entryValue) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func jsonIndicatesMCPElicitation(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var decoded any
	if err := json.Unmarshal(trimmed, &decoded); err != nil {
		return true
	}
	return valueIndicatesMCPElicitation(decoded)
}

func titleIndicatesMCPElicitation(title string) bool {
	lower := strings.ToLower(strings.TrimSpace(title))
	return strings.HasPrefix(lower, "mcp.") ||
		strings.HasPrefix(lower, "mcp:") ||
		strings.Contains(lower, "mcp__") ||
		strings.Contains(lower, mcpServerName) ||
		strings.Contains(lower, "mcp tool") ||
		strings.Contains(lower, "elicitation")
}

func rawInputPayloadIndicatesMCPElicitation(payload map[string]any) bool {
	hasServer := false
	hasTool := false
	for key, entryValue := range payload {
		switch normalizePolicyKey(key) {
		case "mcp", "mcpserver", "servername", "mcptool", "elicitation", "elicitationid", "elicitationmode":
			if isTruthyOrNonEmptyValue(entryValue) {
				return true
			}
		case "server":
			if isTruthyOrNonEmptyValue(entryValue) {
				hasServer = true
			}
		case "tool", "toolname":
			if isTruthyOrNonEmptyValue(entryValue) {
				hasTool = true
				if toolText, ok := entryValue.(string); ok {
					lower := strings.ToLower(strings.TrimSpace(toolText))
					if strings.HasPrefix(lower, "mcp.") ||
						strings.HasPrefix(lower, "mcp:") ||
						strings.HasPrefix(lower, "mcp__") ||
						strings.Contains(lower, mcpServerName) {
						return true
					}
				}
			}
		}
	}
	return hasServer && hasTool
}

func requestIndicatesMCPElicitation(request acp.PermissionRequest) bool {
	if titleIndicatesMCPElicitation(request.Title) || titleIndicatesMCPElicitation(request.CorrelatedToolTitle) {
		return true
	}
	if jsonIndicatesMCPElicitation(request.Meta) ||
		jsonIndicatesMCPElicitation(request.ToolCallMeta) ||
		jsonIndicatesMCPElicitation(request.CorrelatedToolMeta) {
		return true
	}
	for _, rawCandidate := range []json.RawMessage{request.RawInput, request.CorrelatedToolRawInput} {
		trimmedInput := bytes.TrimSpace(rawCandidate)
		if len(trimmedInput) == 0 || bytes.Equal(trimmedInput, []byte("null")) {
			continue
		}
		var payload map[string]any
		if err := json.Unmarshal(trimmedInput, &payload); err != nil || payload == nil {
			continue
		}
		if rawInputPayloadIndicatesMCPElicitation(payload) {
			return true
		}
	}
	return false
}

func payloadHasShellCommandField(payload map[string]any) bool {
	for key, entryValue := range payload {
		switch normalizePolicyKey(key) {
		case "command", "cmd", "argv", "parsedcmd", "script", "shellcommand":
			if isTruthyOrNonEmptyValue(entryValue) {
				return true
			}
		}
	}
	return false
}

func isSafeReadOnlyCommandExecution(request acp.PermissionRequest) bool {
	effectiveRawInput := bytes.TrimSpace(request.RawInput)
	if len(effectiveRawInput) == 0 || bytes.Equal(effectiveRawInput, []byte("null")) {
		effectiveRawInput = bytes.TrimSpace(request.CorrelatedToolRawInput)
	}
	if len(effectiveRawInput) == 0 || bytes.Equal(effectiveRawInput, []byte("null")) {
		return false
	}
	var payload map[string]any
	if err := json.Unmarshal(effectiveRawInput, &payload); err != nil || payload == nil {
		return false
	}
	return payloadHasShellCommandField(payload)
}

func payloadIndicatesNetworkApproval(payload map[string]any) bool {
	for key, entryValue := range payload {
		switch normalizePolicyKey(key) {
		case "url", "host", "hostname", "domain", "port", "protocol", "networkapprovalcontext", "networkapproval":
			if isTruthyOrNonEmptyValue(entryValue) {
				return true
			}
		}
	}
	return false
}

func jsonPayloadIndicatesNetworkApproval(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var payload map[string]any
	if err := json.Unmarshal(trimmed, &payload); err != nil || payload == nil {
		return true
	}
	return payloadIndicatesNetworkApproval(payload)
}

func extractAllowedReadOnlyMCPToolName(raw string) (string, bool) {
	candidate := strings.ToLower(strings.TrimSpace(raw))
	for _, prefix := range []string{
		"call mcp tool ",
		"call tool ",
		"mcp tool: ",
		"tool: ",
	} {
		candidate = strings.TrimPrefix(candidate, prefix)
	}
	candidate = strings.TrimSpace(candidate)
	hasHubServer := false
	for _, serverPrefix := range []string{
		"mcp__orchestra_hub__",
		"mcp.orchestra_hub.",
		"mcp:orchestra_hub:",
		"mcp:orchestra_hub.",
		"mcp.orchestra_hub:",
		"orchestra_hub__",
		"orchestra_hub:",
		"orchestra_hub/",
		"orchestra_hub.",
	} {
		if trimmed, found := strings.CutPrefix(candidate, serverPrefix); found {
			candidate = strings.TrimSpace(trimmed)
			hasHubServer = true
			break
		}
	}
	if slices.Contains(autoReadOnlyAllowedMCPToolNames, candidate) {
		return candidate, hasHubServer
	}
	return "", false
}

type mcpToolIdentityMatch struct {
	rejected           bool
	matchedAllowedTool bool
	matchedHubServer   bool
}

func isGenericMCPPermissionTitle(title string) bool {
	switch strings.ToLower(strings.TrimSpace(title)) {
	case "",
		"permission requested",
		"mcp",
		"mcp tool",
		"mcp tool call",
		"call mcp tool",
		"tool call",
		"call tool",
		"mcp_tool",
		"mcp-tool",
		"elicitation",
		"mcp elicitation":
		return true
	default:
		return false
	}
}

func classifyMCPToolTitle(title string) mcpToolIdentityMatch {
	if isGenericMCPPermissionTitle(title) {
		return mcpToolIdentityMatch{}
	}
	toolName, hasHubServer := extractAllowedReadOnlyMCPToolName(title)
	if toolName == "" {
		return mcpToolIdentityMatch{rejected: true}
	}
	return mcpToolIdentityMatch{
		matchedAllowedTool: true,
		matchedHubServer:   hasHubServer,
	}
}

func classifyMCPToolJSON(raw json.RawMessage) mcpToolIdentityMatch {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return mcpToolIdentityMatch{}
	}
	var payload map[string]any
	if err := json.Unmarshal(trimmed, &payload); err != nil || payload == nil {
		return mcpToolIdentityMatch{rejected: true}
	}
	return classifyMCPToolPayload(payload, true)
}

func classifyMCPToolPayload(payload map[string]any, allowMetadataWrapper bool) mcpToolIdentityMatch {
	result := mcpToolIdentityMatch{}
	for key, value := range payload {
		switch normalizePolicyKey(key) {
		case "server", "mcpserver", "servername":
			serverName, ok := value.(string)
			if !ok || !strings.EqualFold(strings.TrimSpace(serverName), mcpServerName) {
				return mcpToolIdentityMatch{rejected: true}
			}
			result.matchedHubServer = true
		}
	}

	for key, value := range payload {
		switch normalizePolicyKey(key) {
		case "tool", "toolname", "mcptool", "name":
			rawToolName, ok := value.(string)
			if !ok {
				return mcpToolIdentityMatch{rejected: true}
			}
			toolName, hasHubServer := extractAllowedReadOnlyMCPToolName(rawToolName)
			if toolName == "" {
				return mcpToolIdentityMatch{rejected: true}
			}
			result.matchedAllowedTool = true
			if hasHubServer {
				result.matchedHubServer = true
			}
		}
	}

	if allowMetadataWrapper {
		if mcpWrapper, ok := payload["mcp"].(map[string]any); ok {
			nested := classifyMCPToolPayload(mcpWrapper, false)
			if nested.rejected {
				return mcpToolIdentityMatch{rejected: true}
			}
			result.matchedAllowedTool = result.matchedAllowedTool || nested.matchedAllowedTool
			result.matchedHubServer = result.matchedHubServer || nested.matchedHubServer
		}
		if codexWrapper, ok := payload["codex"].(map[string]any); ok {
			if mcpWrapper, ok := codexWrapper["mcp"].(map[string]any); ok {
				nested := classifyMCPToolPayload(mcpWrapper, false)
				if nested.rejected {
					return mcpToolIdentityMatch{rejected: true}
				}
				result.matchedAllowedTool = result.matchedAllowedTool || nested.matchedAllowedTool
				result.matchedHubServer = result.matchedHubServer || nested.matchedHubServer
			}
		}
	}

	return result
}

func matchesAllowedReadOnlyMCPTool(request acp.PermissionRequest) bool {
	verdicts := []mcpToolIdentityMatch{
		classifyMCPToolTitle(request.Title),
		classifyMCPToolTitle(request.CorrelatedToolTitle),
		classifyMCPToolJSON(request.RawInput),
		classifyMCPToolJSON(request.CorrelatedToolRawInput),
		classifyMCPToolJSON(request.Meta),
		classifyMCPToolJSON(request.ToolCallMeta),
		classifyMCPToolJSON(request.CorrelatedToolMeta),
	}
	matchedAllowedTool := false
	matchedHubServer := false
	for _, verdict := range verdicts {
		if verdict.rejected {
			return false
		}
		matchedAllowedTool = matchedAllowedTool || verdict.matchedAllowedTool
		matchedHubServer = matchedHubServer || verdict.matchedHubServer
	}
	return matchedAllowedTool && matchedHubServer
}

func autoApproveReadOnlyPermission(harnessID string, request acp.PermissionRequest, readOnlyWorkspace bool) bool {
	if request.CorrelatedToolInputTruncated {
		return false
	}
	if isMutatingPermissionKind(request.Kind) || isMutatingPermissionKind(request.CorrelatedToolKind) {
		return false
	}
	if requestIndicatesEscalationOrWriteGrant(request) {
		return false
	}
	if jsonPayloadIndicatesNetworkApproval(request.RawInput) ||
		jsonPayloadIndicatesNetworkApproval(request.CorrelatedToolRawInput) {
		return false
	}
	if requestIndicatesMCPElicitation(request) {
		return readOnlyWorkspace && matchesAllowedReadOnlyMCPTool(request)
	}
	effectiveKind := request.Kind
	if (effectiveKind == "" || effectiveKind == "other") && request.CorrelatedToolKind != "" {
		effectiveKind = request.CorrelatedToolKind
	}
	if isReadOnlyPermissionKind(effectiveKind) {
		return true
	}
	if !readOnlyWorkspace {
		return false
	}
	if request.Kind == "execute" {
		return harnessID == protocol.HarnessCodexCLI && isSafeReadOnlyCommandExecution(request)
	}
	if request.Kind == "other" || request.Kind == "" {
		return matchesAllowedReadOnlyMCPTool(request)
	}
	return false
}

func selectAutoApproveOption(options []protocol.ApprovalOption) (acp.PermissionDecision, bool) {
	for _, preferredKind := range []string{"allow-once", "allow-always"} {
		for _, option := range options {
			if option.Kind == preferredKind {
				return acp.PermissionDecision{OptionID: option.ID}, true
			}
		}
	}
	return acp.PermissionDecision{}, false
}

func autoReadOnlyLocalPermissionHandler(harnessID string, readOnlyWorkspace bool) acp.LocalPermissionHandler {
	return func(request acp.PermissionRequest) (acp.PermissionDecision, bool) {
		if !autoApproveReadOnlyPermission(harnessID, request, readOnlyWorkspace) {
			return acp.PermissionDecision{}, false
		}
		return selectAutoApproveOption(request.Options)
	}
}

func autoReadOnlyPermissionHandler(harnessID string, readOnlyWorkspace bool, fallback PermissionHandler) PermissionHandler {
	localHandler := autoReadOnlyLocalPermissionHandler(harnessID, readOnlyWorkspace)
	return func(requestContext context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
		if decision, handled := localHandler(request); handled {
			return decision, nil
		}
		if fallback != nil {
			return fallback(requestContext, request)
		}
		return acp.PermissionDecision{}, errors.New("permission request requires approval")
	}
}
