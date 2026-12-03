package harness

import (
	"context"
	"errors"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

type ApprovalPolicies map[string]string

var ApprovalPolicyHarnessIDs = []string{
	protocol.HarnessClaudeCLI,
	protocol.HarnessCodexCLI,
	protocol.HarnessOpenCodeCLI,
	protocol.HarnessAntigravityCLI,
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
		return "read-only ACP permission requests and verification commands in read-only workspaces are auto-approved, while mutating requests are sent to Orchestra"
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
	}
	return profiles
}

func isReadOnlyPermissionKind(kind string) bool {
	switch kind {
	case "read", "search", "think", "fetch":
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

func autoApproveReadOnlyPermission(kind string, readOnlyWorkspace bool) bool {
	if isMutatingPermissionKind(kind) {
		return false
	}
	if isReadOnlyPermissionKind(kind) {
		return true
	}
	return readOnlyWorkspace && (kind == "execute" || kind == "other" || kind == "")
}

func autoReadOnlyPermissionHandler(readOnlyWorkspace bool, fallback PermissionHandler) PermissionHandler {
	return func(requestContext context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
		if autoApproveReadOnlyPermission(request.Kind, readOnlyWorkspace) {
			for _, preferredKind := range []string{"allow-once", "allow-always"} {
				for _, option := range request.Options {
					if option.Kind == preferredKind {
						return acp.PermissionDecision{OptionID: option.ID}, nil
					}
				}
			}
		}
		if fallback != nil {
			return fallback(requestContext, request)
		}
		return acp.PermissionDecision{}, errors.New("permission request requires approval")
	}
}
