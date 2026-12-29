package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
)

type antigravityPreInvocationInput struct {
	HookEventName      string `json:"hookEventName"`
	ConversationID     string `json:"conversationId"`
	RootConversationID string `json:"rootConversationId"`
	InvocationNum      int    `json:"invocationNum"`
}

type antigravityPreInvocationResponse struct {
	InjectSteps         []antigravityInjectedStep `json:"injectSteps,omitempty"`
	TerminationBehavior string                    `json:"terminationBehavior"`
}

type antigravityInjectedStep struct {
	SystemMessage *antigravitySystemMessageStep `json:"systemMessage,omitempty"`
}

type antigravitySystemMessageStep struct {
	SystemMessage string `json:"systemMessage"`
}

func runMCPHook(
	operationContext context.Context,
	arguments []string,
	standardInput io.Reader,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if len(arguments) == 0 || hasHelpFlag(arguments[:1]) {
		fmt.Fprintln(standardOutput, "Usage: orchestra mcp hook <antigravity>")
		return 0
	}
	switch strings.ToLower(strings.TrimSpace(arguments[0])) {
	case "antigravity":
		return runAntigravityPreInvocationHook(
			operationContext,
			arguments[1:],
			standardInput,
			standardOutput,
			standardError,
			lookupEnvironment,
			localstate.ResolveHookHostPID,
		)
	default:
		fmt.Fprintf(standardError, "orchestra mcp hook: unknown target %q (expected antigravity)\n", arguments[0])
		return 2
	}
}

func runAntigravityPreInvocationHook(
	operationContext context.Context,
	arguments []string,
	standardInput io.Reader,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
	resolveHostPID func() int,
) int {
	flagSet := flag.NewFlagSet("orchestra mcp hook antigravity", flag.ContinueOnError)
	flagSet.SetOutput(standardError)
	hookDirectory := flagSet.String("hook-dir", "", "Override Antigravity bridge IPC registry directory")
	if err := flagSet.Parse(arguments); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		writeAntigravityNoOp(standardOutput)
		return 0
	}
	if flagSet.NArg() > 0 {
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	rawInput, readErr := io.ReadAll(io.LimitReader(standardInput, harnessInputMaxBytes+1))
	if readErr != nil || len(rawInput) == 0 || len(rawInput) > harnessInputMaxBytes {
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	var payload antigravityPreInvocationInput
	if json.Unmarshal(rawInput, &payload) != nil {
		writeAntigravityNoOp(standardOutput)
		return 0
	}
	eventName := strings.TrimSpace(payload.HookEventName)
	if eventName != "" && eventName != "PreInvocation" {
		writeAntigravityNoOp(standardOutput)
		return 0
	}
	conversationID := strings.TrimSpace(payload.ConversationID)
	rootConversationID := strings.TrimSpace(payload.RootConversationID)
	if conversationID == "" || rootConversationID == "" || conversationID != rootConversationID {
		// Subagents (conversationId != rootConversationId) and missing IDs fail closed.
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	if resolveHostPID == nil {
		resolveHostPID = localstate.ResolveHookHostPID
	}
	hostPID := resolveHostPID()
	if hostPID <= 0 {
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	registryDirectory := strings.TrimSpace(*hookDirectory)
	if registryDirectory == "" {
		registryDirectory = localstate.ResolveAntigravityBridgeRegistryDir(lookupEnvironment)
	}
	if registryDirectory == "" {
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	matches, findErr := localstate.FindBridgesForHost(registryDirectory, hostPID)
	if findErr != nil || len(matches) != 1 {
		// Missing bridge (0) or ambiguous match (>1) injects nothing.
		writeAntigravityNoOp(standardOutput)
		return 0
	}
	match := matches[0]

	hint, ok := queryAntigravityBridgeCheckpoint(operationContext, match, mcpbridge.AntigravityHookRequest{
		HostPID:            hostPID,
		ConversationID:     conversationID,
		RootConversationID: rootConversationID,
		Event:              "PreInvocation",
		InvocationNum:      payload.InvocationNum,
	})
	if !ok || strings.TrimSpace(hint) == "" {
		writeAntigravityNoOp(standardOutput)
		return 0
	}

	encoded, err := json.Marshal(antigravityPreInvocationResponse{
		InjectSteps: []antigravityInjectedStep{
			{
				SystemMessage: &antigravitySystemMessageStep{
					SystemMessage: hint,
				},
			},
		},
		TerminationBehavior: "",
	})
	if err != nil {
		writeAntigravityNoOp(standardOutput)
		return 0
	}
	_, _ = fmt.Fprintf(standardOutput, "%s\n", encoded)
	return 0
}

func queryAntigravityBridgeCheckpoint(
	operationContext context.Context,
	record localstate.BridgeRecord,
	hookRequest mcpbridge.AntigravityHookRequest,
) (string, bool) {
	var hookResponse mcpbridge.AntigravityHookResponse
	if !postToBridge(operationContext, record, mcpbridge.AntigravityHookEndpointPath, hookRequest, &hookResponse) {
		return "", false
	}
	if hookResponse.BridgePID != record.BridgePID || hookResponse.HostPID != hookRequest.HostPID {
		return "", false
	}
	return hookResponse.Hint, true
}

func writeAntigravityNoOp(output io.Writer) {
	_, _ = io.WriteString(output, "{}\n")
}
