package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
)

const (
	antigravityHookStdinMaxBytes    = 1024 * 1024
	antigravityHookResponseMaxBytes = 64 * 1024
	antigravityHookHTTPTimeout      = 1500 * time.Millisecond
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

	rawInput, readErr := io.ReadAll(io.LimitReader(standardInput, antigravityHookStdinMaxBytes+1))
	if readErr != nil || len(rawInput) == 0 || len(rawInput) > antigravityHookStdinMaxBytes {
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

	matches, findErr := localstate.FindAntigravityBridgesForHost(registryDirectory, hostPID)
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

func isValidLoopbackAddress(rawAddress string) bool {
	host, portText, err := net.SplitHostPort(strings.TrimSpace(rawAddress))
	if err != nil {
		return false
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func queryAntigravityBridgeCheckpoint(
	operationContext context.Context,
	record localstate.AntigravityBridgeRecord,
	hookRequest mcpbridge.AntigravityHookRequest,
) (string, bool) {
	var hookResponse mcpbridge.AntigravityHookResponse
	if !postToAntigravityBridge(operationContext, record, mcpbridge.AntigravityHookEndpointPath, hookRequest, &hookResponse) {
		return "", false
	}
	if hookResponse.BridgePID != record.BridgePID || hookResponse.HostPID != hookRequest.HostPID {
		return "", false
	}
	return hookResponse.Hint, true
}

// postToAntigravityBridge sends request to one endpoint of the bridge described
// by record and decodes a successful reply into response.
func postToAntigravityBridge(
	operationContext context.Context,
	record localstate.AntigravityBridgeRecord,
	endpointPath string,
	request any,
	response any,
) bool {
	if !isValidLoopbackAddress(record.Address) {
		return false
	}
	encodedRequest, err := json.Marshal(request)
	if err != nil {
		return false
	}

	callContext, cancel := context.WithTimeout(operationContext, antigravityHookHTTPTimeout)
	defer cancel()

	endpointURL := "http://" + strings.TrimSpace(record.Address) + endpointPath
	httpRequest, err := http.NewRequestWithContext(callContext, http.MethodPost, endpointURL, bytes.NewReader(encodedRequest))
	if err != nil {
		return false
	}
	httpRequest.Header.Set("Authorization", "Bearer "+record.Token)
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/json")

	// Never send loopback IPC requests or bearer tokens through environment proxies or redirects.
	httpClient := &http.Client{
		Timeout: antigravityHookHTTPTimeout,
		Transport: &http.Transport{
			Proxy:             nil,
			DisableKeepAlives: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	httpResponse, err := httpClient.Do(httpRequest)
	if err != nil {
		return false
	}
	defer httpResponse.Body.Close()
	if httpResponse.StatusCode != http.StatusOK {
		return false
	}

	responseBytes, readErr := io.ReadAll(io.LimitReader(httpResponse.Body, antigravityHookResponseMaxBytes+1))
	if readErr != nil || len(responseBytes) > antigravityHookResponseMaxBytes {
		return false
	}
	return json.Unmarshal(responseBytes, response) == nil
}

func writeAntigravityNoOp(output io.Writer) {
	_, _ = io.WriteString(output, "{}\n")
}
