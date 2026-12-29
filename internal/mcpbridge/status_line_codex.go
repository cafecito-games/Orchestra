package mcpbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	codexStatusLineURI      = "ui://orchestra/statusline"
	codexStatusLineMIMEType = "application/json"
	codexStatusLineStateKey = "com.openai/codex-statusline-state"
)

// codexStatusLineState is the part of the Codex thread snapshot the footer
// shows. Codex may omit any of these fields.
type codexStatusLineState struct {
	Thread struct {
		Agent struct {
			State string `json:"state"`
		} `json:"agent"`
		Model struct {
			DisplayName    string `json:"display_name"`
			ReasoningLevel string `json:"reasoning_level"`
		} `json:"model"`
		Usage struct {
			Context struct {
				UsedPercentage *float64 `json:"used_percentage"`
			} `json:"context"`
		} `json:"usage"`
	} `json:"thread"`
}

type codexUIElement struct {
	Type     string         `json:"type"`
	Props    map[string]any `json:"props,omitempty"`
	Children []any          `json:"children"`
}

func codexText(text string, color string) codexUIElement {
	return codexUIElement{Type: "text", Props: map[string]any{"color": color}, Children: []any{text}}
}

// renderCodexStatusLine restates the basics of the built-in Codex footer,
// because a custom provider replaces that footer.
func renderCodexStatusLine(state codexStatusLineState, snapshot SessionStatusSnapshot) codexUIElement {
	fields := []any{}
	thread := state.Thread
	if model := strings.TrimSpace(thread.Model.DisplayName + " " + thread.Model.ReasoningLevel); model != "" {
		fields = append(fields, codexText(model, "status-model"))
	}
	if used := thread.Usage.Context.UsedPercentage; used != nil {
		fields = append(fields, codexText(fmt.Sprintf("%.0f%% context used", *used), "status-usage"))
	}
	if thread.Agent.State != "" {
		fields = append(fields, codexText(thread.Agent.State, "status-state"))
	}
	if text := snapshot.Text(); text != "" {
		fields = append(fields, codexText(text, "status-thread"))
	}
	return codexUIElement{
		Type:     "row",
		Props:    map[string]any{"gap": 2, "rowGap": 0, "wrap": "wrap"},
		Children: fields,
	}
}

func (bridge *Bridge) readCodexStatusLine(operationContext context.Context, request *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	var state codexStatusLineState
	if request != nil && request.Params != nil {
		// An unreadable snapshot only costs the Codex fields.
		if encoded, err := json.Marshal(request.Params.Meta[codexStatusLineStateKey]); err == nil {
			if json.Unmarshal(encoded, &state) != nil {
				state = codexStatusLineState{}
			}
		}
	}
	encoded, err := json.Marshal(renderCodexStatusLine(state, bridge.sessionStatusSnapshot(operationContext)))
	if err != nil {
		return nil, err
	}
	return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{
		URI:      codexStatusLineURI,
		MIMEType: codexStatusLineMIMEType,
		Text:     string(encoded),
	}}}, nil
}
