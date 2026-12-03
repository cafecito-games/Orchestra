package acp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizePlanEntriesTruncation(t *testing.T) {
	normalizerInstance := newNormalizer()
	entries := make([]map[string]any, 250)
	for index := range entries {
		content := "Plan step"
		entries[index] = map[string]any{
			"content":  content,
			"status":   "in_progress",
			"priority": "medium",
		}
	}
	rawUpdate, err := json.Marshal(map[string]any{
		"sessionUpdate": "plan",
		"entries":       entries,
	})
	require.NoError(t, err)

	events, err := normalizerInstance.sessionUpdate(rawUpdate)
	require.NoError(t, err)
	require.Len(t, events, 2)
	assert.Equal(t, "warning", events[0].Type)
	assert.Equal(t, warningPlanEntriesTruncated, events[0].Code)
	assert.Equal(t, "plan.updated", events[1].Type)
	assert.Len(t, events[1].Entries, eventPlanEntryLimit)
}

func TestNormalizeDiffTooLargeWarning(t *testing.T) {
	normalizerInstance := newNormalizer()
	oldContent := strings.Repeat("x", eventDiffBytes+1)
	newContent := "updated"

	rawUpdate, err := json.Marshal(map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "call-diff-1",
		"title":         "Update file",
		"content": []map[string]any{
			{
				"type":    "diff",
				"path":    "large_file.go",
				"oldText": oldContent,
				"newText": newContent,
			},
		},
	})
	require.NoError(t, err)

	events, err := normalizerInstance.sessionUpdate(rawUpdate)
	require.NoError(t, err)
	require.Len(t, events, 2)
	assert.Equal(t, "tool.call", events[0].Type)
	assert.Equal(t, "warning", events[1].Type)
	assert.Equal(t, WarningDiffTooLarge, events[1].Code)
}

func TestNormalizeToolCallCorrelationInputRetentionAndBounds(t *testing.T) {
	t.Run("completed and failed tool calls release retained rawInput and meta", func(t *testing.T) {
		normalizerInstance := newNormalizer()
		createUpdate, err := json.Marshal(map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-complete-1",
			"title":         "Run verification",
			"kind":          "execute",
			"status":        "in_progress",
			"rawInput":      map[string]any{"command": []string{"go", "test"}},
			"_meta":         map[string]any{"source": "codex"},
		})
		require.NoError(t, err)
		_, err = normalizerInstance.sessionUpdate(createUpdate)
		require.NoError(t, err)

		state := normalizerInstance.toolCalls["call-complete-1"]
		require.NotNil(t, state)
		assert.NotEmpty(t, state.rawInput)
		assert.NotEmpty(t, state.meta)

		completeUpdate, err := json.Marshal(map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-complete-1",
			"status":        "completed",
		})
		require.NoError(t, err)
		_, err = normalizerInstance.sessionUpdate(completeUpdate)
		require.NoError(t, err)

		assert.Nil(t, state.rawInput)
		assert.Nil(t, state.meta)
		assert.False(t, state.rawInputTruncated)
		assert.False(t, state.metaTruncated)

		failedUpdate, err := json.Marshal(map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-failed-1",
			"title":         "Failed call",
			"status":        "failed",
			"rawInput":      map[string]any{"command": []string{"false"}},
			"_meta":         map[string]any{"source": "codex"},
		})
		require.NoError(t, err)
		_, err = normalizerInstance.sessionUpdate(failedUpdate)
		require.NoError(t, err)

		failedState := normalizerInstance.toolCalls["call-failed-1"]
		require.NotNil(t, failedState)
		assert.Nil(t, failedState.rawInput)
		assert.Nil(t, failedState.meta)
	})

	t.Run("oversized rawInput and meta are not retained and mark truncated", func(t *testing.T) {
		normalizerInstance := newNormalizer()
		oversizedPayload := strings.Repeat("a", maximumToolCallCorrelationBytes+64)
		createUpdate, err := json.Marshal(map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-oversized-1",
			"title":         "Huge payload",
			"kind":          "execute",
			"status":        "pending",
			"rawInput":      map[string]any{"command": oversizedPayload},
			"_meta":         map[string]any{"blob": oversizedPayload},
		})
		require.NoError(t, err)
		_, err = normalizerInstance.sessionUpdate(createUpdate)
		require.NoError(t, err)

		state := normalizerInstance.toolCalls["call-oversized-1"]
		require.NotNil(t, state)
		assert.Nil(t, state.rawInput)
		assert.Nil(t, state.meta)
		assert.True(t, state.rawInputTruncated)
		assert.True(t, state.metaTruncated)
	})

	t.Run("retainToolCallInputs disabled retains no rawInput or meta", func(t *testing.T) {
		normalizerInstance := newNormalizer()
		normalizerInstance.retainToolCallInputs = false
		createUpdate, err := json.Marshal(map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-no-retain-1",
			"title":         "Manual policy call",
			"kind":          "execute",
			"status":        "in_progress",
			"rawInput":      map[string]any{"command": []string{"go", "test"}},
			"_meta":         map[string]any{"source": "codex"},
		})
		require.NoError(t, err)
		_, err = normalizerInstance.sessionUpdate(createUpdate)
		require.NoError(t, err)

		state := normalizerInstance.toolCalls["call-no-retain-1"]
		require.NotNil(t, state)
		assert.Nil(t, state.rawInput)
		assert.Nil(t, state.meta)
		assert.False(t, state.rawInputTruncated)
		assert.False(t, state.metaTruncated)
	})
}
