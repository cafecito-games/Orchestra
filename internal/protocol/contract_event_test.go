package protocol

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContractEvent(t *testing.T) {
	const sha = "1234567890abcdef1234567890abcdef12345678"
	for _, name := range ContractEventNames {
		t.Run(name, func(t *testing.T) {
			data := map[string]any{
				"event": name, "repository": "cafecito-games/uzir", "issue": 7575,
				"branch": "issue-7575", "breaking": false, "blocker": true,
				"affects": []string{"scriptsim", "server-pack:105"},
				"paths":   []string{"tests/fixtures/data.json"},
				"commit":  sha, "baseCommit": strings.Repeat("a", 40),
			}
			if name == "superseded" {
				data["replaces"] = strings.Repeat("b", 40)
			}
			blocks, err := NormalizeStructuredBlocks([]StructuredBlock{{Schema: "contract-event@1", Data: data}}, nil)
			require.NoError(t, err)
			require.Len(t, blocks, 1)
			event, err := ParseContractEvent(blocks[0])
			require.NoError(t, err)
			assert.Equal(t, 7575, event.Issue)
			assert.Equal(t, []string{"tests/fixtures/data.json"}, event.Paths)
			assert.True(t, event.Blocker)
			assert.Equal(t, "[contract-event@1 cafecito-games/uzir#7575 "+name+" commit="+sha+"]", FormatStructuredBlockSummary(blocks[0]))
		})
	}
	block := StructuredBlock{Schema: BlockSchemaContractEvent, Version: 1, Data: map[string]any{
		"repository": "Uzir", "issue": 7575, "event": "implementing",
	}}
	event, err := ParseContractEvent(block)
	require.NoError(t, err)
	assert.Nil(t, event.Paths)
	encoded, err := json.Marshal(event)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "paths")
	block.Data["paths"] = []string{}
	event, err = ParseContractEvent(block)
	require.NoError(t, err)
	assert.Equal(t, []string{}, event.Paths)
	encoded, err = json.Marshal(event)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"paths":[]`)
}

func TestContractEventRejectsInvalidMetadata(t *testing.T) {
	sha := strings.Repeat("a", 40)
	cases := []struct {
		name  string
		patch map[string]any
	}{
		{"missing repository", map[string]any{"repository": ""}},
		{"remote URL", map[string]any{"repository": "https://example.com/org/repo"}},
		{"local path", map[string]any{"repository": "../repo"}},
		{"issue", map[string]any{"issue": 0}},
		{"fractional", map[string]any{"issue": 1.5}},
		{"unknown event", map[string]any{"event": "done"}},
		{"extra field", map[string]any{"actor": "spoofed"}},
		{"missing merge commit", map[string]any{"event": "merged"}},
		{"missing integration commit", map[string]any{"event": "integration_ready"}},
		{"symbolic commit", map[string]any{"commit": "HEAD"}},
		{"short commit", map[string]any{"commit": "abc123"}},
		{"zero commit", map[string]any{"commit": strings.Repeat("0", 40)}},
		{"missing replacement", map[string]any{"event": "superseded", "commit": sha}},
		{"same replacement", map[string]any{"event": "superseded", "commit": sha, "replaces": strings.ToUpper(sha)}},
		{"missing commit to compare", map[string]any{"baseCommit": sha}},
		{"bad boolean", map[string]any{"breaking": "false"}},
		{"null", map[string]any{"paths": nil}},
		{"empty path", map[string]any{"paths": []string{""}}},
		{"escaping path", map[string]any{"paths": []string{"tools/../secret"}}},
		{"absolute path", map[string]any{"paths": []string{"/etc/passwd"}}},
		{"secret", map[string]any{"affects": []string{"configured-secret"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := map[string]any{"repository": "repo", "issue": 7575, "event": "implementing"}
			maps.Copy(data, tc.patch)
			_, err := NormalizeStructuredBlocks([]StructuredBlock{{Schema: "contract-event@1", Data: data}}, NewRedactor("configured-secret"))
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "configured-secret")
		})
	}
}
