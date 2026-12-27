package protocol_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestAgentNamesPoolIsUniqueAndValid(t *testing.T) {
	names := protocol.AgentNames()
	require.GreaterOrEqual(t, len(names), 128, "pool must be large enough that a busy hub rarely exhausts it")

	seen := make(map[string]bool, len(names))
	for _, name := range names {
		normalized, ok := protocol.NormalizeMailHandle(name)
		assert.True(t, ok, "pool name %q must be a valid mail handle", name)
		assert.Equal(t, name, normalized, "pool name %q must already be normalized", name)
		assert.LessOrEqual(t, len(name), 12, "pool name %q must stay short enough to type", name)
		assert.False(t, seen[name], "pool name %q is duplicated", name)
		seen[name] = true
	}
}

func TestAgentNamesPoolAvoidsConfusableNames(t *testing.T) {
	// Two names that differ only by a vowel are hard to tell apart when an
	// operator is mentioning an agent from memory.
	skeletons := map[string]string{}
	for _, name := range protocol.AgentNames() {
		skeleton := make([]rune, 0, len(name))
		for _, character := range name {
			switch character {
			case 'a', 'e', 'i', 'o', 'u', 'y':
				continue
			}
			skeleton = append(skeleton, character)
		}
		key := string(skeleton)
		previous, exists := skeletons[key]
		assert.False(t, exists, "pool names %q and %q are confusable", previous, name)
		skeletons[key] = name
	}
}

func TestIsAgentPoolName(t *testing.T) {
	testCases := []struct {
		name     string
		handle   string
		expected bool
	}{
		{name: "plain pool name", handle: protocol.AgentNames()[0], expected: true},
		{name: "pool name with collision suffix", handle: protocol.AgentNames()[0] + "-2", expected: true},
		{name: "pool name with multi digit collision suffix", handle: protocol.AgentNames()[0] + "-17", expected: true},
		{name: "harness derived handle", handle: "codex1234", expected: false},
		{name: "operator chosen handle", handle: "auth-api", expected: false},
		{name: "pool name with non numeric suffix", handle: protocol.AgentNames()[0] + "-api", expected: false},
		{name: "empty handle", handle: "", expected: false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, protocol.IsAgentPoolName(testCase.handle))
		})
	}
}
