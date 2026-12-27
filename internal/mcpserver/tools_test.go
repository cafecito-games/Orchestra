package mcpserver

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadMailToolAcceptsTheSentCursor(t *testing.T) {
	properties, isSchema := definitions["read_mail"].input["properties"].(schema)
	require.True(t, isSchema)
	assert.Contains(t, properties, "afterSentSequence")
}
