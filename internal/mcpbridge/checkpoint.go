package mcpbridge

import (
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// appendCheckpointHint emits a single bounded text item alongside the original
// result. The highest unread sequences distinguish arrivals even if the total
// count stays constant or a previous page of older mail remains unread.
func (bridge *Bridge) appendCheckpointHint(content []mcp.Content, checkpoint protocol.InboxCheckpoint) []mcp.Content {
	if checkpoint.MailboxID == "" {
		return content
	}
	bridge.mailMutex.Lock()
	defer bridge.mailMutex.Unlock()
	if bridge.mailbox == nil || bridge.mailbox.ID != checkpoint.MailboxID {
		return content
	}
	if bridge.lastHint.MailboxID != checkpoint.MailboxID {
		bridge.lastHint = protocol.InboxCheckpoint{MailboxID: checkpoint.MailboxID}
	}
	var hints []string
	if checkpoint.MailSequence > bridge.lastHint.MailSequence {
		hint := fmt.Sprintf(`Unread mail: %d. Use read_mail({"unreadOnly":true}).`, checkpoint.MailCount)
		if checkpoint.MailCount > 1 {
			hint += fmt.Sprintf(` Repeat while hasMore. To jump to the latest, include "afterSequence":%d.`, checkpoint.MailSequence-1)
		}
		hints = append(hints, hint)
		bridge.lastHint.MailSequence = checkpoint.MailSequence
	}
	if checkpoint.LobbySequence > bridge.lastHint.LobbySequence {
		hints = append(hints, fmt.Sprintf(`Lobby mentions/questions: %d. Use read_room({"threadId":"lobby","channel":"*","afterSequence":%d,"limit":%d}) through #%d.`,
			checkpoint.LobbyCount, checkpoint.FirstLobbySequence-1, min(10, checkpoint.LobbyCount), checkpoint.LobbySequence))
		bridge.lastHint.LobbySequence = checkpoint.LobbySequence
	}
	if len(hints) == 0 {
		return content
	}
	return append(content, &mcp.TextContent{Text: "[Orchestra] " + strings.Join(hints, " ")})
}
