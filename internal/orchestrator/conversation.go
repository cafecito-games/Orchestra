package orchestrator

import (
	"regexp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

var conversationIDPattern = regexp.MustCompile(protocol.ConversationIDPattern)

func (service *Service) validateConversationID(id string) error {
	if id != "" && (!conversationIDPattern.MatchString(id) || service.redactor.ContainsSecret(id)) {
		return invalidRequest("conversationId must be an opaque conv- identifier")
	}
	return nil
}

// A conversation is a grouping key, never a grant or a pointer to a private
// record. Accept a well-formed key without looking up its origin. A public
// write must behave identically whether matching private mail exists or not.
func resolveConversationID(explicit, parent string) (string, error) {
	if parent != "" {
		if explicit != "" && explicit != parent {
			return "", invalidRequest("conversationId does not match the reply parent")
		}
		return parent, nil
	}
	if explicit != "" {
		return explicit, nil
	}
	return protocol.NewIdentifier("conv"), nil
}

func mailParticipant(message protocol.MailMessage, mailboxID string) bool {
	return mailboxID != "" && (message.FromMailboxID == mailboxID || message.ToMailboxID == mailboxID)
}
