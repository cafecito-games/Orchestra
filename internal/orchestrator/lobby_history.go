package orchestrator

import (
	"slices"
	"sort"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func (input ReadRoomInput) validateHistory(threadID string) error {
	if !input.Latest {
		if input.BeforeSequence != nil || input.Search != "" || input.Pinned {
			return invalidRequest("beforeSequence, search and pinned require latest: true")
		}
		return nil
	}
	if !protocol.IsLobbyThreadID(threadID) {
		return invalidRequest("latest is only available in the lobby")
	}
	if input.AfterSequenceSpecified || input.AfterSequence != 0 {
		return invalidRequest("latest cannot be combined with afterSequence")
	}
	if input.BeforeSequence != nil && *input.BeforeSequence <= 0 {
		return invalidRequest("beforeSequence must be positive")
	}
	if input.Search != "" && (strings.TrimSpace(input.Search) == "" || !protocol.IsBoundedString(input.Search, protocol.LobbySearchMaximumBytes)) {
		return invalidRequest("search must be a non-blank string of at most 256 bytes")
	}
	return nil
}

// Both directions use the same presence, kind and label rules.
func (input ReadRoomInput) matchesRoomFilters(entry protocol.RoomMessage, includePresence bool, labelFilters []protocol.LabelFilter) bool {
	return (input.ConversationID == "" || input.ConversationID == entry.ConversationID) &&
		(includePresence || entry.Kind != protocol.RoomMessageKindPresence) &&
		(len(input.Kinds) == 0 || slices.Contains(input.Kinds, entry.Kind)) &&
		protocol.MatchesLabelFilters(entry.Labels, labelFilters)
}

func matchesLobbyText(entry protocol.RoomMessage, needle string) bool {
	if needle == "" {
		return true
	}
	for _, field := range []string{entry.Topic, entry.Body, protocol.EffectiveRoomChannel(entry.Channel), entry.Kind, formatRoomAuthorLabel(entry.Author), strings.Join(entry.Mentions, " ")} {
		if strings.Contains(strings.ToLower(field), needle) {
			return true
		}
	}
	for _, block := range entry.Blocks {
		if strings.Contains(strings.ToLower(protocol.FormatStructuredBlockSummary(block)), needle) {
			return true
		}
	}
	return false
}

// Preview retained entries newest-first, then display the selected window in
// chronological order. Sequence numbers can have gaps after Lobby cleanup.
func (input ReadRoomInput) latestLobbyPage(
	caller CallerIdentity, mailbox *protocol.AgentMailbox, head protocol.ThreadRoomHead,
	messages []protocol.RoomMessage, channel string, labelFilters []protocol.LabelFilter, limit int,
) ReadRoomResult {
	result := ReadRoomResult{
		ThreadID: protocol.LobbyThreadID, Room: head, Channel: channel, HeadSequence: head.HeadSequence,
		Messages: make([]protocol.RoomMessage, 0, min(limit, len(messages))),
	}
	var channels []string
	if mailbox != nil {
		channels = mailbox.Channels
		result.LastReadSequence = mailbox.LobbyReadSequence
		result.ThroughSequence = mailbox.LobbyReadSequence
	}
	if input.BeforeSequence != nil {
		end := sort.Search(len(messages), func(i int) bool { return messages[i].Sequence >= *input.BeforeSequence })
		messages = messages[:end]
	}
	includePresence := caller.Kind == "operator" || slices.Contains(input.Kinds, protocol.RoomMessageKindPresence)
	needle := strings.ToLower(strings.TrimSpace(input.Search))
	for _, entry := range slices.Backward(messages) {
		if !roomEntryMatchesReadChannel(entry, channel, mailbox != nil, channels) ||
			!protocol.ScopeAllowsRoomChannel(caller.Scope, entry.Channel) ||
			!input.matchesRoomFilters(entry, includePresence, labelFilters) ||
			input.Pinned && !entry.Pinned || !matchesLobbyText(entry, needle) {
			continue
		}
		if len(result.Messages) == limit {
			result.HasMore = true
			result.NextBeforeSequence = result.Messages[limit-1].Sequence
			break
		}
		result.Messages = append(result.Messages, entry)
	}
	slices.Reverse(result.Messages)
	return result
}
