package cli

import (
	"context"
	"slices"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// Channel, kind and label are handled by the hub. Apply the remaining
// predicates identically to history and live traffic, including NDJSON.
type lobbyFilter struct {
	from       cliStringSliceFlag
	search     string
	mentions   protocol.ParsedRoomMentions
	noPresence bool
	pinned     bool
}

func (filter lobbyFilter) active() bool {
	return filter.pinned || filter.noPresence || len(filter.from.values) > 0 ||
		filter.search != "" || len(filter.mentions.Tokens) > 0
}

func (filter lobbyFilter) matches(entry protocol.RoomMessage) bool {
	if filter.pinned && !entry.Pinned {
		return false
	}
	if filter.noPresence && entry.Kind == protocol.RoomMessageKindPresence {
		return false
	}
	if len(filter.from.values) > 0 {
		matched := false
		for _, name := range filter.from.values {
			name = strings.TrimPrefix(name, "@")
			if name != "" && (strings.EqualFold(name, entry.Author.Handle) ||
				strings.EqualFold(name, entry.Author.Kind) || strings.EqualFold(name, formatRoomAuthor(entry.Author))) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if len(filter.mentions.Tokens) > 0 {
		mentions, err := protocol.ParseRoomMentions(entry.Body, entry.Mentions)
		if err != nil || !matchesLobbyMention(filter.mentions, mentions) {
			return false
		}
	}
	return matchesLobbySearch(entry, filter.search)
}

// Match the same group handles and broadcasts as room wait --mentions.
func matchesLobbyMention(target, mentions protocol.ParsedRoomMentions) bool {
	if target.All {
		return mentions.All
	}
	if len(target.Channels) > 0 {
		return slices.Contains(mentions.Channels, target.Channels[0])
	}
	for _, handle := range mentions.Handles {
		if protocol.MatchesHandleMention(target.Handles[0], handle) {
			return true
		}
	}
	return mentions.All
}

func matchesLobbySearch(entry protocol.RoomMessage, search string) bool {
	if search == "" {
		return true
	}
	needle := strings.ToLower(search)
	for _, field := range []string{
		protocol.EffectiveRoomChannel(entry.Channel), entry.Kind, formatRoomAuthor(entry.Author),
		entry.Topic, strings.Join(entry.Mentions, " "), formatRoomMessageBody(entry, 0),
	} {
		if strings.Contains(strings.ToLower(field), needle) {
			return true
		}
	}
	return false
}

type lobbyFeed struct {
	connection operatorConnectionFlags
	options    roomReadRequestOptions
	filter     lobbyFilter
}

func (feed lobbyFeed) limit() int {
	if feed.options.Limit == 0 {
		return protocol.DefaultRoomReadLimit
	}
	return min(feed.options.Limit, protocol.MaximumRoomReadLimit)
}

// The API pages forward. Freeze the head on the first response so messages
// arriving during pagination appear exactly once in the subsequent poll.
func (feed lobbyFeed) read(ctx context.Context, latest bool, limit int) (orchestrator.ReadRoomResult, error) {
	options := feed.options
	if latest || feed.filter.active() {
		options.Limit = protocol.MaximumRoomReadLimit
	}
	result, err := fetchRoomMessages(ctx, feed.connection, protocol.LobbyThreadID, options)
	if err != nil {
		return result, err
	}
	if !latest && !feed.filter.active() {
		return result, nil
	}
	// In a busy lobby, try the last window first. Fall back to paging
	// retained rows (not sequence ranges) for sparse filters or cleanup gaps.
	if latest && result.HasMore && limit <= protocol.MaximumRoomReadLimit &&
		result.HeadSequence-result.ThroughSequence > protocol.MaximumRoomReadLimit {
		window := options
		window.AfterSequence = result.HeadSequence - protocol.MaximumRoomReadLimit
		recent, readErr := fetchRoomMessages(ctx, feed.connection, protocol.LobbyThreadID, window)
		if readErr != nil {
			return result, readErr
		}
		matches := slices.DeleteFunc(recent.Messages, func(entry protocol.RoomMessage) bool {
			return entry.Sequence > result.HeadSequence || !feed.filter.matches(entry)
		})
		if len(matches) >= limit {
			result.Messages = matches[len(matches)-limit:]
			result.ThroughSequence = result.HeadSequence
			result.HasMore = false
			return result, nil
		}
	}
	page := result
	result.Messages = nil
	for {
		for _, entry := range page.Messages {
			if entry.Sequence > result.HeadSequence || !feed.filter.matches(entry) {
				continue
			}
			result.Messages = append(result.Messages, entry)
			if !latest && len(result.Messages) == limit {
				result.ThroughSequence = entry.Sequence
				result.HasMore = entry.Sequence < result.HeadSequence
				return result, nil
			}
		}
		if len(result.Messages) > limit {
			result.Messages = slices.Delete(result.Messages, 0, len(result.Messages)-limit)
		}
		if !page.HasMore || page.ThroughSequence >= result.HeadSequence || page.ThroughSequence <= options.AfterSequence {
			result.ThroughSequence = result.HeadSequence
			result.HasMore = false
			return result, nil
		}
		options.AfterSequence = page.ThroughSequence
		page, err = fetchRoomMessages(ctx, feed.connection, protocol.LobbyThreadID, options)
		if err != nil {
			return result, err
		}
	}
}

type lobbyBatch struct {
	messages []protocol.RoomMessage
	replace  bool
}

func (feed lobbyFeed) follow(ctx context.Context, after int64, interactive bool, emit func(lobbyBatch) error) error {
	options := roomStreamOptions{
		ThreadID: protocol.LobbyThreadID, HasAfter: true, AfterSequence: after,
		Channel: feed.options.Channel, Kinds: feed.options.Kinds, Labels: feed.options.Labels,
	}
	// Kind-filtered waits omit thread events, including pin and cleanup
	// notifications. Apply kinds locally when the view can redraw history.
	if interactive {
		options.Kinds = nil
	}
	limit := feed.limit()
	return streamRoomActivity(ctx, feed.connection, options, func(result orchestrator.WaitRoomResult) error {
		matches := slices.DeleteFunc(result.Messages, func(entry protocol.RoomMessage) bool {
			return entry.Sequence <= after || (len(feed.options.Kinds) > 0 && !slices.Contains(feed.options.Kinds, entry.Kind)) ||
				!feed.filter.matches(entry)
		})
		limit = min(lobbyScrollback, limit+len(matches))
		if interactive && (result.CursorExpired || slices.ContainsFunc(result.Events, func(event protocol.TaskEventEntry) bool {
			return event.Type == "lobby.history_changed"
		})) {
			snapshot, err := feed.read(ctx, true, limit)
			if err != nil {
				return err
			}
			after = max(after, snapshot.ThroughSequence)
			return emit(lobbyBatch{messages: snapshot.Messages, replace: true})
		}
		if len(matches) > 0 {
			return emit(lobbyBatch{messages: matches})
		}
		return nil
	})
}

func (feed lobbyFeed) description() string {
	var parts []string
	if channel := feed.options.Channel; channel != "" && channel != protocol.AllRoomChannels {
		parts = append(parts, "#"+channel)
	}
	if len(feed.options.Kinds) > 0 {
		parts = append(parts, strings.Join(feed.options.Kinds, ", "))
	}
	if len(feed.options.Labels) > 0 {
		parts = append(parts, strings.Join(feed.options.Labels, ", "))
	}
	if len(feed.filter.from.values) > 0 {
		parts = append(parts, "from "+feed.filter.from.String())
	}
	if len(feed.filter.mentions.Tokens) > 0 {
		parts = append(parts, "mentions "+feed.filter.mentions.Tokens[0])
	}
	if feed.filter.search != "" {
		parts = append(parts, "“"+feed.filter.search+"”")
	}
	if feed.filter.pinned {
		parts = append(parts, "pinned")
	}
	if feed.filter.noPresence {
		parts = append(parts, "no presence")
	}
	return terminalLine(strings.Join(parts, "  ·  "))
}
