package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// A stdio process owns its watches. They do not become mailbox metadata or
// modify the user's channel subscriptions or normal lobby read cursor.
type contractStream struct {
	mu        sync.Mutex
	mailboxID string
	watches   []protocol.ContractWatch
	through   int64
}

func (stream *contractStream) rebindMailbox(mailboxID string) {
	if stream == nil || mailboxID == "" {
		return
	}
	stream.mu.Lock()
	if stream.mailboxID != "" {
		stream.mailboxID = mailboxID
	}
	stream.mu.Unlock()
}

func (stream *contractStream) edit(raw json.RawMessage) error {
	var input struct {
		Action string `json:"action"`
		protocol.ContractWatch
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil {
		return invalidRequest("invalid watch_contract arguments")
	}
	existing := slices.IndexFunc(stream.watches, func(watch protocol.ContractWatch) bool { return input.ID != "" && input.ID == watch.ID })
	switch input.Action {
	case "list":
		return nil
	case "remove":
		if existing < 0 {
			return notFound("no temporary watch with that ID")
		}
		stream.watches = slices.Delete(stream.watches, existing, existing+1)
	case "add":
		if input.ID == "" {
			return invalidRequest("temporary watch ID required")
		}
		proposed := slices.Clone(stream.watches)
		if existing >= 0 {
			proposed[existing] = input.ContractWatch
		} else {
			proposed = append(proposed, input.ContractWatch)
		}
		if err := protocol.ValidateContractWatches(proposed); err != nil {
			return invalidRequest(err.Error())
		}
		stream.watches = proposed
	default:
		return invalidRequest("expected add, list or remove")
	}
	return nil
}

// Collect in lobby sequence order, including on reconnect and when concurrent
// post callbacks run out of order. Serialize delivery with cursor changes.
func (service *Service) sendContractUpdate(ctx context.Context, session *orchestratorClientSession, request protocol.OrchestratorClientMessage, response protocol.OrchestratorServerMessage) error {
	stream := &session.contracts
	stream.mu.Lock()
	defer stream.mu.Unlock()
	live := response.Type == "contract.update"
	if live && len(stream.watches) == 0 {
		return nil
	}

	update := protocol.ContractUpdate{}
	err := service.store.Read(func(state *store.State) error {
		if request.Type == "register" {
			if response.Mailbox == nil || request.ContractWatches == nil {
				return nil
			}
			stream.mailboxID = response.Mailbox.ID
			if err := protocol.ValidateContractWatches(request.ContractWatches.Subscriptions); err != nil {
				return invalidRequest(err.Error())
			}
			stream.watches = request.ContractWatches.Subscriptions
			if stream.watches == nil {
				stream.watches = []protocol.ContractWatch{}
			}
			stream.through = state.RoomHeads[protocol.LobbyThreadID].HeadSequence
			if after := request.ContractWatches.AfterSequence; after != nil && *after >= 0 {
				stream.through = min(*after, stream.through)
			}
		}
		mailbox, ok := state.Mailboxes[stream.mailboxID]
		if !ok || mailbox.Kind != "mcp-session" || mailbox.Status != "online" || mailbox.SessionID != session.sessionID ||
			mailbox.ClientID != session.currentClientID() || !sessionCanReadInState(state, session, service.now()) ||
			!protocol.ScopeAllowsThread(session.scope, protocol.LobbyThreadID) {
			return forbiddenError("contract watches require lobby read access")
		}
		initialCount := len(stream.watches)
		if initialCount > 0 {
			stream.collect(state, session.scope, mailbox, &update, request.Type == "register")
		}
		stream.through = state.RoomHeads[protocol.LobbyThreadID].HeadSequence
		update.ThroughSequence = stream.through
		if initialCount != len(stream.watches) {
			update.Watches = &stream.watches
		}
		if request.Type == "tool.call" {
			if err := stream.edit(request.Arguments); err != nil {
				return err
			}
			update.Watches = &stream.watches
			response.Result, _ = json.Marshal(map[string]any{"subscriptions": stream.watches})
		}
		return nil
	})
	if err != nil {
		if live {
			return nil
		}
		response.Error = toHubRPCError(err)
	}
	if live && len(update.Notices) == 0 && update.Watches == nil {
		return nil
	}
	if !service.isCurrentOrchestratorSession(session) {
		return nil
	}
	if request.IncludeCheckpoint && request.Type == "tool.call" && response.Error == nil {
		response.Checkpoint = service.inboxCheckpoint(session)
	}
	response.ContractUpdate = &update
	return session.send(ctx, response)
}

// On work start, show the producer which online peers have inherited a
// dependency on the repository. Never expose temporary watches or the filters.
func (service *Service) pushContractUpdates(caller CallerIdentity, message protocol.RoomMessage) []string {
	var starts []protocol.ContractEvent
	if (caller.Kind == "orchestrator-client" || caller.Kind == "run") && protocol.ScopeAllowsOperation(caller.Scope, protocol.AccessOpRead) {
		for _, block := range message.Blocks {
			if event, err := protocol.ParseContractEvent(block); err == nil && event.Event == "implementing" {
				starts = append(starts, event)
			}
		}
	}
	service.clientsMutex.RLock()
	sessions := slices.Collect(maps.Values(service.clients))
	service.clientsMutex.RUnlock()
	var consumers []string
	for _, session := range sessions {
		if len(starts) > 0 && session.sessionID != caller.SessionID {
			if address := service.interestedConsumer(session, message, starts); address != "" {
				consumers = append(consumers, address)
			}
		}
		_ = service.sendContractUpdate(context.Background(), session, protocol.OrchestratorClientMessage{}, protocol.OrchestratorServerMessage{Type: "contract.update", At: service.nowUTC()})
	}
	slices.Sort(consumers)
	return consumers[:min(8, len(consumers))]
}

func (service *Service) interestedConsumer(session *orchestratorClientSession, message protocol.RoomMessage, starts []protocol.ContractEvent) string {
	stream := &session.contracts
	stream.mu.Lock()
	defer stream.mu.Unlock()
	for _, watch := range stream.watches {
		if watch.ID != "" || !slices.ContainsFunc(starts, func(event protocol.ContractEvent) bool {
			return strings.EqualFold(watch.Repository, event.Repository) && (watch.Issue == 0 || watch.Issue == event.Issue)
		}) {
			continue
		}
		var address string
		_ = service.store.Read(func(state *store.State) error {
			mailbox := state.Mailboxes[stream.mailboxID]
			if mailbox.Status == "online" && mailbox.SessionID == session.sessionID && mailbox.ClientID == session.currentClientID() &&
				sessionCanReadLobbyChannelInState(state, session, message.Channel, service.now()) {
				address = mailbox.Address
			}
			return nil
		})
		return address
	}
	return ""
}

// Bound reconnect work independently of room retention. Explicitly report a
// truncated replay instead of claiming complete coverage.
const contractReplayLimit = 512

func (stream *contractStream) collect(state *store.State, scope *protocol.AccessGrantScope, mailbox protocol.AgentMailbox, update *protocol.ContractUpdate, reconnect bool) {
	messages := state.RoomMessages[protocol.LobbyThreadID]
	start := sort.Search(len(messages), func(i int) bool { return messages[i].Sequence > stream.through })
	if reconnect && len(messages)-start > contractReplayLimit {
		start = len(messages) - contractReplayLimit
		update.Notices = append(update.Notices, protocol.ContractNotice{Summary: "Dependency replay limited to the latest 512 lobby entries. Review earlier history with read_room."})
	}
	handles := lobbyCandidateHandlesForMailbox(state, mailbox)
	for _, message := range messages[start:] {
		if message.Kind != "contract" || !protocol.ScopeAllowsRoomChannel(scope, message.Channel) ||
			isLobbyMessageAuthoredByMailbox(state, message, mailbox, handles) {
			continue
		}
		for _, block := range message.Blocks {
			event, err := protocol.ParseContractEvent(block)
			if err != nil {
				continue
			}
			notice, matched := stream.match(event, message)
			if matched {
				if len(update.Notices) == protocol.MaxContractNotices {
					update.Notices = slices.Delete(update.Notices, 0, 1)
				}
				update.Notices = append(update.Notices, notice)
			}
		}
	}
}

func (stream *contractStream) match(event protocol.ContractEvent, message protocol.RoomMessage) (protocol.ContractNotice, bool) {
	var matched, watched, changed bool
	// A single event may match several overlapping watches. Report one notice
	// and expire every matching untilMerged watch, even if merged is not selected.
	stream.watches = slices.DeleteFunc(stream.watches, func(watch protocol.ContractWatch) bool {
		if !strings.EqualFold(watch.Repository, event.Repository) || watch.Issue != 0 && watch.Issue != event.Issue {
			return false
		}
		if slices.Contains(watch.Events, event.Event) {
			hit := matchesContractPath(watch.Paths, event.Paths)
			watched = watched || len(watch.Paths) > 0
			changed = changed || hit
			// Paths constrain API change announcements. Readiness, CI status
			// and merge pins remain useful even on a fixtures-only follow-up.
			matched = matched || event.Event != "contract_changed" || len(watch.Paths) == 0 || hit ||
				event.Paths == nil && (event.Breaking || event.Blocker)
		}
		return watch.UntilMerged && event.Event == "merged"
	})
	if !matched {
		return protocol.ContractNotice{}, false
	}
	summary := fmt.Sprintf("lobby #%d (%s) %s#%d %s", message.Sequence, protocol.EffectiveRoomChannel(message.Channel), event.Repository, event.Issue, event.Event)
	if event.Commit != "" {
		summary += " " + event.Commit
	}
	if handle, ok := protocol.NormalizeMailHandle(message.Author.Handle); ok {
		summary += " from @" + handle
	}
	if event.Breaking {
		summary += " [breaking]"
	}
	if event.Blocker {
		summary += " [blocker]"
	}
	if watched {
		switch {
		case event.Paths == nil:
			summary += " · path impact unknown"
		case changed:
			summary += " · watched paths changed"
		default:
			summary += " · no watched paths changed"
		}
	}
	if len(event.Affects) > 0 {
		summary += " · " + protocol.TruncateUTF8Head(strings.Join(event.Affects, ", "), 120)
	}
	return protocol.ContractNotice{Summary: summary, Urgent: (event.Breaking || event.Blocker) && (message.Wake == nil || *message.Wake)}, true
}

func matchesContractPath(patterns, paths []string) bool {
	for _, pattern := range patterns {
		dir, prefix := strings.CutSuffix(pattern, "/**")
		for _, path := range paths {
			if prefix && strings.HasPrefix(path, dir+"/") || !prefix && pattern == path {
				return true
			}
		}
	}
	return false
}
