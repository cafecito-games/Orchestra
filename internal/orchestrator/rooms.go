package orchestrator

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

type ReadRoomInput struct {
	ConversationID         string   `json:"conversationId,omitempty"`
	ThreadID               string   `json:"threadId,omitempty"`
	Channel                string   `json:"channel,omitempty"`
	AfterSequence          int64    `json:"afterSequence,omitempty"`
	AfterSequenceSpecified bool     `json:"-"`
	Kinds                  []string `json:"kinds,omitempty"`
	Labels                 []string `json:"labels,omitempty"`
	Limit                  int      `json:"limit,omitempty"`

	Latest         bool   `json:"latest,omitempty"`
	BeforeSequence *int64 `json:"beforeSequence,omitempty"`
	Search         string `json:"search,omitempty"`
	Pinned         bool   `json:"pinned,omitempty"`
}

func (input *ReadRoomInput) UnmarshalJSON(data []byte) error {
	type readRoomInputAlias ReadRoomInput
	var decoded struct {
		readRoomInputAlias
		AfterSequence *int64 `json:"afterSequence"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*input = ReadRoomInput(decoded.readRoomInputAlias)
	if decoded.AfterSequence != nil {
		input.AfterSequence = *decoded.AfterSequence
		input.AfterSequenceSpecified = true
	}
	return nil
}

type ReadRoomResult struct {
	ThreadID         string                  `json:"threadId"`
	Channel          string                  `json:"channel,omitempty"`
	Room             protocol.ThreadRoomHead `json:"room"`
	Path             string                  `json:"path,omitempty"`
	Messages         []protocol.RoomMessage  `json:"messages"`
	HeadSequence     int64                   `json:"headSequence"`
	LastReadSequence int64                   `json:"lastReadSequence"`
	RequiredSequence int64                   `json:"requiredSequence"`
	UnreadNudge      bool                    `json:"unreadNudge"`
	ThroughSequence  int64                   `json:"throughSequence"`
	HasMore          bool                    `json:"hasMore"`

	NextBeforeSequence int64 `json:"nextBeforeSequence,omitempty"`
}

type PostRoomMessageInput struct {
	ConversationID          string                     `json:"conversationId,omitempty"`
	ThreadID                string                     `json:"threadId,omitempty"`
	IdempotencyKey          string                     `json:"idempotencyKey"`
	Channel                 string                     `json:"channel,omitempty"`
	Kind                    string                     `json:"kind"`
	Topic                   string                     `json:"topic,omitempty"`
	Body                    string                     `json:"body"`
	Blocks                  []protocol.StructuredBlock `json:"blocks,omitempty"`
	Labels                  map[string]string          `json:"labels,omitempty"`
	ExpectedHeadSequence    *int64                     `json:"expectedHeadSequence,omitempty"`
	ExpectedChannelSequence *int64                     `json:"expectedChannelSequence,omitempty"`
	Mentions                []string                   `json:"mentions,omitempty"`
	SourceLeaseID           string                     `json:"sourceLeaseId,omitempty"`
	Wake                    *bool                      `json:"wake,omitempty"`
	ReplyToSequence         *int64                     `json:"replyToSequence,omitempty"`
	SupersedesSequence      *int64                     `json:"supersedesSequence,omitempty"`
	ArtifactIDs             []string                   `json:"artifactIds,omitempty"`
	Nudge                   bool                       `json:"nudge,omitempty"`
	NudgeTaskIDs            []string                   `json:"nudgeTaskIds,omitempty"`
}

const maximumNotifiedMailboxes = 8

type NotifiedMailbox struct {
	Address      string                `json:"address"`
	DeliveryMode protocol.DeliveryMode `json:"deliveryMode"`
}

type PostRoomMessageResult struct {
	InterestedConsumers    []string                `json:"interestedConsumers,omitempty"`
	ThreadID               string                  `json:"threadId"`
	Room                   protocol.ThreadRoomHead `json:"room"`
	Message                protocol.RoomMessage    `json:"message"`
	NudgedTaskIDs          []string                `json:"nudgedTaskIds"`
	WokenInstanceIDs       []string                `json:"wokenInstanceIds,omitempty"`
	WakeTaskIDs            []string                `json:"wakeTaskIds,omitempty"`
	NotifiedMailboxes      []NotifiedMailbox       `json:"notifiedMailboxes,omitempty"`
	NotifiedMailboxesTotal int                     `json:"notifiedMailboxesTotal,omitempty"`
	Replayed               bool                    `json:"replayed"`
}

type NudgeRoomInput struct {
	ThreadID       string   `json:"threadId"`
	IdempotencyKey string   `json:"idempotencyKey"`
	TaskIDs        []string `json:"taskIds,omitempty"`
}

type NudgeRoomResult struct {
	ThreadID         string                  `json:"threadId"`
	Room             protocol.ThreadRoomHead `json:"room"`
	RequiredSequence int64                   `json:"requiredSequence"`
	NudgedTaskIDs    []string                `json:"nudgedTaskIds"`
	Replayed         bool                    `json:"replayed"`
}

func (service *Service) ReadRoom(caller CallerIdentity, input ReadRoomInput) (ReadRoomResult, error) {
	threadID := strings.TrimSpace(input.ThreadID)
	if caller.Kind == "run" {
		if caller.RunID == "" || caller.ThreadID == "" {
			return ReadRoomResult{}, forbiddenError("read_room requires an active worker run")
		}
		if threadID == "" {
			threadID = caller.ThreadID
		} else if threadID != caller.ThreadID {
			if !protocol.IsLobbyThreadID(threadID) {
				return ReadRoomResult{}, forbiddenError("worker run cannot read another thread's room")
			}
			isResident, residentErr := service.isResidentInstanceCaller(caller)
			if residentErr != nil {
				return ReadRoomResult{}, residentErr
			}
			if !isResident {
				return ReadRoomResult{}, forbiddenError("worker run cannot read another thread's room")
			}
		}
	} else if !protocol.IsIdentifier(threadID) {
		return ReadRoomResult{}, invalidRequest("threadId is required")
	}

	if err := requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
		return ReadRoomResult{}, err
	}
	if err := requireScopeThread(caller, threadID); err != nil {
		return ReadRoomResult{}, err
	}
	if input.ConversationID != "" && !protocol.IsLobbyThreadID(threadID) {
		return ReadRoomResult{}, invalidRequest("conversationId is only supported in the lobby")
	}
	if err := service.validateConversationID(input.ConversationID); err != nil {
		return ReadRoomResult{}, err
	}
	readChannel, channelErr := protocol.NormalizeRoomReadChannel(input.Channel)
	if channelErr != nil {
		return ReadRoomResult{}, invalidRequest(channelErr.Error())
	}
	if readChannel != "" && readChannel != protocol.AllRoomChannels {
		if err := requireScopeRoomChannel(caller, readChannel); err != nil {
			return ReadRoomResult{}, err
		}
	}
	if err := input.validateHistory(threadID); err != nil {
		return ReadRoomResult{}, err
	}
	if input.AfterSequence < 0 {
		return ReadRoomResult{}, invalidRequest("afterSequence must be greater than or equal to 0")
	}
	for _, kind := range input.Kinds {
		if !slices.Contains(protocol.RoomMessageKinds, kind) {
			return ReadRoomResult{}, invalidRequest(fmt.Sprintf("unknown room message kind %q", kind))
		}
	}
	labelFilters, labelFilterErr := protocol.ParseLabelFilters(input.Labels)
	if labelFilterErr != nil {
		return ReadRoomResult{}, invalidRequest(labelFilterErr.Error())
	}
	if input.Limit < 0 {
		return ReadRoomResult{}, invalidRequest("limit must be positive")
	}
	limit := input.Limit
	if limit == 0 {
		limit = protocol.DefaultRoomReadLimit
		if input.Latest {
			limit = protocol.DefaultLobbyHistoryLimit
		}
	}
	if limit > protocol.MaximumRoomReadLimit {
		limit = protocol.MaximumRoomReadLimit
	}

	if protocol.IsLobbyThreadID(threadID) && !caller.Observer && (caller.Kind == "orchestrator-client" || caller.Kind == "run") {
		return service.readLobbyRoomForMember(caller, input, readChannel, labelFilters, limit)
	}

	var result ReadRoomResult
	shouldAdvanceTask := false
	shouldAdvanceInstance := false
	shouldAdvanceAttachment := false
	var targetTaskSequence int64
	var targetInstanceSequence int64
	var targetAttachmentSequence int64

	err := service.store.Read(func(state *store.State) error {
		if caller.Kind == "run" && threadID != caller.ThreadID && !isResidentInstanceCallerInState(state, caller) {
			return forbiddenError("worker run cannot read another thread's room")
		}
		thread, exists := state.Threads[threadID]
		if !exists {
			return notFound(fmt.Sprintf("thread %s does not exist", threadID))
		}
		head, hasHead := state.RoomHeads[threadID]
		if !hasHead {
			head = protocol.ThreadRoomHead{
				ThreadID:      threadID,
				DirectoryName: protocol.RoomDirectoryName(threadID, thread.CreatedAt),
				HeadSequence:  0,
				CreatedAt:     thread.CreatedAt,
				UpdatedAt:     thread.UpdatedAt,
			}
		}

		var callerSubscriptions []string
		if caller.Kind == "run" {
			instanceID := resolveCallerInstanceID(state, caller)
			if instance, hasInstance := state.Instances[instanceID]; hasInstance {
				callerSubscriptions = instance.RoomChannels
			}
		}

		allMessages := state.RoomMessages[threadID]
		if input.Latest {
			result = input.latestLobbyPage(caller, nil, head, allMessages, readChannel, labelFilters, limit)
			return nil
		}
		filtered := make([]protocol.RoomMessage, 0, min(limit, len(allMessages)))
		throughSequence := min(input.AfterSequence, head.HeadSequence)
		hasMore := false

		includePresence := caller.Kind == "operator" || slices.Contains(input.Kinds, protocol.RoomMessageKindPresence)
		for _, entry := range allMessages {
			if entry.Sequence <= input.AfterSequence {
				continue
			}
			if !roomEntryMatchesReadChannel(entry, readChannel, caller.Kind == "run", callerSubscriptions) {
				throughSequence = entry.Sequence
				continue
			}
			if !protocol.ScopeAllowsRoomChannel(caller.Scope, entry.Channel) {
				throughSequence = entry.Sequence
				continue
			}
			if !input.matchesRoomFilters(entry, includePresence, labelFilters) {
				throughSequence = entry.Sequence
				continue
			}
			if len(filtered) >= limit {
				hasMore = true
				break
			}
			throughSequence = entry.Sequence
			filtered = append(filtered, entry)
		}
		if !hasMore && head.HeadSequence > throughSequence && input.AfterSequence <= head.HeadSequence {
			throughSequence = head.HeadSequence
		}

		includesMain := readChannel == "" || readChannel == protocol.DefaultRoomChannel || readChannel == protocol.AllRoomChannels

		result.ThreadID = threadID
		result.Channel = readChannel
		result.Room = head
		result.Messages = filtered
		result.HeadSequence = head.HeadSequence
		result.ThroughSequence = throughSequence
		result.HasMore = hasMore

		if caller.Kind == "run" {
			if caller.TaskID != "" {
				if task, taskExists := state.Tasks[caller.TaskID]; taskExists && task.ThreadID == threadID {
					lastRead := task.LastReadRoomSequence
					skippedMain := !includesMain && hasMainRoomMessageBetween(allMessages, lastRead, throughSequence)
					canAdvance := !skippedMain && (input.AfterSequence <= lastRead || task.RequiredRoomSequence <= lastRead)
					if canAdvance && throughSequence > lastRead {
						lastRead = throughSequence
						targetTaskSequence = throughSequence
						shouldAdvanceTask = true
					}
					result.LastReadSequence = lastRead
					result.RequiredSequence = task.RequiredRoomSequence
					result.UnreadNudge = task.RequiredRoomSequence > lastRead
				}
			}
			instanceID := resolveCallerInstanceID(state, caller)
			if instance, instanceExists := state.Instances[instanceID]; instanceExists && instance.ThreadID == threadID {
				skippedSubscribed := readChannel != "" && readChannel != protocol.AllRoomChannels &&
					hasOtherSubscribedChannelRoomMessageBetween(
						allMessages,
						readChannel,
						instance.RoomChannels,
						instance.LastReadRoomSequence,
						throughSequence,
					)
				if !skippedSubscribed && len(input.Kinds) == 0 &&
					input.AfterSequence <= instance.LastReadRoomSequence &&
					throughSequence > instance.LastReadRoomSequence {
					targetInstanceSequence = throughSequence
					shouldAdvanceInstance = true
				}
				if caller.TaskID == "" {
					lastRead := instance.LastReadRoomSequence
					if shouldAdvanceInstance {
						lastRead = targetInstanceSequence
					}
					result.LastReadSequence = lastRead
				}
			}
		} else if !caller.Observer && caller.ClientID != "" {
			if attachment, attached := state.ActiveAttachmentForThread(threadID); attached && attachment.ClientID == caller.ClientID {
				skippedUnread := readChannel != "" && readChannel != protocol.AllRoomChannels &&
					hasOtherChannelRoomMessageBetween(allMessages, readChannel, attachment.LastReadRoomSequence, throughSequence)
				if !skippedUnread && len(input.Kinds) == 0 &&
					input.AfterSequence <= attachment.LastReadRoomSequence &&
					throughSequence > attachment.LastReadRoomSequence {
					targetAttachmentSequence = throughSequence
					shouldAdvanceAttachment = true
				}
				lastRead := attachment.LastReadRoomSequence
				if shouldAdvanceAttachment {
					lastRead = targetAttachmentSequence
				}
				result.LastReadSequence = lastRead
			}
		}
		return nil
	})
	if err != nil {
		return ReadRoomResult{}, err
	}

	shouldRecordDelivered := caller.Kind == "run" && caller.RunID != "" && len(result.Messages) > 0 && !protocol.IsLobbyThreadID(threadID)
	if shouldAdvanceTask || shouldAdvanceInstance || shouldAdvanceAttachment || shouldRecordDelivered {
		_, mutateErr := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
			nowText := service.nowUTC()
			if shouldRecordDelivered {
				if runRecord, runExists := state.Runs[caller.RunID]; runExists && runRecord.ThreadID == threadID {
					for _, delivered := range result.Messages {
						runRecord.DeliveredRoomSequences = appendUniqueSortedRoomSequence(runRecord.DeliveredRoomSequences, delivered.Sequence)
					}
					state.Runs[runRecord.ID] = runRecord
				}
			}
			if shouldAdvanceTask && caller.TaskID != "" {
				if task, taskExists := state.Tasks[caller.TaskID]; taskExists && task.ThreadID == threadID {
					if targetTaskSequence > task.LastReadRoomSequence {
						task.LastReadRoomSequence = targetTaskSequence
						task.UpdatedAt = nowText
						state.Tasks[task.ID] = task
					}
					result.LastReadSequence = task.LastReadRoomSequence
					result.RequiredSequence = task.RequiredRoomSequence
					result.UnreadNudge = task.RequiredRoomSequence > task.LastReadRoomSequence
				}
			}
			if shouldAdvanceInstance {
				instanceID := resolveCallerInstanceID(state, caller)
				if instance, instanceExists := state.Instances[instanceID]; instanceExists && instance.ThreadID == threadID {
					if targetInstanceSequence > instance.LastReadRoomSequence {
						instance.LastReadRoomSequence = targetInstanceSequence
						instance.UpdatedAt = nowText
						state.Instances[instance.ID] = instance
					}
				}
			}
			if shouldAdvanceAttachment && caller.ClientID != "" {
				if attachment, attached := state.ActiveAttachmentForThread(threadID); attached && attachment.ClientID == caller.ClientID {
					if targetAttachmentSequence > attachment.LastReadRoomSequence {
						attachment.LastReadRoomSequence = targetAttachmentSequence
						attachment.LastHeartbeatAt = nowText
						attachment.UpdatedAt = nowText
						state.Attachments[attachment.ID] = attachment
					}
					result.LastReadSequence = attachment.LastReadRoomSequence
				}
			}
			return nil
		})
		if mutateErr != nil {
			return ReadRoomResult{}, mutateErr
		}
	}

	if caller.Kind != "run" && !input.Latest && input.ConversationID == "" {
		if path, exists, pathErr := service.store.RoomJSONLPath(threadID); pathErr == nil && exists {
			result.Path = path
		}
	}

	return result, nil
}

func (service *Service) readLobbyRoomForMember(
	caller CallerIdentity,
	input ReadRoomInput,
	readChannel string,
	labelFilters []protocol.LabelFilter,
	limit int,
) (ReadRoomResult, error) {
	afterSequenceOmitted := !input.AfterSequenceSpecified && input.AfterSequence == 0
	var result ReadRoomResult

	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		effectiveCaller := caller
		if effectiveCaller.Kind == "run" {
			if !isResidentInstanceCallerInState(state, effectiveCaller) {
				return forbiddenError("worker run cannot read another thread's room")
			}
			effectiveCaller.InstanceID = resolveCallerInstanceID(state, effectiveCaller)
		}

		thread, exists := state.Threads[protocol.LobbyThreadID]
		if !exists {
			return notFound(fmt.Sprintf("thread %s does not exist", protocol.LobbyThreadID))
		}
		nowText := service.nowUTC()
		mailbox, mailboxErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", nowText)
		if mailboxErr != nil {
			return mailboxErr
		}
		if !protocol.IsLobbyMemberMailbox(mailbox) {
			return forbiddenError("only lobby member mailboxes have a lobby read cursor")
		}

		head, hasHead := state.RoomHeads[protocol.LobbyThreadID]
		if !hasHead {
			head = protocol.ThreadRoomHead{
				ThreadID:      protocol.LobbyThreadID,
				DirectoryName: protocol.RoomDirectoryName(protocol.LobbyThreadID, thread.CreatedAt),
				HeadSequence:  0,
				CreatedAt:     thread.CreatedAt,
				UpdatedAt:     thread.UpdatedAt,
			}
		}

		effectiveAfterSequence := input.AfterSequence
		if afterSequenceOmitted && input.ConversationID == "" {
			effectiveAfterSequence = mailbox.LobbyReadSequence
		}

		allMessages := state.RoomMessages[protocol.LobbyThreadID]
		if input.Latest {
			result = input.latestLobbyPage(caller, &mailbox, head, allMessages, readChannel, labelFilters, limit)
			return nil
		}
		filtered := make([]protocol.RoomMessage, 0, min(limit, len(allMessages)))
		throughSequence := min(effectiveAfterSequence, head.HeadSequence)
		hasMore := false
		skippedSubscribedByScope := false
		includePresence := slices.Contains(input.Kinds, protocol.RoomMessageKindPresence)

		for _, entry := range allMessages {
			if entry.Sequence <= effectiveAfterSequence {
				continue
			}
			if !roomEntryMatchesReadChannel(entry, readChannel, true, mailbox.Channels) {
				throughSequence = entry.Sequence
				continue
			}
			if !protocol.ScopeAllowsRoomChannel(caller.Scope, entry.Channel) {
				skippedSubscribedByScope = true
				throughSequence = entry.Sequence
				continue
			}
			if !input.matchesRoomFilters(entry, includePresence, labelFilters) {
				throughSequence = entry.Sequence
				continue
			}
			if len(filtered) >= limit {
				hasMore = true
				break
			}
			throughSequence = entry.Sequence
			filtered = append(filtered, entry)
		}
		if !hasMore && head.HeadSequence > throughSequence && effectiveAfterSequence <= head.HeadSequence {
			throughSequence = head.HeadSequence
		}

		canAdvance := input.ConversationID == "" && readChannel == "" &&
			len(input.Kinds) == 0 &&
			len(labelFilters) == 0 &&
			!skippedSubscribedByScope &&
			effectiveAfterSequence <= mailbox.LobbyReadSequence

		if canAdvance && throughSequence > mailbox.LobbyReadSequence {
			mailbox.LobbyReadSequence = throughSequence
			mailbox.UpdatedAt = nowText
			state.Mailboxes[mailbox.ID] = mailbox
		}

		result = ReadRoomResult{
			ThreadID:         protocol.LobbyThreadID,
			Channel:          readChannel,
			Room:             head,
			Messages:         filtered,
			HeadSequence:     head.HeadSequence,
			LastReadSequence: mailbox.LobbyReadSequence,
			ThroughSequence:  throughSequence,
			HasMore:          hasMore,
		}
		return nil
	})
	if err != nil {
		return ReadRoomResult{}, err
	}

	if caller.Kind != "run" && !input.Latest && input.ConversationID == "" {
		if path, exists, pathErr := service.store.RoomJSONLPath(protocol.LobbyThreadID); pathErr == nil && exists {
			result.Path = path
		}
	}

	return result, nil
}

func (service *Service) PostRoomMessage(caller CallerIdentity, input PostRoomMessageInput) (PostRoomMessageResult, error) {
	if caller.Observer {
		return PostRoomMessageResult{}, observerForbiddenError("call post_room_message")
	}
	threadID := strings.TrimSpace(input.ThreadID)
	if caller.Kind == "run" {
		if caller.RunID == "" || caller.ThreadID == "" {
			return PostRoomMessageResult{}, forbiddenError("post_room_message requires an active worker run")
		}
		if threadID == "" {
			threadID = caller.ThreadID
		} else if threadID != caller.ThreadID {
			if !protocol.IsLobbyThreadID(threadID) {
				return PostRoomMessageResult{}, forbiddenError("worker run cannot post to another thread's room")
			}
			isResident, residentErr := service.isResidentInstanceCaller(caller)
			if residentErr != nil {
				return PostRoomMessageResult{}, residentErr
			}
			if !isResident {
				return PostRoomMessageResult{}, forbiddenError("worker run cannot post to another thread's room")
			}
		}
		if !caller.CanDelegate && input.Nudge {
			return PostRoomMessageResult{}, forbiddenError("non-delegating worker runs cannot broadcast thread-wide room nudges; target nudgeTaskIds or @mention handles")
		}
	} else if !protocol.IsIdentifier(threadID) {
		return PostRoomMessageResult{}, invalidRequest("threadId is required")
	}

	if err := requireScopeOperation(caller, protocol.AccessOpPost); err != nil {
		return PostRoomMessageResult{}, err
	}
	if err := requireScopeThread(caller, threadID); err != nil {
		return PostRoomMessageResult{}, err
	}
	if input.ConversationID != "" && !protocol.IsLobbyThreadID(threadID) {
		return PostRoomMessageResult{}, invalidRequest("conversationId is only supported in the lobby")
	}
	if err := service.validateConversationID(input.ConversationID); err != nil {
		return PostRoomMessageResult{}, err
	}
	idempotencyKey := strings.TrimSpace(input.IdempotencyKey)
	if idempotencyKey == "" || !protocol.IsBoundedString(idempotencyKey, 128) {
		return PostRoomMessageResult{}, invalidRequest("idempotencyKey must be between 1 and 128 bytes")
	}
	normalizedChannel, channelErr := protocol.NormalizeRoomChannel(input.Channel)
	if channelErr != nil {
		return PostRoomMessageResult{}, invalidRequest(channelErr.Error())
	}
	if err := requireScopeRoomChannel(caller, normalizedChannel); err != nil {
		return PostRoomMessageResult{}, err
	}
	if service.redactor.ContainsSecret(normalizedChannel) {
		return PostRoomMessageResult{}, invalidRequest("room channel must not contain secret material")
	}
	kind := strings.TrimSpace(input.Kind)
	if kind == protocol.RoomMessageKindPresence {
		return PostRoomMessageResult{}, invalidRequest("presence room messages can only be posted by the hub")
	}
	if !slices.Contains(protocol.PostableRoomMessageKinds, kind) {
		return PostRoomMessageResult{}, invalidRequest("kind must be one of " + strings.Join(protocol.PostableRoomMessageKinds, ", "))
	}
	topic := strings.TrimSpace(input.Topic)
	if !protocol.IsBoundedString(topic, protocol.RoomTopicMaximumBytes) {
		return PostRoomMessageResult{}, invalidRequest(fmt.Sprintf("topic must not exceed %d bytes", protocol.RoomTopicMaximumBytes))
	}
	body := strings.TrimSpace(input.Body)
	if body == "" || !protocol.IsBoundedString(body, protocol.TextMaximumBytes) {
		return PostRoomMessageResult{}, invalidRequest(fmt.Sprintf("body must be a non-empty string up to %d bytes", protocol.TextMaximumBytes))
	}
	if slices.ContainsFunc(input.Mentions, service.redactor.ContainsSecret) {
		return PostRoomMessageResult{}, invalidRequest("room mentions must not contain secret material")
	}
	normalizedLabels, labelErr := protocol.NormalizeLabels(input.Labels, service.redactor, false)
	if labelErr != nil {
		return PostRoomMessageResult{}, labelValidationError(labelErr)
	}
	normalizedBlocks, blockErr := protocol.NormalizeStructuredBlocks(input.Blocks, service.redactor)
	if blockErr != nil {
		return PostRoomMessageResult{}, invalidBlockError(blockErr)
	}
	if input.ExpectedHeadSequence != nil && *input.ExpectedHeadSequence < 0 {
		return PostRoomMessageResult{}, invalidRequest("expectedHeadSequence must be greater than or equal to 0")
	}
	if input.ExpectedChannelSequence != nil && *input.ExpectedChannelSequence < 0 {
		return PostRoomMessageResult{}, invalidRequest("expectedChannelSequence must be greater than or equal to 0")
	}
	sourceLeaseID := strings.TrimSpace(input.SourceLeaseID)
	if sourceLeaseID != "" && !protocol.IsWorkspaceLeaseIdentity(sourceLeaseID) {
		return PostRoomMessageResult{}, invalidRequest("sourceLeaseId is malformed")
	}

	redactedTopic := service.redactor.Redact(topic)
	redactedBody := service.redactor.Redact(body)
	parsedMentions, mentionErr := protocol.ParseRoomMentions(redactedBody, input.Mentions)
	if mentionErr != nil {
		if errors.Is(mentionErr, protocol.ErrRoomMainChannelMention) {
			return PostRoomMessageResult{}, invalidRequest(mentionErr.Error())
		}
		return PostRoomMessageResult{}, invalidRequest(mentionErr.Error())
	}
	if protocol.IsLobbyThreadID(threadID) && parsedMentions.All && caller.Kind != "operator" {
		return PostRoomMessageResult{}, invalidRequest("@all mentions in the lobby are only permitted for operators")
	}

	wakeEnabled := input.Wake == nil || *input.Wake
	var normalizedWake *bool
	if !wakeEnabled {
		disabled := false
		normalizedWake = &disabled
	}

	normalizedInput := PostRoomMessageInput{
		ConversationID:          input.ConversationID,
		ThreadID:                threadID,
		IdempotencyKey:          idempotencyKey,
		Channel:                 normalizedChannel,
		Kind:                    kind,
		Topic:                   topic,
		Body:                    body,
		Blocks:                  normalizedBlocks,
		Labels:                  protocol.CloneLabels(normalizedLabels),
		ExpectedHeadSequence:    input.ExpectedHeadSequence,
		ExpectedChannelSequence: input.ExpectedChannelSequence,
		Mentions:                slices.Clone(parsedMentions.Tokens),
		SourceLeaseID:           sourceLeaseID,
		Wake:                    normalizedWake,
		ReplyToSequence:         input.ReplyToSequence,
		SupersedesSequence:      input.SupersedesSequence,
		ArtifactIDs:             slices.Clone(input.ArtifactIDs),
		Nudge:                   input.Nudge,
		NudgeTaskIDs:            slices.Clone(input.NudgeTaskIDs),
	}
	digest := canonicalDigest(normalizedInput)
	sourceKey := caller.SourceKey()

	var result PostRoomMessageResult
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		if caller.Kind == "run" && threadID != caller.ThreadID && !isResidentInstanceCallerInState(state, caller) {
			return forbiddenError("worker run cannot post to another thread's room")
		}
		thread, exists := state.Threads[threadID]
		if !exists {
			return notFound(fmt.Sprintf("thread %s does not exist", threadID))
		}
		head, hasHead := state.RoomHeads[threadID]
		if !hasHead {
			head = protocol.ThreadRoomHead{
				ThreadID:      threadID,
				DirectoryName: protocol.RoomDirectoryName(threadID, thread.CreatedAt),
				HeadSequence:  0,
				CreatedAt:     thread.CreatedAt,
				UpdatedAt:     thread.UpdatedAt,
			}
		}

		receiptKey := sourceKey + "\x00" + threadID + "\x00" + idempotencyKey
		if existingReceipt, found := state.RoomMessageReceipts[receiptKey]; found {
			if existingReceipt.Digest != digest {
				return conflictError("idempotency_conflict", "idempotencyKey was already used for a different room message")
			}
			for _, existingMessage := range state.RoomMessages[threadID] {
				if existingMessage.Sequence == existingReceipt.Sequence {
					nudgedCopy := slices.Clone(existingReceipt.NudgedTaskIDs)
					if nudgedCopy == nil {
						nudgedCopy = []string{}
					}
					result = PostRoomMessageResult{
						ThreadID:         threadID,
						Room:             head,
						Message:          existingMessage,
						NudgedTaskIDs:    nudgedCopy,
						WokenInstanceIDs: slices.Clone(existingReceipt.WokenInstanceIDs),
						WakeTaskIDs:      slices.Clone(existingReceipt.WakeTaskIDs),
						Replayed:         true,
					}
					return nil
				}
			}
		}

		if input.ExpectedHeadSequence != nil && head.HeadSequence != *input.ExpectedHeadSequence {
			return conflictErrorWithDetail(
				"newer_room_message",
				fmt.Sprintf("room head sequence is %d (expected %d)", head.HeadSequence, *input.ExpectedHeadSequence),
				map[string]any{
					"threadId":             threadID,
					"headSequence":         head.HeadSequence,
					"expectedHeadSequence": *input.ExpectedHeadSequence,
				},
			)
		}
		if input.ExpectedChannelSequence != nil {
			var channelHeadSequence int64
			for _, existingEntry := range state.RoomMessages[threadID] {
				if protocol.EffectiveRoomChannel(existingEntry.Channel) == normalizedChannel && existingEntry.Sequence > channelHeadSequence {
					channelHeadSequence = existingEntry.Sequence
				}
			}
			if channelHeadSequence != *input.ExpectedChannelSequence {
				return conflictErrorWithDetail(
					"newer_room_message",
					fmt.Sprintf("room channel %q head sequence is %d (expected %d)", normalizedChannel, channelHeadSequence, *input.ExpectedChannelSequence),
					map[string]any{
						"threadId":                threadID,
						"channel":                 normalizedChannel,
						"channelSequence":         channelHeadSequence,
						"expectedChannelSequence": *input.ExpectedChannelSequence,
						"headSequence":            head.HeadSequence,
					},
				)
			}
		}

		if input.ReplyToSequence != nil {
			if *input.ReplyToSequence < 1 || *input.ReplyToSequence > head.HeadSequence {
				return invalidRequest(fmt.Sprintf("replyToSequence %d is out of range (1..%d)", *input.ReplyToSequence, head.HeadSequence))
			}
		}
		if input.SupersedesSequence != nil {
			if *input.SupersedesSequence < 1 || *input.SupersedesSequence > head.HeadSequence {
				return invalidRequest(fmt.Sprintf("supersedesSequence %d is out of range (1..%d)", *input.SupersedesSequence, head.HeadSequence))
			}
		}

		var conversationID string
		if protocol.IsLobbyThreadID(threadID) {
			var parentConversation string
			for _, target := range []*int64{input.ReplyToSequence, input.SupersedesSequence} {
				if target == nil {
					continue
				}
				index, found := slices.BinarySearchFunc(state.RoomMessages[threadID], *target, func(entry protocol.RoomMessage, sequence int64) int {
					return cmp.Compare(entry.Sequence, sequence)
				})
				if !found {
					return invalidRequest(fmt.Sprintf("lobby message #%d has expired", *target))
				}
				if target == input.ReplyToSequence {
					parent := state.RoomMessages[threadID][index]
					if !protocol.ScopeAllowsOperation(caller.Scope, protocol.AccessOpRead) || !protocol.ScopeAllowsRoomChannel(caller.Scope, parent.Channel) {
						return forbiddenError("reply parent is outside the permitted lobby scope")
					}
					parentConversation = parent.ConversationID
				}
			}
			var conversationErr error
			conversationID, conversationErr = resolveConversationID(input.ConversationID, parentConversation)
			if conversationErr != nil {
				return conversationErr
			}
		}

		if sourceLeaseID != "" {
			sourceLease, leaseExists := state.WorkspaceLeases[sourceLeaseID]
			if !leaseExists {
				return notFound(fmt.Sprintf("unknown workspace lease %q", sourceLeaseID))
			}
			if sourceLease.ThreadID != threadID {
				return forbiddenError(fmt.Sprintf("sourceLeaseId %q belongs to another thread", sourceLeaseID))
			}
			if sourceLease.ReadOnly || sourceLease.SourceLeaseID != "" {
				return invalidRequest(fmt.Sprintf("sourceLeaseId %q is a read-only inspector lease", sourceLeaseID))
			}
			if sourceLease.Policy != protocol.WorkspaceIsolationGitWorktree {
				return invalidRequest(fmt.Sprintf("sourceLeaseId %q is not a git-worktree lease", sourceLeaseID))
			}
			if protocol.IsTerminalWorkspaceLeaseStatus(sourceLease.Status) {
				return conflictError("source_lease_unavailable", fmt.Sprintf("sourceLeaseId %q is %s", sourceLeaseID, sourceLease.Status))
			}
		}

		var validatedArtifactIDs []string
		for _, artifactID := range input.ArtifactIDs {
			trimmedArtifactID := strings.TrimSpace(artifactID)
			artifact, artifactExists := state.Artifacts[trimmedArtifactID]
			if !artifactExists || artifact.ThreadID != threadID {
				return invalidRequest(fmt.Sprintf("unknown artifact %q in thread %s", artifactID, threadID))
			}
			if !slices.Contains(validatedArtifactIDs, trimmedArtifactID) {
				validatedArtifactIDs = append(validatedArtifactIDs, trimmedArtifactID)
			}
		}

		var validatedNudgeTaskIDs []string
		for _, targetTaskID := range input.NudgeTaskIDs {
			trimmedTaskID := strings.TrimSpace(targetTaskID)
			targetTask, taskExists := state.Tasks[trimmedTaskID]
			if !taskExists || targetTask.ThreadID != threadID {
				return invalidRequest(fmt.Sprintf("unknown task %q in thread %s", targetTaskID, threadID))
			}
			if caller.Kind == "run" && trimmedTaskID == caller.TaskID {
				continue
			}
			if !slices.Contains(validatedNudgeTaskIDs, trimmedTaskID) {
				validatedNudgeTaskIDs = append(validatedNudgeTaskIDs, trimmedTaskID)
			}
		}

		nowText := service.nowUTC()

		authorMailboxID := ""
		if protocol.IsLobbyThreadID(threadID) {
			switch caller.Kind {
			case "orchestrator-client":
				if caller.SessionID != "" || caller.ClientID != "" {
					if authorMailbox, resolveErr := service.ensureCallerMailboxInState(state, caller, "", nowText); resolveErr == nil && protocol.IsLobbyMemberMailbox(authorMailbox) {
						authorMailboxID = authorMailbox.ID
					}
				}
			case "run":
				if isResidentInstanceCallerInState(state, caller) {
					effectiveCaller := caller
					effectiveCaller.InstanceID = resolveCallerInstanceID(state, caller)
					if authorMailbox, resolveErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", nowText); resolveErr == nil && protocol.IsLobbyMemberMailbox(authorMailbox) {
						authorMailboxID = authorMailbox.ID
					}
				}
			}
			if refreshedHead, hasRefreshedHead := state.RoomHeads[threadID]; hasRefreshedHead {
				head = refreshedHead
			}
		}

		nextSequence := head.HeadSequence + 1

		var replyCopy *int64
		if input.ReplyToSequence != nil {
			value := *input.ReplyToSequence
			replyCopy = &value
		}
		var supersedesCopy *int64
		if input.SupersedesSequence != nil {
			value := *input.SupersedesSequence
			supersedesCopy = &value
		}

		message := protocol.RoomMessage{
			ConversationID:     conversationID,
			Sequence:           nextSequence,
			ID:                 protocol.NewRoomMessageIdentifier(),
			ThreadID:           threadID,
			CreatedAt:          nowText,
			Author:             service.roomAuthorForCaller(state, caller),
			Kind:               kind,
			Channel:            normalizedChannel,
			Topic:              redactedTopic,
			Body:               redactedBody,
			Blocks:             normalizedBlocks,
			Labels:             protocol.CloneLabels(normalizedLabels),
			Mentions:           slices.Clone(parsedMentions.Tokens),
			SourceLeaseID:      sourceLeaseID,
			Wake:               normalizedWake,
			ReplyToSequence:    replyCopy,
			SupersedesSequence: supersedesCopy,
			ArtifactIDs:        validatedArtifactIDs,
		}

		head.HeadSequence = nextSequence
		head.UpdatedAt = nowText
		state.RoomHeads[threadID] = head
		state.RoomMessages[threadID] = append(state.RoomMessages[threadID], message)
		if authorMailboxID != "" {
			state.LobbyMessageAuthorMailboxes[message.ID] = authorMailboxID
		}

		callerInstanceID := resolveCallerInstanceID(state, caller)
		if caller.Kind == "run" {
			if caller.TaskID != "" {
				if callerTask, taskExists := state.Tasks[caller.TaskID]; taskExists && callerTask.ThreadID == threadID {
					if callerTask.LastReadRoomSequence == nextSequence-1 {
						callerTask.LastReadRoomSequence = nextSequence
						callerTask.UpdatedAt = nowText
						state.Tasks[callerTask.ID] = callerTask
					}
				}
			}
			if callerInstanceID != "" {
				if callerInstance, instanceExists := state.Instances[callerInstanceID]; instanceExists && callerInstance.ThreadID == threadID {
					if nextSequence > callerInstance.LastPostRoomSequence {
						callerInstance.LastPostRoomSequence = nextSequence
					}
					if callerInstance.LastReadRoomSequence == nextSequence-1 {
						callerInstance.LastReadRoomSequence = nextSequence
					}
					callerInstance.UpdatedAt = nowText
					state.Instances[callerInstance.ID] = callerInstance
				}
			}
		} else if !caller.Observer && caller.ClientID != "" {
			if attachment, attached := state.ActiveAttachmentForThread(threadID); attached && attachment.ClientID == caller.ClientID {
				if attachment.LastReadRoomSequence == nextSequence-1 {
					attachment.LastReadRoomSequence = nextSequence
					attachment.LastHeartbeatAt = nowText
					attachment.UpdatedAt = nowText
					state.Attachments[attachment.ID] = attachment
				}
			}
		}

		var wokenInstanceIDs []string
		var wakeTaskIDs []string
		shouldTriggerSchedule := false
		var doorbellSessionIDs []string
		var lobbyDoorbellSessions []*orchestratorClientSession
		var notifiedMailboxes []NotifiedMailbox
		notifiedMailboxesTotal := 0
		notifyAttachedDoorbell := false
		var releasedMentionTargets []releasedMentionTarget

		if protocol.IsLobbyThreadID(threadID) {
			if message.Kind != protocol.RoomMessageKindPresence {
				allowResidentWakes := service.mode == ServiceModeOrchestrator
				matchedResidentIDs, matchedSessions, allNotified := service.resolveLobbyNotificationTargetsInState(
					state,
					caller,
					callerInstanceID,
					authorMailboxID,
					message,
					parsedMentions,
					allowResidentWakes,
					wakeEnabled,
					service.now(),
				)
				if len(allNotified) > 0 {
					notifiedMailboxesTotal = len(allNotified)
					if len(allNotified) > maximumNotifiedMailboxes {
						notifiedMailboxes = allNotified[:maximumNotifiedMailboxes]
					} else {
						notifiedMailboxes = allNotified
					}
				}
				if wakeEnabled {
					lobbyDoorbellSessions = matchedSessions
					for _, instanceID := range matchedResidentIDs {
						instance := state.Instances[instanceID]
						targetThreadID := instance.ThreadID
						queuedWakeTaskID, replaceSourceLease := findQueuedRoomWakeTaskForMessageInState(state, CallerIdentity{}, targetThreadID, instance, message)
						if queuedWakeTaskID != "" {
							appendMessageToQueuedRoomWakeTaskInState(state, CallerIdentity{}, queuedWakeTaskID, instance, message, "", replaceSourceLease, nowText)
							wokenInstanceIDs = append(wokenInstanceIDs, instanceID)
							wakeTaskIDs = append(wakeTaskIDs, queuedWakeTaskID)
							shouldTriggerSchedule = true
						} else {
							wakeTaskID := service.createRoomWakeTaskInState(state, caller, instance, message, nowText)
							wokenInstanceIDs = append(wokenInstanceIDs, instanceID)
							wakeTaskIDs = append(wakeTaskIDs, wakeTaskID)
							shouldTriggerSchedule = true
						}
					}
				}
			}
		} else if wakeEnabled && (parsedMentions.All || len(parsedMentions.Channels) > 0 || len(parsedMentions.Handles) > 0) {
			matchedInstanceIDs := resolveMentionedThreadInstancesInState(state, threadID, callerInstanceID, parsedMentions)
			for _, instanceID := range matchedInstanceIDs {
				instance := state.Instances[instanceID]
				runningTaskID, _ := findInstanceActiveTasksInThread(state, threadID, instanceID)
				explicitlyNudged := runningTaskID != "" && (input.Nudge || slices.Contains(validatedNudgeTaskIDs, runningTaskID))
				if explicitlyNudged {
					continue
				}
				queuedWakeTaskID, replaceSourceLease := findQueuedRoomWakeTaskForMessageInState(state, caller, threadID, instance, message)
				switch {
				case queuedWakeTaskID != "":
					appendMessageToQueuedRoomWakeTaskInState(state, caller, queuedWakeTaskID, instance, message, message.SourceLeaseID, replaceSourceLease, nowText)
					wokenInstanceIDs = append(wokenInstanceIDs, instanceID)
					wakeTaskIDs = append(wakeTaskIDs, queuedWakeTaskID)
					shouldTriggerSchedule = true
				case runningTaskID != "" || instance.Status == "ready" || instance.Status == "idle":
					wakeTaskID := service.createRoomWakeTaskInState(state, caller, instance, message, nowText)
					wokenInstanceIDs = append(wokenInstanceIDs, instanceID)
					wakeTaskIDs = append(wakeTaskIDs, wakeTaskID)
					shouldTriggerSchedule = true
				}
			}
			callerSessionID := ""
			callerClientID := ""
			if caller.Kind == "orchestrator-client" {
				callerSessionID = caller.SessionID
				callerClientID = caller.ClientID
			}
			releasedMentionTargets = findReleasedOnlyMentionedHandlesInState(state, threadID, callerInstanceID, callerSessionID, callerClientID, parsedMentions)
			doorbellSessionIDs, notifyAttachedDoorbell = resolveMentionedOrchestratorSessionsInState(state, threadID, caller, parsedMentions)
			if len(releasedMentionTargets) > 0 {
				releasedHandles := make([]string, 0, len(releasedMentionTargets))
				for _, target := range releasedMentionTargets {
					if !slices.Contains(releasedHandles, target.Handle) {
						releasedHandles = append(releasedHandles, target.Handle)
					}
				}
				message.ReleasedMentionHandles = releasedHandles
				state.RoomMessages[threadID][len(state.RoomMessages[threadID])-1] = message
				if attachment, hasAttachment := state.ActiveAttachmentForThread(threadID); hasAttachment && attachment.SessionID != "" {
					if attachment.SessionID != callerSessionID {
						notifyAttachedDoorbell = true
						if !slices.Contains(doorbellSessionIDs, attachment.SessionID) {
							doorbellSessionIDs = append(doorbellSessionIDs, attachment.SessionID)
							slices.Sort(doorbellSessionIDs)
						}
					}
				}
			}
		}

		detail := map[string]any{
			"roomSequence": nextSequence,
			"channel":      message.Channel,
			"kind":         message.Kind,
		}
		if message.Topic != "" {
			detail["topic"] = message.Topic
		}
		if len(message.Mentions) > 0 {
			detail["mentions"] = slices.Clone(message.Mentions)
		}
		if message.SourceLeaseID != "" {
			detail["sourceLeaseId"] = message.SourceLeaseID
		}
		if len(wokenInstanceIDs) > 0 {
			detail["wokenInstanceIds"] = slices.Clone(wokenInstanceIDs)
		}
		if len(wakeTaskIDs) > 0 {
			detail["wakeTaskIds"] = slices.Clone(wakeTaskIDs)
		}

		mutation.EmitEvent(protocol.TaskEventEntry{
			ThreadID:   threadID,
			Type:       "room.message_posted",
			TaskID:     caller.TaskID,
			RunID:      caller.RunID,
			InstanceID: callerInstanceID,
			MessageID:  message.ID,
			Summary:    fmt.Sprintf("room %s #%d posted", message.Kind, nextSequence),
			Detail:     detail,
			OccurredAt: nowText,
		})

		for _, target := range releasedMentionTargets {
			mutation.EmitEvent(protocol.TaskEventEntry{
				ThreadID:   threadID,
				Type:       "room.mention_target_released",
				TaskID:     caller.TaskID,
				RunID:      caller.RunID,
				InstanceID: target.InstanceID,
				MessageID:  message.ID,
				Status:     target.Status,
				Summary: fmt.Sprintf(
					"room #%d mentioned @%s, whose matching instance %s is %s",
					nextSequence,
					target.Handle,
					target.InstanceID,
					target.Status,
				),
				Detail: map[string]any{
					"roomSequence": nextSequence,
					"channel":      message.Channel,
					"handle":       target.Handle,
					"instanceId":   target.InstanceID,
					"status":       target.Status,
				},
				OccurredAt: nowText,
			})
		}

		nudgedTaskIDs := []string{}
		if input.Nudge || len(validatedNudgeTaskIDs) > 0 {
			nudgedTaskIDs = applyRoomNudgeInState(state, mutation, threadID, nextSequence, input.Nudge, validatedNudgeTaskIDs, caller.TaskID, nowText)
		}

		state.RoomMessageReceipts[receiptKey] = protocol.RoomMessageReceipt{
			ID:               protocol.NewIdentifier("rmrcpt"),
			ThreadID:         threadID,
			SourceKey:        sourceKey,
			IdempotencyKey:   idempotencyKey,
			Digest:           digest,
			Sequence:         nextSequence,
			NudgedTaskIDs:    slices.Clone(nudgedTaskIDs),
			WokenInstanceIDs: slices.Clone(wokenInstanceIDs),
			WakeTaskIDs:      slices.Clone(wakeTaskIDs),
			CreatedAt:        nowText,
		}

		result = PostRoomMessageResult{
			ThreadID:               threadID,
			Room:                   head,
			Message:                message,
			NudgedTaskIDs:          nudgedTaskIDs,
			WokenInstanceIDs:       wokenInstanceIDs,
			WakeTaskIDs:            wakeTaskIDs,
			NotifiedMailboxes:      notifiedMailboxes,
			NotifiedMailboxesTotal: notifiedMailboxesTotal,
			Replayed:               false,
		}

		if protocol.IsLobbyThreadID(threadID) && message.Kind == "contract" && len(message.Blocks) > 0 {
			mutation.OnCommit(func() {
				result.InterestedConsumers = service.pushContractUpdates(caller, message)
			})
		}
		if shouldTriggerSchedule || len(doorbellSessionIDs) > 0 || len(lobbyDoorbellSessions) > 0 || notifyAttachedDoorbell {
			messageCopy := message
			threadTitle := thread.Title
			sessionTargets := slices.Clone(doorbellSessionIDs)
			lobbyTargets := slices.Clone(lobbyDoorbellSessions)
			notifyAttached := notifyAttachedDoorbell
			triggerSchedule := shouldTriggerSchedule
			mutation.OnCommit(func() {
				if triggerSchedule {
					service.TriggerSchedule()
				}
				if len(lobbyTargets) > 0 {
					service.pushLobbyDoorbells(threadTitle, messageCopy, lobbyTargets)
				}
				if notifyAttached || len(sessionTargets) > 0 {
					service.pushRoomMentionDoorbells(threadID, threadTitle, messageCopy, sessionTargets, notifyAttached)
				}
			})
		}
		return nil
	})
	if err != nil {
		return PostRoomMessageResult{}, err
	}
	if !result.Replayed {
		service.logger.Info(
			"room",
			"posted",
			activitylog.String("thread", result.ThreadID),
			activitylog.Int64("seq", result.Message.Sequence),
			activitylog.String("channel", result.Message.Channel),
			activitylog.String("kind", result.Message.Kind),
			activitylog.String("topic", result.Message.Topic),
			activitylog.Int("nudged", len(result.NudgedTaskIDs)),
			activitylog.Int("woken", len(result.WokenInstanceIDs)),
		)
	}
	return result, nil
}

func (service *Service) NudgeRoom(caller CallerIdentity, input NudgeRoomInput) (NudgeRoomResult, error) {
	if caller.Observer {
		return NudgeRoomResult{}, observerForbiddenError("call nudge_room")
	}
	if caller.Kind == "run" {
		return NudgeRoomResult{}, forbiddenError("nudge_room is only available to orchestrator and operator callers")
	}
	threadID := strings.TrimSpace(input.ThreadID)
	if !protocol.IsIdentifier(threadID) {
		return NudgeRoomResult{}, invalidRequest("threadId is required")
	}
	if protocol.IsLobbyThreadID(threadID) {
		return NudgeRoomResult{}, invalidRequest("cannot nudge tasks in the lobby thread")
	}
	idempotencyKey := strings.TrimSpace(input.IdempotencyKey)
	if idempotencyKey == "" || !protocol.IsBoundedString(idempotencyKey, 128) {
		return NudgeRoomResult{}, invalidRequest("idempotencyKey must be between 1 and 128 bytes")
	}

	normalizedInput := NudgeRoomInput{
		ThreadID:       threadID,
		IdempotencyKey: idempotencyKey,
		TaskIDs:        slices.Clone(input.TaskIDs),
	}
	digest := canonicalDigest(normalizedInput)
	sourceKey := caller.SourceKey()

	var result NudgeRoomResult
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		if caller.Kind == "run" && threadID != caller.ThreadID && !isResidentInstanceCallerInState(state, caller) {
			return forbiddenError("worker run cannot post to another thread's room")
		}
		thread, exists := state.Threads[threadID]
		if !exists {
			return notFound(fmt.Sprintf("thread %s does not exist", threadID))
		}
		head, hasHead := state.RoomHeads[threadID]
		if !hasHead {
			head = protocol.ThreadRoomHead{
				ThreadID:      threadID,
				DirectoryName: protocol.RoomDirectoryName(threadID, thread.CreatedAt),
				HeadSequence:  0,
				CreatedAt:     thread.CreatedAt,
				UpdatedAt:     thread.UpdatedAt,
			}
		}

		receiptKey := sourceKey + "\x00" + threadID + "\x00" + idempotencyKey
		if existingReceipt, found := state.RoomNudgeReceipts[receiptKey]; found {
			if existingReceipt.Digest != digest {
				return conflictError("idempotency_conflict", "idempotencyKey was already used for a different room nudge")
			}
			nudgedCopy := slices.Clone(existingReceipt.NudgedTaskIDs)
			if nudgedCopy == nil {
				nudgedCopy = []string{}
			}
			result = NudgeRoomResult{
				ThreadID:         threadID,
				Room:             head,
				RequiredSequence: existingReceipt.RequiredSequence,
				NudgedTaskIDs:    nudgedCopy,
				Replayed:         true,
			}
			return nil
		}

		if head.HeadSequence <= 0 {
			return invalidRequest("cannot nudge tasks when the thread room has no messages")
		}

		var validatedTaskIDs []string
		for _, targetTaskID := range input.TaskIDs {
			trimmedTaskID := strings.TrimSpace(targetTaskID)
			targetTask, taskExists := state.Tasks[trimmedTaskID]
			if !taskExists || targetTask.ThreadID != threadID {
				return invalidRequest(fmt.Sprintf("unknown task %q in thread %s", targetTaskID, threadID))
			}
			if !slices.Contains(validatedTaskIDs, trimmedTaskID) {
				validatedTaskIDs = append(validatedTaskIDs, trimmedTaskID)
			}
		}

		nowText := service.nowUTC()
		allNonTerminal := len(validatedTaskIDs) == 0
		nudgedTaskIDs := applyRoomNudgeInState(state, mutation, threadID, head.HeadSequence, allNonTerminal, validatedTaskIDs, "", nowText)

		state.RoomNudgeReceipts[receiptKey] = protocol.RoomNudgeReceipt{
			ID:               protocol.NewIdentifier("rnrcpt"),
			ThreadID:         threadID,
			SourceKey:        sourceKey,
			IdempotencyKey:   idempotencyKey,
			Digest:           digest,
			RequiredSequence: head.HeadSequence,
			NudgedTaskIDs:    slices.Clone(nudgedTaskIDs),
			CreatedAt:        nowText,
		}

		result = NudgeRoomResult{
			ThreadID:         threadID,
			Room:             head,
			RequiredSequence: head.HeadSequence,
			NudgedTaskIDs:    nudgedTaskIDs,
			Replayed:         false,
		}
		return nil
	})
	if err != nil {
		return NudgeRoomResult{}, err
	}
	return result, nil
}

func (service *Service) roomAuthorForCaller(state *store.State, caller CallerIdentity) protocol.RoomAuthor {
	switch caller.Kind {
	case "run":
		title := ""
		if caller.TaskID != "" {
			if task, exists := state.Tasks[caller.TaskID]; exists {
				title = service.redactor.Redact(task.Title)
			}
		}
		instanceID := resolveCallerInstanceID(state, caller)
		handle := ""
		if instanceID != "" {
			if instance, exists := state.Instances[instanceID]; exists {
				primaryHandle, _ := instanceHandlesInState(state, instance)
				handle = service.redactor.Redact(primaryHandle)
			}
		}
		return protocol.RoomAuthor{
			Kind:          "task",
			TaskID:        caller.TaskID,
			RunID:         caller.RunID,
			InstanceID:    instanceID,
			Handle:        handle,
			Title:         title,
			PrincipalKind: caller.PrincipalKind,
			PrincipalID:   caller.PrincipalID,
			VerifiedNode:  caller.VerifiedNode,
		}
	case "orchestrator-client":
		handle := ""
		for _, mailbox := range state.Mailboxes {
			if mailbox.Kind != "mcp-session" {
				continue
			}
			if (caller.SessionID != "" && mailbox.SessionID == caller.SessionID) ||
				(caller.SessionID == "" && caller.ClientID != "" && mailbox.ClientID == caller.ClientID) {
				handle = service.redactor.Redact(mailbox.Handle)
				break
			}
		}
		return protocol.RoomAuthor{
			Kind:          "orchestrator",
			Handle:        handle,
			ClientID:      service.redactor.Redact(caller.ClientID),
			PrincipalKind: caller.PrincipalKind,
			PrincipalID:   caller.PrincipalID,
			VerifiedNode:  caller.VerifiedNode,
		}
	default:
		operatorID := caller.OperatorID
		if operatorID == "" {
			operatorID = "cli"
		}
		return protocol.RoomAuthor{
			Kind:          "operator",
			OperatorID:    service.redactor.Redact(operatorID),
			PrincipalKind: caller.PrincipalKind,
			PrincipalID:   caller.PrincipalID,
			VerifiedNode:  caller.VerifiedNode,
		}
	}
}

func resolveCallerInstanceID(state *store.State, caller CallerIdentity) string {
	if caller.InstanceID != "" {
		return caller.InstanceID
	}
	if caller.RunID != "" {
		if run, exists := state.Runs[caller.RunID]; exists {
			return run.InstanceID
		}
	}
	return ""
}

func isResidentInstanceCallerInState(state *store.State, caller CallerIdentity) bool {
	if caller.Kind != "run" {
		return false
	}
	instanceID := resolveCallerInstanceID(state, caller)
	if instanceID == "" {
		return false
	}
	instance, exists := state.Instances[instanceID]
	if !exists {
		return false
	}
	if instance.AutoManaged || protocol.IsTerminalInstanceStatus(instance.Status) {
		return false
	}
	if instance.ThreadID != "" && caller.ThreadID != "" && instance.ThreadID != caller.ThreadID {
		return false
	}
	return true
}

func (service *Service) isResidentInstanceCaller(caller CallerIdentity) (bool, error) {
	isResident := false
	err := service.store.Read(func(state *store.State) error {
		isResident = isResidentInstanceCallerInState(state, caller)
		return nil
	})
	return isResident, err
}

func roomEntryMatchesReadChannel(
	entry protocol.RoomMessage,
	readChannel string,
	filterBySubscriptions bool,
	callerSubscriptions []string,
) bool {
	if readChannel == protocol.AllRoomChannels {
		return true
	}
	if readChannel == "" && !filterBySubscriptions {
		return true
	}
	entryChannel := protocol.EffectiveRoomChannel(entry.Channel)
	if readChannel != "" {
		return entryChannel == readChannel
	}
	return protocol.InstanceSubscribesToRoomChannel(callerSubscriptions, entryChannel)
}

func hasMainRoomMessageBetween(messages []protocol.RoomMessage, afterSequence int64, throughSequence int64) bool {
	for _, entry := range messages {
		if entry.Sequence <= afterSequence {
			continue
		}
		if entry.Sequence > throughSequence {
			break
		}
		if entry.Kind == protocol.RoomMessageKindPresence {
			continue
		}
		if protocol.EffectiveRoomChannel(entry.Channel) == protocol.DefaultRoomChannel {
			return true
		}
	}
	return false
}

func hasOtherSubscribedChannelRoomMessageBetween(
	messages []protocol.RoomMessage,
	selectedChannel string,
	subscribedChannels []string,
	afterSequence int64,
	throughSequence int64,
) bool {
	for _, entry := range messages {
		if entry.Sequence <= afterSequence {
			continue
		}
		if entry.Sequence > throughSequence {
			break
		}
		if entry.Kind == protocol.RoomMessageKindPresence {
			continue
		}
		entryChannel := protocol.EffectiveRoomChannel(entry.Channel)
		if entryChannel != selectedChannel && protocol.InstanceSubscribesToRoomChannel(subscribedChannels, entryChannel) {
			return true
		}
	}
	return false
}

func hasOtherChannelRoomMessageBetween(
	messages []protocol.RoomMessage,
	selectedChannel string,
	afterSequence int64,
	throughSequence int64,
) bool {
	for _, entry := range messages {
		if entry.Sequence <= afterSequence {
			continue
		}
		if entry.Sequence > throughSequence {
			break
		}
		if entry.Kind == protocol.RoomMessageKindPresence {
			continue
		}
		if protocol.EffectiveRoomChannel(entry.Channel) != selectedChannel {
			return true
		}
	}
	return false
}

func instanceHandlesInState(state *store.State, instance protocol.AgentInstance) (string, []string) {
	var primaryHandle string
	var handles []string
	foundMailbox := false

	for _, mailbox := range state.Mailboxes {
		if mailbox.Kind != "instance" || mailbox.InstanceID != instance.ID {
			continue
		}
		foundMailbox = true
		if normalized, ok := protocol.NormalizeMailHandle(mailbox.Handle); ok {
			if primaryHandle == "" {
				primaryHandle = normalized
			}
			if !slices.Contains(handles, normalized) {
				handles = append(handles, normalized)
			}
		}
		for _, alias := range mailbox.Aliases {
			if parsedHandle, _, _, ok := protocol.ParseMailAddress(alias); ok {
				if !slices.Contains(handles, parsedHandle) {
					handles = append(handles, parsedHandle)
				}
			} else if normalized, ok := protocol.NormalizeMailHandle(alias); ok {
				if !slices.Contains(handles, normalized) {
					handles = append(handles, normalized)
				}
			}
		}
	}

	if instance.Handle != "" {
		if normalized, ok := protocol.NormalizeMailHandle(instance.Handle); ok {
			if primaryHandle == "" {
				primaryHandle = normalized
			}
			if !slices.Contains(handles, normalized) {
				handles = append(handles, normalized)
			}
		}
	}

	if !foundMailbox && instance.Purpose != nil && instance.Purpose.Name != nil {
		if sanitized, ok := protocol.SanitizeMailHandle(*instance.Purpose.Name); ok {
			if primaryHandle == "" {
				primaryHandle = sanitized
			}
			if !slices.Contains(handles, sanitized) {
				handles = append(handles, sanitized)
			}
		}
	}

	return primaryHandle, handles
}

type releasedMentionTarget struct {
	Handle     string
	InstanceID string
	Status     string
}

func instanceMatchesHandleInState(state *store.State, instance protocol.AgentInstance, mentionedHandle string) bool {
	_, candidateHandles := instanceHandlesInState(state, instance)
	for _, candidateHandle := range candidateHandles {
		if protocol.MatchesHandleMention(candidateHandle, mentionedHandle) {
			return true
		}
	}
	return false
}

func hasOnlineOrchestratorMailboxForHandle(
	state *store.State,
	threadID string,
	excludeSessionID string,
	excludeClientID string,
	mentionedHandle string,
) bool {
	if mentionedHandle == "coordinator" || mentionedHandle == "orchestrator" {
		if attachment, hasAttachment := state.ActiveAttachmentForThread(threadID); hasAttachment && attachment.SessionID != "" {
			if (excludeSessionID == "" || attachment.SessionID != excludeSessionID) &&
				(excludeClientID == "" || attachment.ClientID != excludeClientID) {
				return true
			}
		}
		if thread, hasThread := state.Threads[threadID]; hasThread && thread.Orchestrator != nil && thread.Orchestrator.InstanceID != "" {
			if coordinator, exists := state.Instances[thread.Orchestrator.InstanceID]; exists &&
				!protocol.IsTerminalInstanceStatus(coordinator.Status) &&
				coordinator.Status != "draining" {
				return true
			}
		}
	}
	for _, mailbox := range state.Mailboxes {
		if mailbox.Kind != "mcp-session" || mailbox.Status != "online" {
			continue
		}
		if excludeSessionID != "" && mailbox.SessionID == excludeSessionID {
			continue
		}
		if excludeSessionID == "" && excludeClientID != "" && mailbox.ClientID == excludeClientID {
			continue
		}
		for _, candidateHandle := range mailboxHandles(mailbox) {
			if protocol.MatchesHandleMention(candidateHandle, mentionedHandle) {
				return true
			}
		}
	}
	return false
}

func findReleasedOnlyMentionedHandlesInState(
	state *store.State,
	threadID string,
	excludeInstanceID string,
	excludeSessionID string,
	excludeClientID string,
	parsedMentions protocol.ParsedRoomMentions,
) []releasedMentionTarget {
	if len(parsedMentions.Handles) == 0 {
		return nil
	}
	var targets []releasedMentionTarget
	for _, mentionedHandle := range parsedMentions.Handles {
		if hasOnlineOrchestratorMailboxForHandle(state, threadID, excludeSessionID, excludeClientID, mentionedHandle) {
			continue
		}
		hasLiveMatch := false
		var latestReleased *protocol.AgentInstance
		for instanceID, instance := range state.Instances {
			if instance.ThreadID != threadID || instanceID == excludeInstanceID {
				continue
			}
			if !instanceMatchesHandleInState(state, instance, mentionedHandle) {
				continue
			}
			if !protocol.IsTerminalInstanceStatus(instance.Status) && instance.Status != "draining" {
				hasLiveMatch = true
				break
			}
			if protocol.IsTerminalInstanceStatus(instance.Status) {
				instanceCopy := instance
				if latestReleased == nil {
					latestReleased = &instanceCopy
				} else {
					updatedComparison := compareTimestamps(instanceCopy.UpdatedAt, latestReleased.UpdatedAt)
					if (latestReleased.Status != "released" && instanceCopy.Status == "released") ||
						(latestReleased.Status == instanceCopy.Status &&
							(updatedComparison > 0 ||
								(updatedComparison == 0 && instanceCopy.ID > latestReleased.ID))) {
						latestReleased = &instanceCopy
					}
				}
			}
		}
		if !hasLiveMatch && latestReleased != nil {
			targets = append(targets, releasedMentionTarget{
				Handle:     mentionedHandle,
				InstanceID: latestReleased.ID,
				Status:     latestReleased.Status,
			})
		}
	}
	slices.SortFunc(targets, func(left, right releasedMentionTarget) int {
		if left.Handle != right.Handle {
			return strings.Compare(left.Handle, right.Handle)
		}
		return strings.Compare(left.InstanceID, right.InstanceID)
	})
	return targets
}

func mailboxHandles(mailbox protocol.AgentMailbox) []string {
	var handles []string
	if normalized, ok := protocol.NormalizeMailHandle(mailbox.Handle); ok {
		handles = append(handles, normalized)
	}
	for _, alias := range mailbox.Aliases {
		if parsedHandle, _, _, ok := protocol.ParseMailAddress(alias); ok {
			if !slices.Contains(handles, parsedHandle) {
				handles = append(handles, parsedHandle)
			}
		} else if normalized, ok := protocol.NormalizeMailHandle(alias); ok {
			if !slices.Contains(handles, normalized) {
				handles = append(handles, normalized)
			}
		}
	}
	return handles
}

func instanceMatchesParsedMentions(
	state *store.State,
	instance protocol.AgentInstance,
	parsedMentions protocol.ParsedRoomMentions,
) bool {
	if parsedMentions.All {
		return true
	}
	for _, mentionedChannel := range parsedMentions.Channels {
		if protocol.InstanceSubscribesToRoomChannel(instance.RoomChannels, mentionedChannel) {
			return true
		}
	}
	if len(parsedMentions.Handles) > 0 {
		_, candidateHandles := instanceHandlesInState(state, instance)
		for _, candidateHandle := range candidateHandles {
			for _, mentionedHandle := range parsedMentions.Handles {
				if protocol.MatchesHandleMention(candidateHandle, mentionedHandle) {
					return true
				}
			}
		}
	}
	return false
}

func resolveMentionedThreadInstancesInState(
	state *store.State,
	threadID string,
	excludeInstanceID string,
	parsedMentions protocol.ParsedRoomMentions,
) []string {
	var matchedIDs []string
	for instanceID, instance := range state.Instances {
		if instance.ThreadID != threadID || instanceID == excludeInstanceID {
			continue
		}
		if protocol.IsTerminalInstanceStatus(instance.Status) || instance.Status == "draining" {
			continue
		}
		if instanceMatchesParsedMentions(state, instance, parsedMentions) {
			matchedIDs = append(matchedIDs, instanceID)
		}
	}
	slices.Sort(matchedIDs)
	return matchedIDs
}

func findInstanceActiveTasksInThread(
	state *store.State,
	threadID string,
	instanceID string,
) (runningTaskID string, queuedRoomWakeTaskID string) {
	for taskID, task := range state.Tasks {
		if task.ThreadID != threadID {
			continue
		}
		switch task.Status {
		case "running":
			if (task.Assignment != nil && task.Assignment.InstanceID == instanceID) || task.PlacementInstanceID == instanceID {
				runningTaskID = taskID
			}
		case "ready":
			if task.PlacementInstanceID == instanceID {
				if task.Origin.Kind == "room-wake" && task.AttemptCount == 0 {
					queuedRoomWakeTaskID = taskID
				} else if runningTaskID == "" {
					runningTaskID = taskID
				}
			}
		}
	}
	return runningTaskID, queuedRoomWakeTaskID
}

func formatRoomAuthorLabel(author protocol.RoomAuthor) string {
	if author.Handle != "" {
		return "@" + author.Handle
	}
	switch author.Kind {
	case "task":
		if author.Title != "" {
			return fmt.Sprintf("task %q (%s)", author.Title, author.TaskID)
		}
		if author.TaskID != "" {
			return "task " + author.TaskID
		}
		return "worker run " + author.RunID
	case "orchestrator":
		if author.ClientID != "" {
			return "coordinator (" + author.ClientID + ")"
		}
		return "coordinator"
	case protocol.RoomAuthorKindSystem:
		return "system"
	default:
		if author.OperatorID != "" {
			return "operator (" + author.OperatorID + ")"
		}
		return "operator"
	}
}

func roomWakeSourceThreadID(task protocol.Task) string {
	if trimmed := strings.TrimSpace(task.Origin.RoomThreadID); trimmed != "" {
		return trimmed
	}
	return task.ThreadID
}

func lobbyMailboxForInstanceInState(state *store.State, instanceID string) (protocol.AgentMailbox, bool) {
	if state == nil || instanceID == "" {
		return protocol.AgentMailbox{}, false
	}
	var matched protocol.AgentMailbox
	found := false
	for _, mailbox := range state.Mailboxes {
		if mailbox.Kind != "instance" || mailbox.InstanceID != instanceID {
			continue
		}
		if !found || mailbox.ID < matched.ID {
			matched = mailbox
			found = true
		}
	}
	return matched, found
}

func lobbyChannelsForInstanceInState(state *store.State, instance protocol.AgentInstance) []string {
	if mailbox, found := lobbyMailboxForInstanceInState(state, instance.ID); found && len(mailbox.Channels) > 0 {
		return mailbox.Channels
	}
	return instance.RoomChannels
}

func lobbyReadSequenceForInstanceInState(state *store.State, instanceID string) int64 {
	if mailbox, found := lobbyMailboxForInstanceInState(state, instanceID); found {
		return mailbox.LobbyReadSequence
	}
	return 0
}

func formatRoomWakeMessageBlock(message protocol.RoomMessage) string {
	var builder strings.Builder
	channel := protocol.EffectiveRoomChannel(message.Channel)
	if protocol.IsLobbyThreadID(message.ThreadID) {
		fmt.Fprintf(&builder, "--- Lobby #%d ---\n", message.Sequence)
	} else {
		fmt.Fprintf(&builder, "--- Room #%d ---\n", message.Sequence)
	}
	fmt.Fprintf(&builder, "Channel: %s\n", channel)
	fmt.Fprintf(&builder, "Kind: %s\n", message.Kind)
	fmt.Fprintf(&builder, "Author: %s\n", formatRoomAuthorLabel(message.Author))
	if message.Topic != "" {
		fmt.Fprintf(&builder, "Topic: %s\n", message.Topic)
	}
	if message.ReplyToSequence != nil {
		fmt.Fprintf(&builder, "In-Reply-To: #%d\n", *message.ReplyToSequence)
	}
	if message.SupersedesSequence != nil {
		fmt.Fprintf(&builder, "Supersedes: #%d\n", *message.SupersedesSequence)
	}
	if len(message.ArtifactIDs) > 0 {
		fmt.Fprintf(&builder, "Artifacts: %s\n", strings.Join(message.ArtifactIDs, ", "))
	}
	if message.SourceLeaseID != "" {
		fmt.Fprintf(&builder, "Workspace Lease: %s\n", message.SourceLeaseID)
	}
	builder.WriteString("\n")
	builder.WriteString(message.Body)
	if !strings.HasSuffix(message.Body, "\n") {
		builder.WriteByte('\n')
	}
	return builder.String()
}

func lookupRoomMessagesBySequencesInState(
	state *store.State,
	threadID string,
	sequences []int64,
) []protocol.RoomMessage {
	if len(sequences) == 0 {
		return nil
	}
	wanted := make(map[int64]bool, len(sequences))
	for _, sequence := range sequences {
		if sequence > 0 {
			wanted[sequence] = true
		}
	}
	if len(wanted) == 0 {
		return nil
	}
	messages := make([]protocol.RoomMessage, 0, len(wanted))
	for _, entry := range state.RoomMessages[threadID] {
		if wanted[entry.Sequence] {
			messages = append(messages, entry)
		}
	}
	return messages
}

func renderRoomWakeInstructionsInState(
	state *store.State,
	instance protocol.AgentInstance,
	sourceThreadID string,
	messages []protocol.RoomMessage,
	completedTask *protocol.Task,
	lastReadRoomSequence int64,
	maxSequence int64,
) string {
	if strings.TrimSpace(sourceThreadID) == "" {
		sourceThreadID = instance.ThreadID
	}
	isLobby := protocol.IsLobbyThreadID(sourceThreadID)

	var promptBuilder strings.Builder
	if completedTask != nil {
		fmt.Fprintf(
			&promptBuilder,
			"Prior task %q (%s) has already completed cleanly. Do NOT re-run that completed task from scratch.\n\n",
			completedTask.Title,
			completedTask.ID,
		)
	} else {
		primaryHandle, _ := instanceHandlesInState(state, instance)
		if isLobby {
			switch {
			case len(messages) == 1 && primaryHandle != "":
				fmt.Fprintf(&promptBuilder, "You were woken on lobby #%d (@%s).\n\n", messages[0].Sequence, primaryHandle)
			case len(messages) == 1:
				fmt.Fprintf(&promptBuilder, "You were woken on lobby #%d.\n\n", messages[0].Sequence)
			case primaryHandle != "":
				fmt.Fprintf(&promptBuilder, "You were woken on %d lobby message(s) through #%d (@%s).\n\n", len(messages), maxSequence, primaryHandle)
			default:
				fmt.Fprintf(&promptBuilder, "You were woken on %d lobby message(s) through #%d.\n\n", len(messages), maxSequence)
			}
		} else {
			switch {
			case len(messages) == 1 && primaryHandle != "":
				fmt.Fprintf(&promptBuilder, "You were woken on room #%d (@%s) in thread %s.\n\n", messages[0].Sequence, primaryHandle, instance.ThreadID)
			case len(messages) == 1:
				fmt.Fprintf(&promptBuilder, "You were woken on room #%d in thread %s.\n\n", messages[0].Sequence, instance.ThreadID)
			case primaryHandle != "":
				fmt.Fprintf(&promptBuilder, "You were woken on %d room message(s) through #%d (@%s) in thread %s.\n\n", len(messages), maxSequence, primaryHandle, instance.ThreadID)
			default:
				fmt.Fprintf(&promptBuilder, "You were woken on %d room message(s) through #%d in thread %s.\n\n", len(messages), maxSequence, instance.ThreadID)
			}
		}
	}

	subscribedChannels := instance.RoomChannels
	if isLobby {
		subscribedChannels = lobbyChannelsForInstanceInState(state, instance)
	}

	unsubscribedChannels := []string{}
	if len(messages) > 0 {
		promptBuilder.WriteString("Triggering room messages:\n")
		for _, entry := range messages {
			channel := protocol.EffectiveRoomChannel(entry.Channel)
			authorLabel := formatRoomAuthorLabel(entry.Author)
			fmt.Fprintf(&promptBuilder, "- #%d (%s/%s from %s)\n", entry.Sequence, channel, entry.Kind, authorLabel)
			if !protocol.InstanceSubscribesToRoomChannel(subscribedChannels, channel) && !slices.Contains(unsubscribedChannels, channel) {
				unsubscribedChannels = append(unsubscribedChannels, channel)
			}
		}
		promptBuilder.WriteByte('\n')
	} else if maxSequence > 0 {
		if isLobby {
			fmt.Fprintf(&promptBuilder, "Unread lobby message(s) arrived through #%d.\n\n", maxSequence)
		} else {
			fmt.Fprintf(&promptBuilder, "Unread room message(s) arrived through #%d.\n\n", maxSequence)
		}
	}

	readChannelHint := ""
	if len(unsubscribedChannels) == 1 {
		readChannelHint = unsubscribedChannels[0]
	} else if len(unsubscribedChannels) > 1 {
		readChannelHint = protocol.AllRoomChannels
	}

	actionInstruction := "post any response or peer handoff with `post_room_message`, and finalize this turn with `update_task`."
	if isLobby {
		actionInstruction = fmt.Sprintf("post any response with `post_room_message` (`threadId: %q`), and finalize this turn with `update_task`.", protocol.LobbyThreadID)
	} else if completedTask != nil {
		actionInstruction = "respond with `post_room_message` or reconcile ONLY if required by them, and finalize this follow-up turn with `update_task`."
	}

	if isLobby {
		switch {
		case len(unsubscribedChannels) > 1:
			quotedChannels := make([]string, 0, len(unsubscribedChannels))
			for _, channel := range unsubscribedChannels {
				quotedChannels = append(quotedChannels, fmt.Sprintf("%q", channel))
			}
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`threadId: %q`, `afterSequence: %d`, `channel: %q`) to inspect these lobby messages across unsubscribed channels (%s), %s\n",
				protocol.LobbyThreadID,
				lastReadRoomSequence,
				readChannelHint,
				strings.Join(quotedChannels, ", "),
				actionInstruction,
			)
		case readChannelHint != "":
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`threadId: %q`, `afterSequence: %d`, `channel: %q`) to inspect these lobby messages, %s\n",
				protocol.LobbyThreadID,
				lastReadRoomSequence,
				readChannelHint,
				actionInstruction,
			)
		default:
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`threadId: %q`, `afterSequence: %d`) to inspect these lobby messages, %s\n",
				protocol.LobbyThreadID,
				lastReadRoomSequence,
				actionInstruction,
			)
		}
	} else {
		switch {
		case len(unsubscribedChannels) > 1:
			quotedChannels := make([]string, 0, len(unsubscribedChannels))
			for _, channel := range unsubscribedChannels {
				quotedChannels = append(quotedChannels, fmt.Sprintf("%q", channel))
			}
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`afterSequence: %d`, `channel: %q`) to inspect these room messages across unsubscribed channels (%s), %s\n",
				lastReadRoomSequence,
				readChannelHint,
				strings.Join(quotedChannels, ", "),
				actionInstruction,
			)
		case readChannelHint != "":
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`afterSequence: %d`, `channel: %q`) to inspect these room messages, %s\n",
				lastReadRoomSequence,
				readChannelHint,
				actionInstruction,
			)
		default:
			fmt.Fprintf(
				&promptBuilder,
				"Call `read_room` (`afterSequence: %d`) to inspect these room messages, %s\n",
				lastReadRoomSequence,
				actionInstruction,
			)
		}
	}

	for _, entry := range messages {
		promptBuilder.WriteByte('\n')
		promptBuilder.WriteString(formatRoomWakeMessageBlock(entry))
	}

	return protocol.TruncateUTF8Head(promptBuilder.String(), protocol.PromptMaximumBytes)
}

func (service *Service) createRoomWakeTaskInState(
	state *store.State,
	caller CallerIdentity,
	instance protocol.AgentInstance,
	message protocol.RoomMessage,
	nowText string,
) string {
	sourceThreadID := strings.TrimSpace(message.ThreadID)
	if sourceThreadID == "" {
		sourceThreadID = instance.ThreadID
	}
	isLobby := protocol.IsLobbyThreadID(sourceThreadID)

	workspaceCaller := caller
	explicitSourceLeaseID := message.SourceLeaseID
	if isLobby {
		workspaceCaller = CallerIdentity{}
		explicitSourceLeaseID = ""
	}
	requirements, retainedLeaseID := resolveRoomWakeWorkspaceInState(state, workspaceCaller, instance, explicitSourceLeaseID)

	channel := protocol.EffectiveRoomChannel(message.Channel)
	authorLabel := formatRoomAuthorLabel(message.Author)
	title := fmt.Sprintf("Room #%d (%s/%s) from %s", message.Sequence, channel, message.Kind, authorLabel)
	submissionID := fmt.Sprintf("room-seq-%d", message.Sequence)
	originRoomThreadID := ""
	readCursorSequence := instance.LastReadRoomSequence
	if isLobby {
		title = fmt.Sprintf("Lobby #%d (%s/%s) from %s", message.Sequence, channel, message.Kind, authorLabel)
		submissionID = fmt.Sprintf("lobby-seq-%d", message.Sequence)
		originRoomThreadID = protocol.LobbyThreadID
		readCursorSequence = lobbyReadSequenceForInstanceInState(state, instance.ID)
	}
	title = protocol.TruncateUTF8Head(title, 240)

	instructions := renderRoomWakeInstructionsInState(
		state,
		instance,
		sourceThreadID,
		[]protocol.RoomMessage{message},
		nil,
		readCursorSequence,
		message.Sequence,
	)

	taskID := protocol.NewIdentifier("task")
	task := protocol.Task{
		ID:       taskID,
		ThreadID: instance.ThreadID,
		Origin: protocol.TaskOrigin{
			Kind:          "room-wake",
			SubmissionID:  submissionID,
			RoomThreadID:  originRoomThreadID,
			RoomSequences: []int64{message.Sequence},
			ClientID:      caller.ClientID,
			RunID:         caller.RunID,
			TaskID:        caller.TaskID,
			InstanceID:    resolveCallerInstanceID(state, caller),
		},
		Title:                title,
		Instructions:         instructions,
		Status:               "ready",
		AttemptCount:         0,
		MaxAttempts:          protocol.MaximumTaskAttempts,
		Dependencies:         []protocol.TaskDependency{},
		Requirements:         requirements,
		PlacementInstanceID:  instance.ID,
		PreferredInstanceID:  instance.ID,
		RetainedLeaseID:      retainedLeaseID,
		LastReadRoomSequence: instance.LastReadRoomSequence,
		CreatedAt:            nowText,
		UpdatedAt:            nowText,
	}
	state.Tasks[taskID] = task
	return taskID
}

func appendUniqueSortedRoomSequence(sequences []int64, sequence int64) []int64 {
	if sequence <= 0 {
		return sequences
	}
	if slices.Contains(sequences, sequence) {
		return sequences
	}
	updated := append(slices.Clone(sequences), sequence)
	slices.Sort(updated)
	return updated
}

func findQueuedRoomWakeTaskContainingSequenceInState(
	state *store.State,
	threadID string,
	instanceID string,
	sequence int64,
) string {
	var matchingTaskIDs []string
	for taskID, task := range state.Tasks {
		if task.ThreadID == threadID &&
			roomWakeSourceThreadID(task) == threadID &&
			task.Status == "ready" &&
			task.PlacementInstanceID == instanceID &&
			task.Origin.Kind == "room-wake" &&
			task.AttemptCount == 0 &&
			slices.Contains(roomWakeEmbeddedSequences(task), sequence) {
			matchingTaskIDs = append(matchingTaskIDs, taskID)
		}
	}
	if len(matchingTaskIDs) == 0 {
		return ""
	}
	slices.Sort(matchingTaskIDs)
	return matchingTaskIDs[0]
}

func allQueuedWakeSequencesSupersededInState(
	state *store.State,
	threadID string,
	embeddedSequences []int64,
	newlySupersededSequence int64,
) bool {
	if len(embeddedSequences) == 0 {
		return false
	}
	supersededSequences := map[int64]bool{}
	if newlySupersededSequence > 0 {
		supersededSequences[newlySupersededSequence] = true
	}
	for _, entry := range state.RoomMessages[threadID] {
		if entry.SupersedesSequence != nil && *entry.SupersedesSequence > 0 {
			supersededSequences[*entry.SupersedesSequence] = true
		}
	}
	for _, sequence := range embeddedSequences {
		if !supersededSequences[sequence] {
			return false
		}
	}
	return true
}

func resolveIncomingWakeSourceLeaseIDInState(
	state *store.State,
	caller CallerIdentity,
	instance protocol.AgentInstance,
	explicitSourceLeaseID string,
) string {
	if resolvedWorkspace, ok := resolveReadOnlySourceLeaseForWakeInState(state, caller, instance, nil, explicitSourceLeaseID); ok {
		return strings.TrimSpace(resolvedWorkspace.SourceLeaseID)
	}
	if preservedWorkspace, ok := preserveUnavailableReadOnlySourceLeaseForWakeInState(state, instance, explicitSourceLeaseID); ok {
		return strings.TrimSpace(preservedWorkspace.SourceLeaseID)
	}
	return ""
}

func findQueuedRoomWakeTaskForMessageInState(
	state *store.State,
	caller CallerIdentity,
	threadID string,
	instance protocol.AgentInstance,
	message protocol.RoomMessage,
) (string, bool) {
	sourceThreadID := strings.TrimSpace(message.ThreadID)
	if sourceThreadID == "" {
		sourceThreadID = threadID
	}
	isLobby := protocol.IsLobbyThreadID(sourceThreadID)

	var queuedTasks []protocol.Task
	for _, task := range state.Tasks {
		if task.ThreadID == threadID &&
			roomWakeSourceThreadID(task) == sourceThreadID &&
			task.Status == "ready" &&
			task.PlacementInstanceID == instance.ID &&
			task.Origin.Kind == "room-wake" &&
			task.AttemptCount == 0 {
			queuedTasks = append(queuedTasks, task)
		}
	}
	if len(queuedTasks) == 0 {
		return "", false
	}
	slices.SortFunc(queuedTasks, func(left, right protocol.Task) int {
		if compared := cmp.Compare(left.CreatedAt, right.CreatedAt); compared != 0 {
			return compared
		}
		return cmp.Compare(left.ID, right.ID)
	})

	incomingSourceLeaseID := ""
	if !isLobby {
		incomingSourceLeaseID = resolveIncomingWakeSourceLeaseIDInState(state, caller, instance, message.SourceLeaseID)
	}

	if message.SupersedesSequence != nil && *message.SupersedesSequence > 0 {
		for _, task := range queuedTasks {
			embeddedSequences := roomWakeEmbeddedSequences(task)
			if !slices.Contains(embeddedSequences, *message.SupersedesSequence) {
				continue
			}
			existingSourceLeaseID := ""
			if task.Requirements.Workspace != nil {
				existingSourceLeaseID = strings.TrimSpace(task.Requirements.Workspace.SourceLeaseID)
			}
			needsLeaseChange := incomingSourceLeaseID != "" && existingSourceLeaseID != "" && incomingSourceLeaseID != existingSourceLeaseID
			if !needsLeaseChange {
				return task.ID, incomingSourceLeaseID != ""
			}
			if allQueuedWakeSequencesSupersededInState(state, sourceThreadID, embeddedSequences, *message.SupersedesSequence) {
				return task.ID, true
			}
		}
	}

	for _, task := range queuedTasks {
		existingSourceLeaseID := ""
		if task.Requirements.Workspace != nil {
			existingSourceLeaseID = strings.TrimSpace(task.Requirements.Workspace.SourceLeaseID)
		}
		if incomingSourceLeaseID == "" || existingSourceLeaseID == "" || existingSourceLeaseID == incomingSourceLeaseID {
			return task.ID, false
		}
	}
	return "", false
}

func appendMessageToQueuedRoomWakeTaskInState(
	state *store.State,
	caller CallerIdentity,
	taskID string,
	instance protocol.AgentInstance,
	message protocol.RoomMessage,
	effectiveSourceLeaseID string,
	replaceSourceLease bool,
	nowText string,
) {
	task, exists := state.Tasks[taskID]
	if !exists {
		return
	}
	sourceThreadID := roomWakeSourceThreadID(task)
	isLobby := protocol.IsLobbyThreadID(sourceThreadID)
	isStructuredWake := len(task.Origin.RoomSequences) > 0 && strings.Contains(task.Instructions, "Triggering room messages:\n")
	channel := protocol.EffectiveRoomChannel(message.Channel)
	authorLabel := formatRoomAuthorLabel(message.Author)
	embeddedSequences := appendUniqueSortedRoomSequence(roomWakeEmbeddedSequences(task), message.Sequence)
	maxSequence := message.Sequence
	if len(embeddedSequences) > 0 && embeddedSequences[len(embeddedSequences)-1] > maxSequence {
		maxSequence = embeddedSequences[len(embeddedSequences)-1]
	}
	if isLobby {
		task.Title = protocol.TruncateUTF8Head(
			fmt.Sprintf("Lobby messages through #%d (latest %s/%s from %s)", maxSequence, channel, message.Kind, authorLabel),
			240,
		)
		task.Origin.SubmissionID = fmt.Sprintf("lobby-seq-%d", maxSequence)
		task.Origin.RoomThreadID = protocol.LobbyThreadID
	} else {
		task.Title = protocol.TruncateUTF8Head(
			fmt.Sprintf("Room messages through #%d (latest %s/%s from %s)", maxSequence, channel, message.Kind, authorLabel),
			240,
		)
		task.Origin.SubmissionID = fmt.Sprintf("room-seq-%d", maxSequence)
	}
	task.Origin.RoomSequences = embeddedSequences

	var completedOriginTask *protocol.Task
	if !isLobby && task.Origin.TaskID != "" {
		if originTask, originExists := state.Tasks[task.Origin.TaskID]; originExists && originTask.Status == "completed" {
			originCopy := originTask
			completedOriginTask = &originCopy
		}
	}
	readCursorSequence := task.LastReadRoomSequence
	subscribedChannels := instance.RoomChannels
	if isLobby {
		readCursorSequence = lobbyReadSequenceForInstanceInState(state, instance.ID)
		subscribedChannels = lobbyChannelsForInstanceInState(state, instance)
	}
	resolvedMessages := lookupRoomMessagesBySequencesInState(state, sourceThreadID, embeddedSequences)
	if isStructuredWake && len(resolvedMessages) == len(embeddedSequences) {
		task.Instructions = renderRoomWakeInstructionsInState(
			state,
			instance,
			sourceThreadID,
			resolvedMessages,
			completedOriginTask,
			readCursorSequence,
			maxSequence,
		)
	} else {
		var headerBuilder strings.Builder
		if isLobby {
			fmt.Fprintf(&headerBuilder, "Additional coalesced lobby message: #%d (%s/%s from %s)\n", message.Sequence, channel, message.Kind, authorLabel)
		} else {
			fmt.Fprintf(&headerBuilder, "Additional coalesced room message: #%d (%s/%s from %s)\n", message.Sequence, channel, message.Kind, authorLabel)
		}
		if !protocol.InstanceSubscribesToRoomChannel(subscribedChannels, channel) {
			channelHintMarker := fmt.Sprintf("`channel: %q`", channel)
			if !strings.Contains(task.Instructions, channelHintMarker) {
				if isLobby {
					fmt.Fprintf(
						&headerBuilder,
						"Call `read_room` (`threadId: %q`, `afterSequence: %d`, `channel: %q`) to inspect unread lobby #%d on unsubscribed channel %q.\n",
						protocol.LobbyThreadID,
						readCursorSequence,
						channel,
						message.Sequence,
						channel,
					)
				} else {
					fmt.Fprintf(
						&headerBuilder,
						"Call `read_room` (`afterSequence: %d`, `channel: %q`) to inspect unread room #%d on unsubscribed channel %q.\n",
						readCursorSequence,
						channel,
						message.Sequence,
						channel,
					)
				}
			}
		}
		headerBuilder.WriteByte('\n')
		combined := headerBuilder.String() + task.Instructions + "\n" + formatRoomWakeMessageBlock(message)
		task.Instructions = protocol.TruncateUTF8Head(combined, protocol.PromptMaximumBytes)
	}

	if !isLobby {
		if replaceSourceLease && task.RetainedLeaseID == "" {
			if resolvedWorkspace, ok := resolveReadOnlySourceLeaseForWakeInState(state, caller, instance, nil, effectiveSourceLeaseID); ok {
				task.Requirements.Workspace = resolvedWorkspace
			} else if preservedWorkspace, ok := preserveUnavailableReadOnlySourceLeaseForWakeInState(state, instance, effectiveSourceLeaseID); ok {
				task.Requirements.Workspace = preservedWorkspace
			}
		} else if task.RetainedLeaseID == "" && (task.Requirements.Workspace == nil || task.Requirements.Workspace.SourceLeaseID == "") {
			resolvedRequirements, resolvedRetainedLeaseID := resolveRoomWakeWorkspaceInState(state, caller, instance, effectiveSourceLeaseID)
			if resolvedRetainedLeaseID != "" {
				task.Requirements = resolvedRequirements
				task.RetainedLeaseID = resolvedRetainedLeaseID
			} else if resolvedRequirements.Workspace != nil && resolvedRequirements.Workspace.SourceLeaseID != "" {
				task.Requirements = resolvedRequirements
			} else if preservedWorkspace, ok := preserveUnavailableReadOnlySourceLeaseForWakeInState(state, instance, effectiveSourceLeaseID); ok {
				task.Requirements.Workspace = preservedWorkspace
			}
		}
	}
	task.UpdatedAt = nowText
	state.Tasks[taskID] = task
}

func roomWakeEmbeddedSequences(task protocol.Task) []int64 {
	if len(task.Origin.RoomSequences) > 0 {
		var sequences []int64
		for _, sequence := range task.Origin.RoomSequences {
			sequences = appendUniqueSortedRoomSequence(sequences, sequence)
		}
		if len(sequences) > 0 {
			return sequences
		}
	}
	if submissionSequence, ok := parseRoomWakeSubmissionSequence(task.Origin.SubmissionID); ok {
		return []int64{submissionSequence}
	}
	return nil
}

func parseRoomWakeSubmissionSequence(submissionID string) (int64, bool) {
	trimmedInput := strings.TrimSpace(submissionID)
	trimmed, hasPrefix := strings.CutPrefix(trimmedInput, "room-seq-")
	if !hasPrefix {
		trimmed, hasPrefix = strings.CutPrefix(trimmedInput, "lobby-seq-")
	}
	if !hasPrefix || trimmed == "" {
		return 0, false
	}
	sequence, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || sequence <= 0 {
		return 0, false
	}
	return sequence, true
}

func collectUnreadRoomMessagesForTaskInState(
	state *store.State,
	instance protocol.AgentInstance,
	task protocol.Task,
	completedRunID string,
) []protocol.RoomMessage {
	allMessages := state.RoomMessages[task.ThreadID]
	if len(allMessages) == 0 || task.RequiredRoomSequence <= task.LastReadRoomSequence {
		return nil
	}

	repliedSequences := map[int64]bool{}
	if completedRunID != "" {
		for _, entry := range allMessages {
			if entry.Author.RunID == completedRunID && entry.ReplyToSequence != nil && *entry.ReplyToSequence > 0 {
				repliedSequences[*entry.ReplyToSequence] = true
			}
		}
	}

	var relevant []protocol.RoomMessage
	for _, entry := range allMessages {
		if entry.Sequence <= task.LastReadRoomSequence {
			continue
		}
		if entry.Sequence > task.RequiredRoomSequence {
			break
		}
		if repliedSequences[entry.Sequence] {
			continue
		}
		explicitlyNudged := slices.Contains(task.NudgedRoomSequences, entry.Sequence)
		if entry.Wake != nil && !*entry.Wake && !explicitlyNudged {
			continue
		}
		if entry.Author.InstanceID != "" && entry.Author.InstanceID == instance.ID {
			continue
		}
		parsedMentions := parsedMentionsForRoomMessage(entry)
		isRelevant := entry.Sequence == task.RequiredRoomSequence ||
			explicitlyNudged ||
			instanceMatchesParsedMentions(state, instance, parsedMentions)
		if isRelevant {
			relevant = append(relevant, entry)
		}
	}
	return relevant
}

func (service *Service) createUnreadRoomFollowUpWakeTaskInState(
	state *store.State,
	instance protocol.AgentInstance,
	completedTask protocol.Task,
	completedRun protocol.Run,
	messages []protocol.RoomMessage,
	effectiveSourceLeaseID string,
	priorOutput string,
	nowText string,
) string {
	requirements, retainedLeaseID := resolveRoomWakeWorkspaceInState(state, CallerIdentity{}, instance, effectiveSourceLeaseID)
	if retainedLeaseID == "" && (requirements.Workspace == nil || requirements.Workspace.SourceLeaseID == "") && strings.TrimSpace(effectiveSourceLeaseID) != "" {
		if preservedWorkspace, ok := preserveUnavailableReadOnlySourceLeaseForWakeInState(state, instance, effectiveSourceLeaseID); ok {
			requirements.Workspace = preservedWorkspace
		}
	}

	maxSequence := completedTask.RequiredRoomSequence
	var roomSequences []int64
	for _, unreadMessage := range messages {
		roomSequences = appendUniqueSortedRoomSequence(roomSequences, unreadMessage.Sequence)
	}
	if len(roomSequences) > 0 {
		maxSequence = roomSequences[len(roomSequences)-1]
	} else if maxSequence > 0 {
		roomSequences = []int64{maxSequence}
	}

	title := fmt.Sprintf("Room follow-up #%d after %s", maxSequence, completedTask.Title)
	if len(messages) > 1 {
		title = fmt.Sprintf(
			"Room follow-up #%d..#%d after %s",
			messages[0].Sequence,
			messages[len(messages)-1].Sequence,
			completedTask.Title,
		)
	}
	title = protocol.TruncateUTF8Head(title, 240)

	completedCopy := completedTask
	instructions := renderRoomWakeInstructionsInState(
		state,
		instance,
		completedTask.ThreadID,
		messages,
		&completedCopy,
		completedTask.LastReadRoomSequence,
		maxSequence,
	)

	taskID := protocol.NewIdentifier("task")
	followUpTask := protocol.Task{
		ID:       taskID,
		ThreadID: completedTask.ThreadID,
		Origin: protocol.TaskOrigin{
			Kind:          "room-wake",
			SubmissionID:  fmt.Sprintf("room-seq-%d", maxSequence),
			RoomSequences: roomSequences,
			TaskID:        completedTask.ID,
			RunID:         completedRun.ID,
			InstanceID:    instance.ID,
		},
		Title:                title,
		Instructions:         instructions,
		Status:               "ready",
		AttemptCount:         0,
		MaxAttempts:          1,
		Dependencies:         []protocol.TaskDependency{},
		Requirements:         requirements,
		PlacementInstanceID:  instance.ID,
		PreferredInstanceID:  instance.ID,
		RetainedLeaseID:      retainedLeaseID,
		LastRunOutput:        priorOutput,
		LastReadRoomSequence: completedTask.LastReadRoomSequence,
		RequiredRoomSequence: 0,
		NudgedAtRoomSequence: completedTask.RequiredRoomSequence,
		CreatedAt:            nowText,
		UpdatedAt:            nowText,
	}
	state.Tasks[taskID] = followUpTask
	return taskID
}

func callerIdentityForRoomMessageAuthor(author protocol.RoomAuthor) CallerIdentity {
	if author.Kind != "task" || (author.RunID == "" && author.TaskID == "" && author.InstanceID == "") {
		return CallerIdentity{}
	}
	return CallerIdentity{
		Kind:       "run",
		RunID:      author.RunID,
		TaskID:     author.TaskID,
		InstanceID: author.InstanceID,
	}
}

func (service *Service) enqueueUnreadRoomFollowUpWakeTaskInState(
	state *store.State,
	instance protocol.AgentInstance,
	completedTask protocol.Task,
	completedRun protocol.Run,
	nowText string,
) string {
	if instance.Status != "idle" && instance.Status != "ready" {
		return ""
	}
	unreadMessages := collectUnreadRoomMessagesForTaskInState(state, instance, completedTask, completedRun.ID)

	if len(unreadMessages) == 0 && len(state.RoomMessages[completedTask.ThreadID]) > 0 {
		return ""
	}

	var priorOutput string
	if completedRun.Output != "" {
		priorOutput = protocol.TruncateUTF8Head(completedRun.Output, 4000)
	} else if completedTask.Summary != "" {
		priorOutput = protocol.TruncateUTF8Head(service.redactor.Redact(completedTask.Summary), 4000)
	}

	completedSourceLeaseID := ""
	if completedTask.Requirements.Workspace != nil {
		completedSourceLeaseID = strings.TrimSpace(completedTask.Requirements.Workspace.SourceLeaseID)
	}

	if len(unreadMessages) == 0 {
		fallbackMessage := protocol.RoomMessage{
			Sequence:      completedTask.RequiredRoomSequence,
			SourceLeaseID: completedSourceLeaseID,
		}
		if queuedWakeTaskID, _ := findQueuedRoomWakeTaskForMessageInState(state, CallerIdentity{}, completedTask.ThreadID, instance, fallbackMessage); queuedWakeTaskID != "" {
			queuedTask := state.Tasks[queuedWakeTaskID]
			if queuedTask.LastRunOutput == "" && priorOutput != "" {
				queuedTask.LastRunOutput = priorOutput
			}
			if queuedTask.NudgedAtRoomSequence < completedTask.RequiredRoomSequence {
				queuedTask.NudgedAtRoomSequence = completedTask.RequiredRoomSequence
			}
			queuedTask.UpdatedAt = nowText
			state.Tasks[queuedWakeTaskID] = queuedTask
			return queuedWakeTaskID
		}
		return service.createUnreadRoomFollowUpWakeTaskInState(state, instance, completedTask, completedRun, nil, completedSourceLeaseID, priorOutput, nowText)
	}

	type pendingFollowUpGroup struct {
		sourceLeaseID string
		messages      []protocol.RoomMessage
	}
	var pendingGroups []pendingFollowUpGroup
	var touchedTaskIDs []string
	recordTouchedTask := func(taskID string) {
		if taskID != "" && !slices.Contains(touchedTaskIDs, taskID) {
			touchedTaskIDs = append(touchedTaskIDs, taskID)
		}
	}

	for _, unreadMessage := range unreadMessages {
		if existingTaskID := findQueuedRoomWakeTaskContainingSequenceInState(state, completedTask.ThreadID, instance.ID, unreadMessage.Sequence); existingTaskID != "" {
			recordTouchedTask(existingTaskID)
			continue
		}

		effectiveSourceLeaseID := strings.TrimSpace(unreadMessage.SourceLeaseID)
		if effectiveSourceLeaseID == "" {
			if authorCaller := callerIdentityForRoomMessageAuthor(unreadMessage.Author); authorCaller.Kind == "run" {
				if inferredWorkspace, ok := resolveReadOnlySourceLeaseForWakeInState(state, authorCaller, instance, nil, ""); ok {
					effectiveSourceLeaseID = strings.TrimSpace(inferredWorkspace.SourceLeaseID)
				}
			}
		}
		if effectiveSourceLeaseID == "" {
			effectiveSourceLeaseID = completedSourceLeaseID
		}
		matchMessage := unreadMessage
		matchMessage.SourceLeaseID = effectiveSourceLeaseID

		if queuedWakeTaskID, replaceSourceLease := findQueuedRoomWakeTaskForMessageInState(state, CallerIdentity{}, completedTask.ThreadID, instance, matchMessage); queuedWakeTaskID != "" {
			appendMessageToQueuedRoomWakeTaskInState(state, CallerIdentity{}, queuedWakeTaskID, instance, unreadMessage, effectiveSourceLeaseID, replaceSourceLease, nowText)
			recordTouchedTask(queuedWakeTaskID)
			continue
		}

		resolvedSourceLeaseID := resolveIncomingWakeSourceLeaseIDInState(state, CallerIdentity{}, instance, effectiveSourceLeaseID)

		matchedGroupIndex := -1
		if unreadMessage.SupersedesSequence != nil && *unreadMessage.SupersedesSequence > 0 {
			for groupIndex := range pendingGroups {
				groupSequences := make([]int64, 0, len(pendingGroups[groupIndex].messages))
				containsSuperseded := false
				for _, existing := range pendingGroups[groupIndex].messages {
					groupSequences = append(groupSequences, existing.Sequence)
					if existing.Sequence == *unreadMessage.SupersedesSequence {
						containsSuperseded = true
					}
				}
				if !containsSuperseded {
					continue
				}
				groupLeaseID := pendingGroups[groupIndex].sourceLeaseID
				needsLeaseChange := resolvedSourceLeaseID != "" && groupLeaseID != "" && resolvedSourceLeaseID != groupLeaseID
				if !needsLeaseChange || allQueuedWakeSequencesSupersededInState(state, completedTask.ThreadID, groupSequences, *unreadMessage.SupersedesSequence) {
					matchedGroupIndex = groupIndex
					if resolvedSourceLeaseID != "" {
						pendingGroups[groupIndex].sourceLeaseID = resolvedSourceLeaseID
					}
					break
				}
			}
		}
		if matchedGroupIndex < 0 {
			for groupIndex := range pendingGroups {
				groupLeaseID := pendingGroups[groupIndex].sourceLeaseID
				if resolvedSourceLeaseID == "" || groupLeaseID == "" || groupLeaseID == resolvedSourceLeaseID {
					matchedGroupIndex = groupIndex
					if groupLeaseID == "" && resolvedSourceLeaseID != "" {
						pendingGroups[groupIndex].sourceLeaseID = resolvedSourceLeaseID
					}
					break
				}
			}
		}
		if matchedGroupIndex >= 0 {
			pendingGroups[matchedGroupIndex].messages = append(pendingGroups[matchedGroupIndex].messages, unreadMessage)
		} else {
			pendingGroups = append(pendingGroups, pendingFollowUpGroup{
				sourceLeaseID: resolvedSourceLeaseID,
				messages:      []protocol.RoomMessage{unreadMessage},
			})
		}
	}

	for _, taskID := range touchedTaskIDs {
		queuedTask := state.Tasks[taskID]
		if queuedTask.LastRunOutput == "" && priorOutput != "" {
			queuedTask.LastRunOutput = priorOutput
		}
		if queuedTask.NudgedAtRoomSequence < completedTask.RequiredRoomSequence {
			queuedTask.NudgedAtRoomSequence = completedTask.RequiredRoomSequence
		}
		queuedTask.UpdatedAt = nowText
		state.Tasks[taskID] = queuedTask
	}

	var firstResultTaskID string
	if len(touchedTaskIDs) > 0 {
		firstResultTaskID = touchedTaskIDs[0]
	}
	for _, group := range pendingGroups {
		createdTaskID := service.createUnreadRoomFollowUpWakeTaskInState(
			state,
			instance,
			completedTask,
			completedRun,
			group.messages,
			group.sourceLeaseID,
			priorOutput,
			nowText,
		)
		if firstResultTaskID == "" {
			firstResultTaskID = createdTaskID
		}
	}
	return firstResultTaskID
}

func cancelSupersededQueuedRoomWakeTasksInState(
	state *store.State,
	threadID string,
	instanceID string,
	completedRunID string,
	nowText string,
) {
	if completedRunID == "" {
		return
	}
	repliedSequences := map[int64]bool{}
	for _, entry := range state.RoomMessages[threadID] {
		if entry.Author.RunID == completedRunID && entry.ReplyToSequence != nil && *entry.ReplyToSequence > 0 {
			repliedSequences[*entry.ReplyToSequence] = true
		}
	}
	lobbyRepliedSequences := map[int64]bool{}
	if !protocol.IsLobbyThreadID(threadID) {
		for _, entry := range state.RoomMessages[protocol.LobbyThreadID] {
			if entry.Author.RunID == completedRunID && entry.ReplyToSequence != nil && *entry.ReplyToSequence > 0 {
				lobbyRepliedSequences[*entry.ReplyToSequence] = true
			}
		}
	}
	deliveredSequences := map[int64]bool{}
	completedRunLeaseID := ""
	completedRunSourceLeaseID := ""
	if completedRun, exists := state.Runs[completedRunID]; exists {
		for _, deliveredSequence := range completedRun.DeliveredRoomSequences {
			if deliveredSequence > 0 {
				deliveredSequences[deliveredSequence] = true
			}
		}
		if completedRun.WorkspaceLeaseID != nil {
			completedRunLeaseID = strings.TrimSpace(*completedRun.WorkspaceLeaseID)
			if runLease, leaseExists := state.WorkspaceLeases[completedRunLeaseID]; leaseExists && runLease.SourceLeaseID != "" {
				completedRunSourceLeaseID = strings.TrimSpace(runLease.SourceLeaseID)
			}
		}
	}
	if len(repliedSequences) == 0 && len(deliveredSequences) == 0 && len(lobbyRepliedSequences) == 0 {
		return
	}
	for taskID, task := range state.Tasks {
		if task.ThreadID != threadID ||
			task.Status != "ready" ||
			task.PlacementInstanceID != instanceID ||
			task.Origin.Kind != "room-wake" ||
			task.AttemptCount != 0 {
			continue
		}
		embeddedSequences := roomWakeEmbeddedSequences(task)
		if len(embeddedSequences) == 0 {
			continue
		}

		sourceThreadID := roomWakeSourceThreadID(task)
		if protocol.IsLobbyThreadID(sourceThreadID) {
			if len(lobbyRepliedSequences) == 0 {
				continue
			}
			allLobbyReplied := true
			for _, sequence := range embeddedSequences {
				if !lobbyRepliedSequences[sequence] {
					allLobbyReplied = false
					break
				}
			}
			if allLobbyReplied {
				task.Status = "cancelled"
				task.Summary = fmt.Sprintf("lobby #%d already replied to during prior run", embeddedSequences[len(embeddedSequences)-1])
				task.UpdatedAt = nowText
				task.FinishedAt = nowText
				state.Tasks[taskID] = task
			}
			continue
		}
		if sourceThreadID != threadID {
			continue
		}

		isLegacyUnstructuredWake := !strings.Contains(task.Instructions, "Triggering room messages:\n")
		wakeSourceLeaseID := ""
		if task.Requirements.Workspace != nil {
			wakeSourceLeaseID = strings.TrimSpace(task.Requirements.Workspace.SourceLeaseID)
		}
		wakeRetainedLeaseID := strings.TrimSpace(task.RetainedLeaseID)
		bindsDifferentLease := false
		if wakeSourceLeaseID != "" {
			if completedRunSourceLeaseID != wakeSourceLeaseID && completedRunLeaseID != wakeSourceLeaseID {
				bindsDifferentLease = true
			}
		} else if wakeRetainedLeaseID != "" {
			if completedRunLeaseID != wakeRetainedLeaseID {
				bindsDifferentLease = true
			}
		}
		allowDeliveredCancellation := !isLegacyUnstructuredWake && !bindsDifferentLease

		allHandled := true
		for _, sequence := range embeddedSequences {
			if !repliedSequences[sequence] && (!allowDeliveredCancellation || !deliveredSequences[sequence]) {
				allHandled = false
				break
			}
		}
		if allHandled {
			task.Status = "cancelled"
			task.Summary = fmt.Sprintf("room #%d already read or replied to during prior run", embeddedSequences[len(embeddedSequences)-1])
			task.UpdatedAt = nowText
			task.FinishedAt = nowText
			state.Tasks[taskID] = task
		}
	}
}

func lobbyTargetsMailbox(mailbox protocol.AgentMailbox, handles []string, message protocol.RoomMessage, mentions protocol.ParsedRoomMentions, operator bool) bool {
	return (operator && mentions.All) || matchesAnyHandle(handles, mentions.Handles) ||
		(message.Kind == "question" && protocol.InstanceSubscribesToRoomChannel(mailbox.Channels, message.Channel))
}

func (service *Service) resolveLobbyNotificationTargetsInState(
	state *store.State,
	caller CallerIdentity,
	callerInstanceID string,
	authorMailboxID string,
	message protocol.RoomMessage,
	parsedMentions protocol.ParsedRoomMentions,
	allowResidentWakes bool,
	wakeEnabled bool,
	now time.Time,
) ([]string, []*orchestratorClientSession, []NotifiedMailbox) {
	if state == nil || message.Kind == protocol.RoomMessageKindPresence {
		return nil, nil, nil
	}
	callerSessionID := ""
	callerClientID := ""
	if caller.Kind == "orchestrator-client" {
		callerSessionID = caller.SessionID
		callerClientID = caller.ClientID
	}

	var residentInstanceIDs []string
	var sessions []*orchestratorClientSession
	var notified []NotifiedMailbox
	seenSessions := map[*orchestratorClientSession]bool{}

	for _, mailbox := range state.Mailboxes {
		if !protocol.IsLobbyMemberMailbox(mailbox) {
			continue
		}
		if authorMailboxID != "" && mailbox.ID == authorMailboxID {
			continue
		}
		candidateHandles := lobbyCandidateHandlesForMailbox(state, mailbox)
		if isLobbyMessageAuthoredByMailbox(state, message, mailbox, candidateHandles) {
			continue
		}
		if mailbox.Kind == "mcp-session" && caller.Kind == "orchestrator-client" {
			if (callerSessionID != "" && mailbox.SessionID == callerSessionID) ||
				(callerSessionID == "" && callerClientID != "" && mailbox.ClientID == callerClientID) {
				continue
			}
		}
		if mailbox.Kind == "instance" && callerInstanceID != "" && mailbox.InstanceID == callerInstanceID {
			continue
		}

		if !lobbyTargetsMailbox(mailbox, candidateHandles, message, parsedMentions, caller.Kind == "operator") {
			continue
		}

		switch mailbox.Kind {
		case "mcp-session":
			if mailbox.Status != "online" {
				if !mailbox.LobbyHidden {
					notified = append(notified, NotifiedMailbox{
						Address:      mailbox.Address,
						DeliveryMode: deliveryModeForMailbox(mailbox, wakeEnabled),
					})
				}
				continue
			}
			if mailbox.SessionID == "" {
				notified = append(notified, NotifiedMailbox{
					Address:      mailbox.Address,
					DeliveryMode: deliveryModeForMailbox(mailbox, wakeEnabled),
				})
				continue
			}
			authorizedSession, allowed := service.lookupAuthorizedLobbySessionInState(state, mailbox.SessionID, message.Channel, now)
			if !allowed {
				service.clientsMutex.RLock()
				_, liveSessionExists := service.clients[mailbox.SessionID]
				service.clientsMutex.RUnlock()
				if !liveSessionExists {
					// Mailboxes without an active WebSocket session (such as direct HTTP MCP sessions)
					// still appear in notifiedMailboxes with their derived delivery mode.
					notified = append(notified, NotifiedMailbox{
						Address:      mailbox.Address,
						DeliveryMode: deliveryModeForMailbox(mailbox, wakeEnabled),
					})
				}
				continue
			}
			notified = append(notified, NotifiedMailbox{
				Address:      mailbox.Address,
				DeliveryMode: deliveryModeForMailbox(mailbox, wakeEnabled),
			})
			if wakeEnabled && !seenSessions[authorizedSession] {
				seenSessions[authorizedSession] = true
				sessions = append(sessions, authorizedSession)
			}
		case "instance":
			if mailbox.InstanceID == "" || mailbox.Status == "released" {
				continue
			}
			instance, exists := state.Instances[mailbox.InstanceID]
			if !exists || instance.AutoManaged {
				continue
			}
			if protocol.IsTerminalInstanceStatus(instance.Status) || instance.Status == "draining" {
				continue
			}
			if instance.ThreadID == "" || protocol.IsLobbyThreadID(instance.ThreadID) {
				continue
			}
			if _, threadExists := state.Threads[instance.ThreadID]; !threadExists {
				continue
			}
			if allowResidentWakes {
				notified = append(notified, NotifiedMailbox{
					Address:      mailbox.Address,
					DeliveryMode: deliveryModeForMailbox(mailbox, wakeEnabled),
				})
				if wakeEnabled && !slices.Contains(residentInstanceIDs, instance.ID) {
					residentInstanceIDs = append(residentInstanceIDs, instance.ID)
				}
			}
		}
	}

	slices.Sort(residentInstanceIDs)
	slices.SortFunc(sessions, func(left, right *orchestratorClientSession) int {
		return cmp.Compare(left.sessionID, right.sessionID)
	})
	slices.SortFunc(notified, func(left, right NotifiedMailbox) int {
		return cmp.Compare(left.Address, right.Address)
	})
	return residentInstanceIDs, sessions, notified
}

func (service *Service) pushLobbyDoorbells(
	threadTitle string,
	message protocol.RoomMessage,
	targetSessions []*orchestratorClientSession,
) {
	summary := fmt.Sprintf(
		"Lobby #%d (%s/%s) from %s: %s",
		message.Sequence,
		protocol.EffectiveRoomChannel(message.Channel),
		message.Kind,
		formatRoomAuthorLabel(message.Author),
		protocol.TruncateUTF8Head(message.Body, 160),
	)

	for _, session := range targetSessions {
		if !service.isCurrentOrchestratorSession(session) {
			continue
		}
		var streamHead int64
		authorized := false
		readErr := service.store.Read(func(state *store.State) error {
			if !sessionCanReadLobbyChannelInState(state, session, message.Channel, service.now()) {
				return nil
			}
			streamHead = state.EventStreams[protocol.LobbyThreadID].Head
			authorized = true
			return nil
		})
		if readErr != nil || !authorized || !service.isCurrentOrchestratorSession(session) {
			continue
		}
		occurredAt := service.nowUTC()
		notification := &protocol.DoorbellNotification{
			ThreadID:        protocol.LobbyThreadID,
			ThreadTitle:     threadTitle,
			ThroughSequence: streamHead,
			Summary:         summary,
			Urgent:          true,
			OccurredAt:      occurredAt,
		}
		_ = session.send(context.Background(), protocol.OrchestratorServerMessage{
			Type:     "doorbell",
			Doorbell: notification,
			At:       occurredAt,
		})
	}
}

func resolveMentionedOrchestratorSessionsInState(
	state *store.State,
	threadID string,
	caller CallerIdentity,
	parsedMentions protocol.ParsedRoomMentions,
) ([]string, bool) {
	attachment, hasAttachment := state.ActiveAttachmentForThread(threadID)
	callerSessionID := ""
	if caller.Kind == "orchestrator-client" {
		callerSessionID = caller.SessionID
	}

	var sessionIDs []string
	notifyAttached := false
	addSession := func(sessionID string) {
		if sessionID == "" || sessionID == callerSessionID {
			return
		}
		if !slices.Contains(sessionIDs, sessionID) {
			sessionIDs = append(sessionIDs, sessionID)
		}
	}

	mentionsCoordinatorRole := parsedMentions.All ||
		slices.Contains(parsedMentions.Handles, "coordinator") ||
		slices.Contains(parsedMentions.Handles, "orchestrator")

	if mentionsCoordinatorRole && hasAttachment && attachment.SessionID != "" && attachment.SessionID != callerSessionID {
		if caller.Kind != "orchestrator-client" || caller.SessionID != "" || caller.ClientID != attachment.ClientID {
			notifyAttached = true
			addSession(attachment.SessionID)
		}
	}

	if len(parsedMentions.Handles) > 0 {
		for _, mailbox := range state.Mailboxes {
			if mailbox.Kind != "mcp-session" || mailbox.Status != "online" || mailbox.SessionID == "" {
				continue
			}
			if mailbox.SessionID == callerSessionID {
				continue
			}
			matched := false
			for _, candidateHandle := range mailboxHandles(mailbox) {
				for _, mentionedHandle := range parsedMentions.Handles {
					if protocol.MatchesHandleMention(candidateHandle, mentionedHandle) {
						matched = true
						break
					}
				}
				if matched {
					break
				}
			}
			if !matched {
				continue
			}
			addSession(mailbox.SessionID)
			if hasAttachment && (mailbox.SessionID == attachment.SessionID || (attachment.ClientID != "" && mailbox.ClientID == attachment.ClientID)) {
				notifyAttached = true
			}
		}
	}

	slices.Sort(sessionIDs)
	return sessionIDs, notifyAttached
}

func (service *Service) pushRoomMentionDoorbells(
	threadID string,
	threadTitle string,
	message protocol.RoomMessage,
	targetSessionIDs []string,
	notifyAttached bool,
) {
	summary := fmt.Sprintf(
		"Room #%d (%s/%s) from %s: %s",
		message.Sequence,
		protocol.EffectiveRoomChannel(message.Channel),
		message.Kind,
		formatRoomAuthorLabel(message.Author),
		protocol.TruncateUTF8Head(message.Body, 160),
	)

	var streamHead int64
	var attachedSessionID string
	_ = service.store.Read(func(state *store.State) error {
		streamHead = state.EventStreams[threadID].Head
		if attachment, attached := state.ActiveAttachmentForThread(threadID); attached {
			attachedSessionID = attachment.SessionID
		}
		return nil
	})
	if notifyAttached {
		_ = service.emitDoorbellWithOverride(threadID, summary, true)
	}
	occurredAt := service.nowUTC()
	for _, sessionID := range targetSessionIDs {
		if sessionID == "" || (notifyAttached && sessionID == attachedSessionID) {
			continue
		}
		notification := &protocol.DoorbellNotification{
			ThreadID:        threadID,
			ThreadTitle:     threadTitle,
			ThroughSequence: streamHead,
			Summary:         summary,
			Urgent:          true,
			OccurredAt:      occurredAt,
		}
		service.sendToOrchestratorSession(sessionID, protocol.OrchestratorServerMessage{
			Type:     "doorbell",
			Doorbell: notification,
			At:       occurredAt,
		})
	}
}

func applyRoomNudgeInState(
	state *store.State,
	mutation *store.Mutation,
	threadID string,
	requiredSequence int64,
	allNonTerminal bool,
	explicitTaskIDs []string,
	excludeTaskID string,
	nowText string,
) []string {
	currentWakeSubmissionID := fmt.Sprintf("room-seq-%d", requiredSequence)
	var targetTaskIDs []string
	if allNonTerminal {
		for taskID, task := range state.Tasks {
			if taskID == excludeTaskID {
				continue
			}
			if task.Origin.Kind == "room-wake" &&
				task.AttemptCount == 0 &&
				roomWakeSourceThreadID(task) == threadID &&
				task.Origin.SubmissionID == currentWakeSubmissionID {
				continue
			}
			if task.ThreadID == threadID && !protocol.IsTerminalTaskStatus(task.Status) {
				targetTaskIDs = append(targetTaskIDs, taskID)
			}
		}
		slices.Sort(targetTaskIDs)
	} else {
		for _, taskID := range explicitTaskIDs {
			if taskID == excludeTaskID {
				continue
			}
			task, exists := state.Tasks[taskID]
			if exists && task.ThreadID == threadID && !protocol.IsTerminalTaskStatus(task.Status) {
				targetTaskIDs = append(targetTaskIDs, taskID)
			}
		}
		slices.Sort(targetTaskIDs)
	}

	nudged := make([]string, 0, len(targetTaskIDs))
	for _, taskID := range targetTaskIDs {
		task := state.Tasks[taskID]
		updated := false
		if requiredSequence > task.RequiredRoomSequence {
			task.RequiredRoomSequence = requiredSequence
			updated = true
		}
		if requiredSequence > 0 && !slices.Contains(task.NudgedRoomSequences, requiredSequence) {
			task.NudgedRoomSequences = appendUniqueSortedRoomSequence(task.NudgedRoomSequences, requiredSequence)
			updated = true
		}
		if updated {
			task.UpdatedAt = nowText
			state.Tasks[taskID] = task
		}
		nudged = append(nudged, taskID)
		mutation.EmitEvent(protocol.TaskEventEntry{
			ThreadID: threadID,
			Type:     "room.nudged",
			TaskID:   taskID,
			Summary:  fmt.Sprintf("room nudge through sequence %d", task.RequiredRoomSequence),
			Detail: map[string]any{
				"requiredRoomSequence": task.RequiredRoomSequence,
				"lastReadRoomSequence": task.LastReadRoomSequence,
			},
			OccurredAt: nowText,
		})
	}
	return nudged
}

func buildTaskRoomSummary(state *store.State, threadID string, task protocol.Task) protocol.TaskRoomSummary {
	headSequence := state.RoomHeads[threadID].HeadSequence
	return protocol.TaskRoomSummary{
		HeadSequence:     headSequence,
		LastReadSequence: task.LastReadRoomSequence,
		RequiredSequence: task.RequiredRoomSequence,
		UnreadNudge:      task.RequiredRoomSequence > task.LastReadRoomSequence,
	}
}
