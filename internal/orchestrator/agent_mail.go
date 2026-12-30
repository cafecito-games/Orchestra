package orchestrator

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

type GetMailIdentityInput struct{}

type SetMailIdentityInput struct {
	Address string `json:"address,omitempty"`
	Name    string `json:"name"`
}

type SetStatusInput struct {
	Summary    string    `json:"summary"`
	Channels   *[]string `json:"channels,omitempty"`
	Repository string    `json:"repository,omitempty"`
	Issue      *int      `json:"issue,omitempty"`
	Branch     string    `json:"branch,omitempty"`
}

type ListMailboxesInput struct {
	IncludeHidden   bool   `json:"includeHidden,omitempty"`
	Host            string `json:"host,omitempty"`
	OnlineOnly      bool   `json:"onlineOnly,omitempty"`
	IncludeReleased bool   `json:"includeReleased,omitempty"`
	Workspace       string `json:"workspace,omitempty"`
}

type ListMailboxesResult struct {
	Mailboxes []protocol.AgentMailbox `json:"mailboxes"`
}

type SendMailInput struct {
	ConversationID string                     `json:"conversationId,omitempty"`
	IdempotencyKey string                     `json:"idempotencyKey"`
	From           string                     `json:"from,omitempty"`
	To             string                     `json:"to,omitempty"`
	ReplyToID      string                     `json:"replyToId,omitempty"`
	Subject        string                     `json:"subject,omitempty"`
	Body           string                     `json:"body"`
	Blocks         []protocol.StructuredBlock `json:"blocks,omitempty"`
	ArtifactIDs    []string                   `json:"artifactIds,omitempty"`
	Wake           *bool                      `json:"wake,omitempty"`
}

type MailIdentityResult struct {
	Mailbox      protocol.AgentMailbox `json:"mailbox"`
	DeliveryMode protocol.DeliveryMode `json:"deliveryMode"`
	DeliveryHint string                `json:"deliveryHint,omitempty"`
}

func deliveryModeForMailbox(mailbox protocol.AgentMailbox, wakeRequested bool) protocol.DeliveryMode {
	if !wakeRequested {
		return protocol.DeliveryModeNotRequested
	}
	switch mailbox.Kind {
	case "instance":
		if isActiveMailboxStatus(mailbox.Status) {
			return protocol.DeliveryModeWakeTask
		}
		return protocol.DeliveryModeOffline
	case "mcp-session":
		if mailbox.Status != "online" {
			return protocol.DeliveryModeOffline
		}
		if mailbox.CheckpointHook {
			return protocol.DeliveryModeToolHook
		}
		if mailbox.PushCapable {
			return protocol.DeliveryModeChannel
		}
		return protocol.DeliveryModeOrchestraCall
	default:
		return protocol.DeliveryModeOffline
	}
}

func mailIdentityResultForMailbox(mailbox protocol.AgentMailbox) MailIdentityResult {
	mode := deliveryModeForMailbox(mailbox, true)
	result := MailIdentityResult{
		Mailbox:      mailbox,
		DeliveryMode: mode,
	}
	if mailbox.Kind == "mcp-session" && (mode == protocol.DeliveryModeOrchestraCall || mode == protocol.DeliveryModeChannel) {
		switch mailbox.Harness {
		case "codex":
			if mode == protocol.DeliveryModeChannel {
				result.DeliveryHint = "Channel delivery is unconfirmed; run `orchestra mcp install --harness codex --checkpoint-hook`, restart Codex, and approve the hook with `/hooks` so unread mail and lobby mentions surface during long turns."
			} else {
				result.DeliveryHint = "Run `orchestra mcp install --harness codex --checkpoint-hook`, restart Codex, and approve the hook with `/hooks` so unread mail and lobby mentions surface during long turns."
			}
		case "claude":
			if mode == protocol.DeliveryModeChannel {
				result.DeliveryHint = "Channel delivery is unconfirmed; run `orchestra mcp install --harness claude --checkpoint-hook` and restart Claude Code so unread mail and lobby mentions surface during long turns."
			} else {
				result.DeliveryHint = "Run `orchestra mcp install --harness claude --checkpoint-hook` and restart Claude Code so unread mail and lobby mentions surface during long turns."
			}
		case "antigravity":
			if mode == protocol.DeliveryModeChannel {
				result.DeliveryHint = "Channel delivery is unconfirmed; run `orchestra mcp install --harness antigravity --checkpoint-hook` and restart Antigravity so unread mail and lobby mentions surface during long turns."
			} else {
				result.DeliveryHint = "Run `orchestra mcp install --harness antigravity --checkpoint-hook` and restart Antigravity so unread mail and lobby mentions surface during long turns."
			}
		case "opencode":
			if mode == protocol.DeliveryModeChannel {
				result.DeliveryHint = "Channel delivery is unconfirmed; run `orchestra mcp install --harness opencode --checkpoint-hook` and restart OpenCode so unread mail and lobby mentions surface during long turns."
			} else {
				result.DeliveryHint = "Run `orchestra mcp install --harness opencode --checkpoint-hook` and restart OpenCode so unread mail and lobby mentions surface during long turns."
			}
		default:
			if mode == protocol.DeliveryModeChannel {
				result.DeliveryHint = "Channel delivery is unconfirmed."
			}
		}
	}
	return result
}

type SendMailResult struct {
	Message      protocol.MailMessage  `json:"message"`
	Recipient    protocol.AgentMailbox `json:"recipient"`
	DeliveryMode protocol.DeliveryMode `json:"deliveryMode,omitempty"`
	DeliveryHint string                `json:"deliveryHint,omitempty"`
	Replayed     bool                  `json:"replayed"`
}

type ReadMailInput struct {
	ConversationID string `json:"conversationId,omitempty"`
	Address        string `json:"address,omitempty"`
	// ExpectedMailboxID rejects the read, before anything is marked read, when
	// Address has come to resolve to a different mailbox.
	ExpectedMailboxID string `json:"expectedMailboxId,omitempty"`
	Box               string `json:"box,omitempty"`
	UnreadOnly        bool   `json:"unreadOnly,omitempty"`
	AfterSequence     int64  `json:"afterSequence,omitempty"`
	// AfterSentSequence is the sent folder's cursor. AfterSequence only applies
	// to the inbox.
	AfterSentSequence int64 `json:"afterSentSequence,omitempty"`
	Limit             int   `json:"limit,omitempty"`
	MarkRead          *bool `json:"markRead,omitempty"`
}

type ReadMailResult struct {
	Mailbox  protocol.AgentMailbox  `json:"mailbox"`
	Messages []protocol.MailMessage `json:"messages"`
	HasMore  bool                   `json:"hasMore"`
	// HeadSequence is the highest inbox sequence the mailbox has received,
	// whatever the filters returned. A follower resumes from it.
	HeadSequence int64 `json:"headSequence"`
}

type ListMailTrafficInput struct {
	Address string
	Limit   int
}

type ListMailTrafficResult struct {
	Messages []protocol.MailMessage `json:"messages"`
	HasMore  bool                   `json:"hasMore"`
}

type WaitForMailInput struct {
	TimeoutMilliseconds int   `json:"timeoutMilliseconds,omitempty"`
	WaitMilliseconds    int   `json:"waitMs,omitempty"`
	Limit               int   `json:"limit,omitempty"`
	AfterSequence       int64 `json:"afterSequence,omitempty"`
	MarkRead            *bool `json:"markRead,omitempty"`
}

type WaitForMailResult struct {
	Mailbox  protocol.AgentMailbox  `json:"mailbox"`
	Messages []protocol.MailMessage `json:"messages"`
	TimedOut bool                   `json:"timedOut"`
}

func (service *Service) subscribeMail() (<-chan protocol.MailMessage, func()) {
	subscriberID := service.mailSubscriberSequence.Add(1)
	channel := make(chan protocol.MailMessage, 64)
	service.mailSubscriberMutex.Lock()
	service.mailSubscribers[subscriberID] = channel
	service.mailSubscriberMutex.Unlock()

	unsubscribe := func() {
		service.mailSubscriberMutex.Lock()
		if existing, found := service.mailSubscribers[subscriberID]; found {
			delete(service.mailSubscribers, subscriberID)
			close(existing)
		}
		service.mailSubscriberMutex.Unlock()
	}
	return channel, unsubscribe
}

func (service *Service) broadcastMail(message protocol.MailMessage) {
	service.mailSubscriberMutex.Lock()
	defer service.mailSubscriberMutex.Unlock()
	for _, channel := range service.mailSubscribers {
		select {
		case channel <- message:
		default:
		}
	}
}

func (service *Service) closeMailSubscribers() {
	service.mailSubscriberMutex.Lock()
	defer service.mailSubscriberMutex.Unlock()
	for subscriberID, channel := range service.mailSubscribers {
		delete(service.mailSubscribers, subscriberID)
		close(channel)
	}
}

func (service *Service) defaultMasterHost() string {
	if hostname, err := os.Hostname(); err == nil && strings.TrimSpace(hostname) != "" {
		return protocol.NormalizeHostnameSlug(hostname)
	}
	return "local"
}

func (service *Service) RegisterClientMailbox(
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
) (protocol.AgentMailbox, error) {
	return service.registerClientMailboxWithOwner(clientID, sessionID, registration, mailboxOwner{})
}

func (service *Service) logMalformedRegistrationFieldOnce(clientID string, sessionID string, field string) {
	if service == nil || service.logger == nil {
		return
	}
	subject := strings.TrimSpace(clientID)
	if subject == "" {
		subject = strings.TrimSpace(sessionID)
	}
	if !service.isFirstRegistrationWarning(subject + "\x00" + field) {
		return
	}

	service.logger.Warn(
		"mail",
		"dropped malformed registration field",
		activitylog.String("client", clientID),
		activitylog.String("session", sessionID),
		activitylog.String("field", field),
	)
}

// logRefusedRegistrationOnce warns once per session and reason, because a
// refused bridge keeps retrying every few seconds.
func (service *Service) logRefusedRegistrationOnce(session *orchestratorClientSession, reason string) {
	if !service.isFirstRegistrationWarning("refused\x00" + session.sessionID + "\x00" + reason) {
		return
	}
	service.logger.Warn(
		"client",
		"registration refused",
		activitylog.String("client", session.currentClientID()),
		activitylog.String("session", session.sessionID),
		activitylog.String("principal", session.owner.principalID),
		activitylog.String("node", session.owner.verifiedNode),
		activitylog.String("reason", reason),
	)
}

func (service *Service) isFirstRegistrationWarning(key string) bool {
	service.registrationWarningMutex.Lock()
	defer service.registrationWarningMutex.Unlock()
	if _, seen := service.registrationWarningSeen[key]; seen {
		return false
	}
	if service.registrationWarningSeen == nil {
		service.registrationWarningSeen = map[string]struct{}{}
	}
	if len(service.registrationWarningSeen) >= 1024 {
		clear(service.registrationWarningSeen)
	}
	service.registrationWarningSeen[key] = struct{}{}
	return true
}

func (service *Service) DisconnectClientMailbox(sessionID string) {
	if sessionID == "" {
		return
	}
	_, _ = service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		for mailboxID, mailbox := range state.Mailboxes {
			if mailbox.Kind == "mcp-session" && mailbox.SessionID == sessionID && mailbox.Status == "online" {
				mailbox.Status = "offline"
				mailbox.PushCapable = false
				mailbox.CheckpointHook = false
				mailbox.LobbyOfflineAt = nowText
				mailbox.UpdatedAt = nowText
				mailbox.LastSeenAt = nowText
				state.Mailboxes[mailboxID] = mailbox
			}
		}
		return nil
	})
}

func (service *Service) GetMailIdentity(caller CallerIdentity) (protocol.AgentMailbox, error) {
	if caller.Observer {
		return protocol.AgentMailbox{}, observerForbiddenError("call get_mail_identity")
	}
	var mailbox protocol.AgentMailbox
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		effectiveCaller := caller
		if effectiveCaller.Kind == "run" && effectiveCaller.InstanceID == "" {
			effectiveCaller.InstanceID = resolveCallerInstanceID(state, effectiveCaller)
		}
		resolved, resolveErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", nowText)
		if resolveErr != nil {
			return resolveErr
		}
		mailbox = resolved
		mailbox.Aliases = slices.Clone(resolved.Aliases)
		mailbox.Channels = slices.Clone(resolved.Channels)
		mailbox.OwnerScope = cloneAccessGrantScope(resolved.OwnerScope)
		mailbox.LobbyUnreadCount = nil
		mailbox.LobbyUnreadMentionCount = nil
		if isLobbyMemberCallerInState(state, effectiveCaller, resolved) && protocol.ScopeAllowsThread(caller.Scope, protocol.LobbyThreadID) {
			unreadCount, unreadMentionCount := countLobbyUnreadForMailbox(state, resolved, caller.Scope)
			mailbox.LobbyUnreadCount = &unreadCount
			mailbox.LobbyUnreadMentionCount = &unreadMentionCount
		}
		return nil
	})
	return mailbox, err
}

func (service *Service) SetMailIdentity(
	caller CallerIdentity,
	input SetMailIdentityInput,
) (protocol.AgentMailbox, error) {
	if caller.Observer {
		return protocol.AgentMailbox{}, observerForbiddenError("call set_mail_identity")
	}
	rawName := strings.TrimSpace(input.Name)
	if rawName == "" {
		return protocol.AgentMailbox{}, invalidRequest("name is required")
	}

	var updated protocol.AgentMailbox
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()

		var target protocol.AgentMailbox
		if strings.TrimSpace(input.Address) != "" {
			if caller.Kind != "operator" && caller.Kind != "orchestrator-client" {
				return forbiddenError("worker run can only rename its own mailbox")
			}
			resolvedTarget, found := resolveMailboxInState(state, input.Address)
			if !found {
				return notFound(fmt.Sprintf("mailbox %q does not exist", input.Address))
			}
			target = resolvedTarget
		} else {
			resolvedCaller, resolveErr := service.ensureCallerMailboxInState(state, caller, "", nowText)
			if resolveErr != nil {
				return resolveErr
			}
			target = resolvedCaller
		}

		newHandle, newHost, newAddress, parseErr := protocol.NormalizeRenameTarget(rawName, target.Host)
		if parseErr != nil {
			return invalidRequest(parseErr.Error())
		}
		if newHost != target.Host && caller.Kind != "operator" {
			return invalidRequest(fmt.Sprintf("cannot change mailbox host from %q to %q; pass a handle name without '@'", target.Host, newHost))
		}

		if newAddress == target.Address {
			target.CustomHandle = true
			target.UpdatedAt = nowText
			target.LastSeenAt = nowText
			state.Mailboxes[target.ID] = target
			updated = target
			return nil
		}

		for otherID, other := range state.Mailboxes {
			if otherID == target.ID {
				continue
			}
			if other.Address == newAddress {
				if isActiveMailboxStatus(other.Status) {
					return conflictError("address_in_use", fmt.Sprintf("mail address %q is already in use by an active agent", newAddress))
				}
				return conflictError("address_in_use", fmt.Sprintf("mail address %q is already assigned to another mailbox", newAddress))
			}
		}

		// Remove newAddress from any stale alias list on other mailboxes so routing is unambiguous.
		for otherID, other := range state.Mailboxes {
			if otherID == target.ID || len(other.Aliases) == 0 {
				continue
			}
			filtered := other.Aliases[:0]
			changed := false
			for _, alias := range other.Aliases {
				if alias == newAddress {
					changed = true
					continue
				}
				filtered = append(filtered, alias)
			}
			if changed {
				other.Aliases = slices.Clone(filtered)
				state.Mailboxes[otherID] = other
			}
		}

		previousAddress := target.Address
		if previousAddress != "" && previousAddress != newAddress && !slices.Contains(target.Aliases, previousAddress) {
			target.Aliases = append(target.Aliases, previousAddress)
		}
		target.Aliases = slices.DeleteFunc(target.Aliases, func(alias string) bool {
			return alias == newAddress
		})
		target.Handle = newHandle
		target.Host = newHost
		target.Address = newAddress
		target.CustomHandle = true
		target.UpdatedAt = nowText
		target.LastSeenAt = nowText
		state.Mailboxes[target.ID] = target
		updated = target
		mutation.OnCommit(func() {
			service.logger.Info(
				"mail",
				"renamed",
				activitylog.String("from", previousAddress),
				activitylog.String("to", newAddress),
			)
		})
		return nil
	})
	return updated, err
}

func (service *Service) SetStatus(
	caller CallerIdentity,
	input SetStatusInput,
) (protocol.AgentMailbox, error) {
	result, err := service.SetStatusWithResult(caller, input)
	if err != nil {
		return protocol.AgentMailbox{}, err
	}
	return result.Mailbox, nil
}

func (service *Service) setStatusAndPrepareClaim(
	caller CallerIdentity,
	input SetStatusInput,
) (protocol.AgentMailbox, *resolvedIssueClaim, error) {
	if caller.Observer {
		return protocol.AgentMailbox{}, nil, observerForbiddenError("call set_status")
	}
	if err := requireScopeOperation(caller, protocol.AccessOpPost); err != nil {
		return protocol.AgentMailbox{}, nil, err
	}
	if caller.Kind != "orchestrator-client" && caller.Kind != "run" {
		return protocol.AgentMailbox{}, nil, forbiddenError("only orchestrator clients and resident instances can call set_status")
	}
	if caller.Kind == "run" {
		isResident, residentErr := service.isResidentInstanceCaller(caller)
		if residentErr != nil {
			return protocol.AgentMailbox{}, nil, residentErr
		}
		if !isResident {
			return protocol.AgentMailbox{}, nil, forbiddenError("plain task runs cannot call set_status; only orchestrator clients and resident instances have lobby mailboxes")
		}
	}

	summary := strings.TrimSpace(input.Summary)
	if summary == "" {
		return protocol.AgentMailbox{}, nil, invalidRequest("summary is required")
	}
	if strings.ContainsAny(summary, "\r\n") {
		return protocol.AgentMailbox{}, nil, invalidRequest("summary must be a single line")
	}
	if !protocol.IsBoundedString(summary, protocol.MailboxSummaryMaximumBytes) {
		return protocol.AgentMailbox{}, nil, invalidRequest(fmt.Sprintf("summary must be valid UTF-8 and at most %d bytes", protocol.MailboxSummaryMaximumBytes))
	}
	if protocol.LooksSecretLike(summary) {
		return protocol.AgentMailbox{}, nil, invalidRequest("summary must not contain secrets or credentials")
	}

	var requestedChannels []string
	replaceChannels := input.Channels != nil
	if replaceChannels {
		rawChannels := *input.Channels
		if len(rawChannels) > protocol.MaximumMailboxStatusChannels {
			return protocol.AgentMailbox{}, nil, invalidRequest(fmt.Sprintf("channels must contain at most %d entries", protocol.MaximumMailboxStatusChannels))
		}
		normalizedChannels, channelErr := protocol.NormalizeRoomChannels(rawChannels)
		if channelErr != nil {
			return protocol.AgentMailbox{}, nil, invalidRequest(channelErr.Error())
		}
		requestedChannels = normalizedChannels
	}

	if claimErr := service.validateIssueClaimInput(input); claimErr != nil {
		return protocol.AgentMailbox{}, nil, claimErr
	}

	redactedSummary := strings.TrimSpace(service.redactor.Redact(summary))
	redactedSummary = protocol.TruncateUTF8Head(redactedSummary, protocol.MailboxSummaryMaximumBytes)
	if redactedSummary == "" {
		return protocol.AgentMailbox{}, nil, invalidRequest("summary is required")
	}

	var updated protocol.AgentMailbox
	var preparedClaim *resolvedIssueClaim
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		effectiveCaller := caller
		if effectiveCaller.Kind == "run" {
			if !isResidentInstanceCallerInState(state, effectiveCaller) {
				return forbiddenError("plain task runs cannot call set_status; only orchestrator clients and resident instances have lobby mailboxes")
			}
			effectiveCaller.InstanceID = resolveCallerInstanceID(state, effectiveCaller)
		}

		nowText := service.nowUTC()
		target, resolveErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", nowText)
		if resolveErr != nil {
			return resolveErr
		}
		if !protocol.IsLobbyMemberMailbox(target) {
			return forbiddenError("only lobby member mailboxes can call set_status")
		}

		claim, claimErr := service.resolveIssueClaimInState(state, effectiveCaller, target, input)
		if claimErr != nil {
			return claimErr
		}

		var instanceRoomChannels []string
		if target.Kind == "instance" && target.InstanceID != "" {
			if instance, exists := state.Instances[target.InstanceID]; exists {
				instanceRoomChannels = instance.RoomChannels
			}
		}

		target.Summary = redactedSummary
		if replaceChannels {
			if len(requestedChannels) > 0 {
				state.MailboxAgentChannels[target.ID] = slices.Clone(requestedChannels)
			} else {
				delete(state.MailboxAgentChannels, target.ID)
			}
		}
		target.Channels = buildLobbyChannels(target.Repository, instanceRoomChannels, state.MailboxAgentChannels[target.ID])
		target.UpdatedAt = nowText
		target.LastSeenAt = nowText
		state.Mailboxes[target.ID] = target
		updated = target
		updated.Aliases = slices.Clone(target.Aliases)
		updated.Channels = slices.Clone(target.Channels)
		updated.OwnerScope = cloneAccessGrantScope(target.OwnerScope)
		preparedClaim = claim
		return nil
	})
	return updated, preparedClaim, err
}

func (service *Service) ListMailboxes(input ListMailboxesInput) (ListMailboxesResult, error) {
	return service.ListMailboxesForCaller(CallerIdentity{Kind: "operator"}, input)
}

func (service *Service) ListMailboxesForCaller(caller CallerIdentity, input ListMailboxesInput) (ListMailboxesResult, error) {
	hostFilter := strings.ToLower(strings.TrimSpace(input.Host))
	workspaceFilter := strings.TrimSpace(input.Workspace)

	allowLobbyCounts := protocol.ScopeAllowsThread(caller.Scope, protocol.LobbyThreadID)
	shouldResolveLobbyCaller := false
	if allowLobbyCounts && !caller.Observer {
		switch caller.Kind {
		case "orchestrator-client":
			shouldResolveLobbyCaller = caller.SessionID != "" || caller.ClientID != ""
		case "run":
			isResident, residentErr := service.isResidentInstanceCaller(caller)
			if residentErr != nil {
				return ListMailboxesResult{}, residentErr
			}
			shouldResolveLobbyCaller = isResident
		}
	}

	var mailboxes []protocol.AgentMailbox
	collectMailboxes := func(state *store.State, callerMailboxID string) {
		for _, mailbox := range state.Mailboxes {
			if mailbox.LobbyHidden && !input.IncludeHidden {
				continue
			}
			if !input.IncludeReleased && mailbox.Status == "released" {
				continue
			}
			if input.OnlineOnly && !isActiveMailboxStatus(mailbox.Status) {
				continue
			}
			if hostFilter != "" && mailbox.Host != hostFilter {
				continue
			}
			if workspaceFilter != "" && !strings.Contains(mailbox.Workspace, workspaceFilter) {
				continue
			}
			mailboxCopy := mailbox
			mailboxCopy.Aliases = slices.Clone(mailbox.Aliases)
			mailboxCopy.Channels = slices.Clone(mailbox.Channels)
			mailboxCopy.OwnerScope = cloneAccessGrantScope(mailbox.OwnerScope)
			mailboxCopy.UnreadCount = countUnreadMailForMailbox(state, mailbox.ID)
			mailboxCopy.LobbyUnreadCount = nil
			mailboxCopy.LobbyUnreadMentionCount = nil
			if allowLobbyCounts && callerMailboxID != "" && mailbox.ID == callerMailboxID && protocol.IsLobbyMemberMailbox(mailbox) {
				unreadCount, unreadMentionCount := countLobbyUnreadForMailbox(state, mailbox, caller.Scope)
				mailboxCopy.LobbyUnreadCount = &unreadCount
				mailboxCopy.LobbyUnreadMentionCount = &unreadMentionCount
			}
			mailboxes = append(mailboxes, mailboxCopy)
		}
	}

	var err error
	if shouldResolveLobbyCaller {
		_, err = service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
			effectiveCaller := caller
			callerMailboxID := ""
			if effectiveCaller.Kind == "run" {
				if isResidentInstanceCallerInState(state, effectiveCaller) {
					effectiveCaller.InstanceID = resolveCallerInstanceID(state, effectiveCaller)
					resolved, resolveErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", service.nowUTC())
					if resolveErr != nil {
						return resolveErr
					}
					if protocol.IsLobbyMemberMailbox(resolved) {
						callerMailboxID = resolved.ID
					}
				}
			} else {
				resolved, resolveErr := service.ensureCallerMailboxInState(state, effectiveCaller, "", service.nowUTC())
				if resolveErr != nil {
					return resolveErr
				}
				if protocol.IsLobbyMemberMailbox(resolved) {
					callerMailboxID = resolved.ID
				}
			}
			collectMailboxes(state, callerMailboxID)
			return nil
		})
	} else {
		err = service.store.Read(func(state *store.State) error {
			collectMailboxes(state, "")
			return nil
		})
	}
	if err != nil {
		return ListMailboxesResult{}, err
	}

	slices.SortFunc(mailboxes, func(left, right protocol.AgentMailbox) int {
		leftActive := isActiveMailboxStatus(left.Status)
		rightActive := isActiveMailboxStatus(right.Status)
		if leftActive != rightActive {
			if leftActive {
				return -1
			}
			return 1
		}
		if compared := cmp.Compare(left.Host, right.Host); compared != 0 {
			return compared
		}
		if compared := cmp.Compare(left.Handle, right.Handle); compared != 0 {
			return compared
		}
		return cmp.Compare(left.ID, right.ID)
	})
	if mailboxes == nil {
		mailboxes = []protocol.AgentMailbox{}
	}
	return ListMailboxesResult{Mailboxes: mailboxes}, nil
}

func (service *Service) SendMail(
	caller CallerIdentity,
	input SendMailInput,
) (SendMailResult, error) {
	if caller.Observer {
		return SendMailResult{}, observerForbiddenError("call send_mail")
	}
	if err := service.validateConversationID(input.ConversationID); err != nil {
		return SendMailResult{}, err
	}
	if strings.TrimSpace(input.ReplyToID) != "" {
		if err := requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return SendMailResult{}, err
		}
	}
	idempotencyKey := strings.TrimSpace(input.IdempotencyKey)
	if idempotencyKey == "" || !protocol.IsBoundedString(idempotencyKey, 128) {
		return SendMailResult{}, invalidRequest("idempotencyKey is required and must be at most 128 bytes")
	}
	body := strings.TrimSpace(input.Body)
	if body == "" || !protocol.IsBoundedString(body, protocol.TextMaximumBytes) {
		return SendMailResult{}, invalidRequest("body must be non-empty and within 64 KiB")
	}
	subject := strings.TrimSpace(input.Subject)
	if !protocol.IsBoundedString(subject, protocol.MailSubjectMaximumBytes) {
		return SendMailResult{}, invalidRequest(fmt.Sprintf("subject must be at most %d bytes", protocol.MailSubjectMaximumBytes))
	}

	wakeRequested := true
	if input.Wake != nil {
		wakeRequested = *input.Wake
	}

	sourceKey := caller.SourceKey()
	digest := canonicalDigest(input)

	var result SendMailResult
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		senderMailbox, senderErr := service.ensureCallerMailboxInState(state, caller, input.From, nowText)
		if senderErr != nil {
			return senderErr
		}

		// Concurrent sessions may share a client ID. A retry may return
		// private message data only to the original sending mailbox.
		receiptKey := sourceKey + "\x00mail\x00" + idempotencyKey
		if caller.Kind == "orchestrator-client" {
			legacy, exists := state.MailReceipts[receiptKey]
			if !exists || state.MailMessages[legacy.MessageID].FromMailboxID != senderMailbox.ID {
				receiptKey = sourceKey + "\x00mailbox:" + senderMailbox.ID + "\x00" + idempotencyKey
			}
		}
		if existingReceipt, found := state.MailReceipts[receiptKey]; found {
			if existingReceipt.Digest != digest {
				return conflictError("idempotency_conflict", "idempotencyKey was already used for a different send_mail request")
			}
			existingMessage := state.MailMessages[existingReceipt.MessageID]
			recipient := state.Mailboxes[existingMessage.ToMailboxID]
			recipient.UnreadCount = countUnreadMailForMailbox(state, recipient.ID)
			result = SendMailResult{
				Message:      existingMessage,
				Recipient:    recipient,
				DeliveryMode: existingMessage.DeliveryMode,
				DeliveryHint: protocol.SenderDeliveryHint(existingMessage.DeliveryMode),
				Replayed:     true,
			}
			return nil
		}

		targetQuery := strings.TrimSpace(input.To)
		var replyTarget *protocol.MailMessage
		if strings.TrimSpace(input.ReplyToID) != "" {
			original, exists := state.MailMessages[strings.TrimSpace(input.ReplyToID)]
			if !exists || (caller.Kind != "operator" && !mailParticipant(original, senderMailbox.ID)) {
				return notFound("replyToId does not exist")
			}
			replyTarget = &original
			if targetQuery == "" {
				// A previous address may have been reassigned after a rename.
				targetQuery = state.Mailboxes[original.FromMailboxID].Address
			}
			if subject == "" && original.Subject != "" {
				if strings.HasPrefix(strings.ToLower(original.Subject), "re:") {
					subject = original.Subject
				} else {
					subject = "Re: " + original.Subject
				}
			}
		}
		if targetQuery == "" {
			return invalidRequest("to is required (for example \"claude1234@fabrica\") unless replyToId is specified")
		}

		recipientMailbox, found := resolveMailboxInState(state, targetQuery)
		if !found {
			return notFound(fmt.Sprintf("recipient mailbox %q does not exist; call list_mailboxes to inspect registered agents", targetQuery))
		}

		for _, artifactID := range input.ArtifactIDs {
			if _, exists := state.Artifacts[artifactID]; !exists {
				return invalidRequest(fmt.Sprintf("artifact %q does not exist", artifactID))
			}
		}

		sequence := nextMailSequenceForMailbox(state, recipientMailbox.ID)
		redactedSubject := service.redactor.Redact(subject)
		redactedBody := service.redactor.Redact(body)
		normalizedBlocks, blockErr := protocol.NormalizeStructuredBlocks(input.Blocks, service.redactor)
		if blockErr != nil {
			return invalidBlockError(blockErr)
		}
		replyToID, parentConversation := "", ""
		if replyTarget != nil {
			if !mailParticipant(*replyTarget, recipientMailbox.ID) {
				return forbiddenError("a mail reply can only target a participant in the original exchange")
			}
			replyToID = replyTarget.ID
			parentConversation = replyTarget.ConversationID
		}
		conversationID, conversationErr := resolveConversationID(input.ConversationID, parentConversation)
		if conversationErr != nil {
			return conversationErr
		}

		deliveryMode := deliveryModeForMailbox(recipientMailbox, wakeRequested)
		message := protocol.MailMessage{
			ConversationID: conversationID,
			ID:             protocol.NewIdentifier("mail"),
			Sequence:       sequence,
			SentSequence:   nextSentSequenceForMailbox(state, senderMailbox.ID),
			SourceKey:      sourceKey,
			IdempotencyKey: idempotencyKey,
			Digest:         digest,
			FromMailboxID:  senderMailbox.ID,
			FromAddress:    senderMailbox.Address,
			PrincipalKind:  caller.PrincipalKind,
			PrincipalID:    caller.PrincipalID,
			VerifiedNode:   caller.VerifiedNode,
			ToMailboxID:    recipientMailbox.ID,
			ToAddress:      recipientMailbox.Address,
			ReplyToID:      replyToID,
			Subject:        redactedSubject,
			Body:           redactedBody,
			Blocks:         normalizedBlocks,
			ArtifactIDs:    slices.Clone(input.ArtifactIDs),
			WakeRequested:  wakeRequested,
			DeliveryMode:   deliveryMode,
			Read:           false,
			CreatedAt:      nowText,
		}

		var targetSession *orchestratorClientSession
		shouldTriggerSchedule := false

		if wakeRequested {
			switch recipientMailbox.Kind {
			case "mcp-session":
				targetSession = service.mailSessionInState(state, recipientMailbox)
				// Keep best-effort channel notifications for older clients, but
				// only report a push attempt for a declared channel capability.
				if targetSession != nil && recipientMailbox.PushCapable {
					message.PushAttemptedAt = nowText
				}
			case "instance":
				if recipientMailbox.InstanceID != "" {
					if instance, instanceExists := state.Instances[recipientMailbox.InstanceID]; instanceExists &&
						(instance.Status == "ready" || instance.Status == "idle") {
						wakeTaskID := service.createMailWakeTaskInState(state, instance, recipientMailbox, []protocol.MailMessage{message}, nowText)
						message.WakeDispatched = true
						message.WakeTaskID = wakeTaskID
						message.Read = true
						message.ReadAt = nowText
						shouldTriggerSchedule = true
					}
				}
			}
		}

		state.MailMessages[message.ID] = message
		state.MailReceipts[receiptKey] = protocol.MailReceipt{
			ID:             protocol.NewIdentifier("mrcpt"),
			SourceKey:      sourceKey,
			IdempotencyKey: idempotencyKey,
			Digest:         digest,
			MessageID:      message.ID,
			CreatedAt:      nowText,
		}

		recipientMailbox.UnreadCount = countUnreadMailForMailbox(state, recipientMailbox.ID)
		recipientMailbox.UpdatedAt = nowText
		state.Mailboxes[recipientMailbox.ID] = recipientMailbox

		result = SendMailResult{
			Message:      message,
			Recipient:    recipientMailbox,
			DeliveryMode: deliveryMode,
			DeliveryHint: protocol.SenderDeliveryHint(deliveryMode),
			Replayed:     false,
		}

		committedMessage := message
		recipientAddress := recipientMailbox.Address
		mutation.OnCommit(func() {
			service.broadcastMail(committedMessage)
			if service.isCurrentOrchestratorSession(targetSession) {
				_ = targetSession.send(context.Background(), protocol.OrchestratorServerMessage{
					Type: "mail.received",
					Mail: &protocol.MailNotification{
						MailboxAddress: recipientAddress,
						Message:        committedMessage,
						OccurredAt:     committedMessage.CreatedAt,
					},
					At: service.nowUTC(),
				})
			}
			if shouldTriggerSchedule {
				service.TriggerSchedule()
			}
			service.logger.Info(
				"mail",
				"sent",
				activitylog.String("id", committedMessage.ID),
				activitylog.String("from", committedMessage.FromAddress),
				activitylog.String("to", committedMessage.ToAddress),
				activitylog.String("deliveryMode", string(committedMessage.DeliveryMode)),
			)
		})
		return nil
	})
	return result, err
}

func (service *Service) ReadMail(
	caller CallerIdentity,
	input ReadMailInput,
) (ReadMailResult, error) {
	if caller.Observer {
		return ReadMailResult{}, observerForbiddenError("call read_mail")
	}
	if err := requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
		return ReadMailResult{}, err
	}
	if err := service.validateConversationID(input.ConversationID); err != nil {
		return ReadMailResult{}, err
	}
	box := strings.ToLower(strings.TrimSpace(input.Box))
	if box == "" {
		box = "inbox"
	}
	if box != "inbox" && box != "sent" {
		return ReadMailResult{}, invalidRequest("box must be inbox or sent")
	}
	if input.AfterSentSequence < 0 {
		return ReadMailResult{}, invalidRequest("afterSentSequence must be greater than or equal to 0")
	}
	if input.AfterSentSequence > 0 && box != "sent" {
		return ReadMailResult{}, invalidRequest("afterSentSequence requires box=sent; use afterSequence for the inbox")
	}

	limit := input.Limit
	if limit <= 0 {
		limit = protocol.DefaultMailReadLimit
	}
	if limit > protocol.MaximumMailReadLimit {
		limit = protocol.MaximumMailReadLimit
	}

	markRead := box == "inbox" && input.ConversationID == ""
	if input.MarkRead != nil {
		markRead = *input.MarkRead && box == "inbox"
	}

	var result ReadMailResult
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		var targetMailbox protocol.AgentMailbox
		if strings.TrimSpace(input.Address) != "" {
			resolved, found := resolveMailboxInState(state, input.Address)
			if !found {
				return notFound(fmt.Sprintf("mailbox %q does not exist", input.Address))
			}
			if caller.Kind != "operator" {
				callerMailbox, resolveErr := service.ensureCallerMailboxInState(state, caller, "", nowText)
				if resolveErr != nil {
					return resolveErr
				}
				if resolved.ID != callerMailbox.ID {
					return forbiddenError("agents can only read their own mailbox")
				}
			}
			targetMailbox = resolved
		} else {
			resolved, resolveErr := service.ensureCallerMailboxInState(state, caller, "", nowText)
			if resolveErr != nil {
				return resolveErr
			}
			targetMailbox = resolved
		}

		if expected := strings.TrimSpace(input.ExpectedMailboxID); expected != "" && expected != targetMailbox.ID {
			return conflictError("mailbox_changed", fmt.Sprintf("address now resolves to a different mailbox (%s)", targetMailbox.Address))
		}

		matched := collectMailMessages(state, targetMailbox.ID, box, input)
		hasMore := false
		if len(matched) > limit {
			hasMore = true
			matched = matched[:limit]
		}

		if markRead && len(matched) > 0 {
			for index := range matched {
				if !matched[index].Read {
					matched[index].Read = true
					matched[index].ReadAt = nowText
					state.MailMessages[matched[index].ID] = matched[index]
				}
			}
		}

		targetMailbox.UnreadCount = countUnreadMailForMailbox(state, targetMailbox.ID)
		targetMailbox.LastSeenAt = nowText
		state.Mailboxes[targetMailbox.ID] = targetMailbox

		result = ReadMailResult{
			Mailbox:      targetMailbox,
			Messages:     matched,
			HasMore:      hasMore,
			HeadSequence: nextMailSequenceForMailbox(state, targetMailbox.ID) - 1,
		}
		return nil
	})
	return result, err
}

func (service *Service) ListMailTraffic(input ListMailTrafficInput) (ListMailTrafficResult, error) {
	limit := input.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > protocol.MaximumMailReadLimit {
		limit = protocol.MaximumMailReadLimit
	}

	address := strings.TrimSpace(input.Address)
	var messages []protocol.MailMessage
	err := service.store.Read(func(state *store.State) error {
		if address != "" {
			resolved, found := resolveMailboxInState(state, address)
			if !found {
				return notFound(fmt.Sprintf("mailbox %q does not exist", address))
			}
			address = resolved.Address
		}
		for _, message := range state.MailMessages {
			if address != "" && message.FromAddress != address && message.ToAddress != address {
				continue
			}
			messages = append(messages, message)
		}
		return nil
	})
	if err != nil {
		return ListMailTrafficResult{}, err
	}
	slices.SortFunc(messages, func(left, right protocol.MailMessage) int {
		if left.CreatedAt != right.CreatedAt {
			return strings.Compare(right.CreatedAt, left.CreatedAt)
		}
		return strings.Compare(right.ID, left.ID)
	})
	hasMore := len(messages) > limit
	if hasMore {
		messages = messages[:limit]
	}
	if messages == nil {
		messages = []protocol.MailMessage{}
	}
	return ListMailTrafficResult{Messages: messages, HasMore: hasMore}, nil
}

func (service *Service) WaitForMail(
	operationContext context.Context,
	caller CallerIdentity,
	input WaitForMailInput,
) (WaitForMailResult, error) {
	if caller.Observer {
		return WaitForMailResult{}, observerForbiddenError("call wait_for_mail")
	}
	waitMilliseconds := input.TimeoutMilliseconds
	if waitMilliseconds == 0 && input.WaitMilliseconds > 0 {
		waitMilliseconds = input.WaitMilliseconds
	}
	if waitMilliseconds < 0 {
		waitMilliseconds = 0
	}
	if waitMilliseconds > protocol.MaximumWaitMilliseconds {
		waitMilliseconds = protocol.MaximumWaitMilliseconds
	}

	limit := input.Limit
	if limit <= 0 {
		limit = protocol.DefaultMailReadLimit
	}
	if limit > protocol.MaximumMailReadLimit {
		limit = protocol.MaximumMailReadLimit
	}

	markRead := true
	if input.MarkRead != nil {
		markRead = *input.MarkRead
	}

	readResult, err := service.ReadMailWaiting(operationContext, caller, ReadMailInput{
		Box:           "inbox",
		UnreadOnly:    input.AfterSequence == 0,
		AfterSequence: input.AfterSequence,
		Limit:         limit,
		MarkRead:      &markRead,
	}, waitMilliseconds)
	if err != nil {
		return WaitForMailResult{}, err
	}
	return WaitForMailResult{
		Mailbox:  readResult.Mailbox,
		Messages: readResult.Messages,
		TimedOut: len(readResult.Messages) == 0,
	}, nil
}

// ReadMailWaiting behaves like ReadMail, but when no inbox message matches it
// blocks up to waitMilliseconds for mail to arrive in the target mailbox.
func (service *Service) ReadMailWaiting(
	operationContext context.Context,
	caller CallerIdentity,
	input ReadMailInput,
	waitMilliseconds int,
) (ReadMailResult, error) {
	waitMilliseconds = min(max(waitMilliseconds, 0), protocol.MaximumWaitMilliseconds)

	// Subscribe before the first read so mail committed between that read and
	// the wait loop still wakes it.
	mailChannel, unsubscribe := service.subscribeMail()
	defer unsubscribe()

	result, err := service.ReadMail(caller, input)
	if err != nil || len(result.Messages) > 0 || waitMilliseconds == 0 ||
		strings.EqualFold(strings.TrimSpace(input.Box), "sent") {
		return result, err
	}
	targetMailboxID := result.Mailbox.ID

	waitTimer := time.NewTimer(time.Duration(waitMilliseconds) * time.Millisecond)
	defer waitTimer.Stop()

	for {
		select {
		case <-operationContext.Done():
			return result, nil
		case <-waitTimer.C:
			if operationContext.Err() != nil {
				return result, nil
			}
			return service.ReadMail(caller, input)
		case incoming, open := <-mailChannel:
			if operationContext.Err() != nil {
				return result, nil
			}
			if !open {
				return service.ReadMail(caller, input)
			}
			if incoming.ToMailboxID != targetMailboxID {
				continue
			}
			result, err = service.ReadMail(caller, input)
			if err != nil || len(result.Messages) > 0 {
				return result, err
			}
		}
	}
}

func (service *Service) mailSessionInState(state *store.State, mailbox protocol.AgentMailbox) *orchestratorClientSession {
	if mailbox.Status != "online" || mailbox.SessionID == "" {
		return nil
	}
	service.clientsMutex.RLock()
	session := service.clients[mailbox.SessionID]
	service.clientsMutex.RUnlock()
	if session == nil || session.currentClientID() != mailbox.ClientID || !sessionCanReadInState(state, session, service.now()) {
		return nil
	}
	return session
}

func (service *Service) upsertClientMailboxWithOwnerInState(
	state *store.State,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
	owner mailboxOwner,
	nowText string,
) protocol.AgentMailbox {
	mailbox, _, _ := service.upsertClientMailboxWithWarningsAndOwnerInState(state, nil, clientID, sessionID, registration, owner, false, nowText)
	return mailbox
}

func (service *Service) upsertClientMailboxWithWarningsAndOwnerInState(
	state *store.State,
	mutation *store.Mutation,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
	owner mailboxOwner,
	isRegistration bool,
	nowText string,
) (protocol.AgentMailbox, []string, string) {
	host := service.defaultMasterHost()
	harnessSlug := ""
	requestedName := ""
	workspace := ""
	repository := ""
	branch := ""
	pushCapable := false
	checkpointHook := false
	processID := 0
	var droppedFields []string

	explicitHarnessSlug := ""
	if registration != nil {
		if strings.TrimSpace(registration.Host) != "" {
			host = protocol.NormalizeHostnameSlug(registration.Host)
		}
		if strings.TrimSpace(registration.Harness) != "" {
			explicitHarnessSlug = protocol.NormalizeHarnessMailSlug(registration.Harness)
			harnessSlug = explicitHarnessSlug
		}
		requestedName = strings.TrimSpace(registration.RequestedName)
		workspace = strings.TrimSpace(registration.Workspace)
		if sanitizedRepository, ok := sanitizeRegistrationField(registration.Repository, service.redactor); ok {
			repository = sanitizedRepository
		} else {
			droppedFields = append(droppedFields, "repository")
		}
		if sanitizedBranch, ok := sanitizeRegistrationField(registration.Branch, service.redactor); ok {
			branch = sanitizedBranch
		} else {
			droppedFields = append(droppedFields, "branch")
		}
		pushCapable = registration.PushCapable
		checkpointHook = registration.CheckpointHook
		processID = registration.ProcessID
	}
	if harnessSlug == "" && clientID != "" {
		candidateSlug := protocol.NormalizeHarnessMailSlug(clientID)
		if candidateSlug != "agent" {
			harnessSlug = candidateSlug
		}
	}
	if harnessSlug == "" {
		harnessSlug = "agent"
	}

	var existingID string
	for mailboxID, candidate := range state.Mailboxes {
		if canMatchMailboxBySessionID(candidate, sessionID, clientID, owner, isRegistration) {
			existingID = mailboxID
			break
		}
	}
	if existingID == "" {
		if matchedID, found := selectReclaimableClientMailboxByIdentityInState(state, clientID, sessionID, requestedName, host, owner, "", isRegistration); found {
			existingID = matchedID
		}
	}

	if existingID != "" {
		mailbox := state.Mailboxes[existingID]
		supersededSessionID := ""
		if isRegistration && sessionID != "" && mailbox.SessionID != "" && mailbox.SessionID != sessionID && isActiveMailboxStatus(mailbox.Status) {
			supersededSessionID = mailbox.SessionID
		}
		if now, ok := protocol.ParseTimestamp(nowText); ok && isMailboxPastLobbyGracePeriod(mailbox, now, service.lobbyPresenceGracePeriod) {
			service.postLobbyLeaveInState(state, mutation, &mailbox, nowText)
		}
		stampMailboxOwner(&mailbox, owner)
		mailbox.Status = "online"
		mailbox.LobbyHidden = false
		mailbox.LobbyOfflineAt = ""
		downgradesHarnessClientID := mailbox.SessionID == sessionID &&
			protocol.IsHarnessSessionClientID(mailbox.ClientID) &&
			!protocol.IsHarnessSessionClientID(clientID)
		if mailbox.ClientID == "" || (isRegistration && !downgradesHarnessClientID) {
			mailbox.ClientID = clientID
		}
		mailbox.SessionID = sessionID
		if registration != nil && strings.TrimSpace(registration.Host) != "" && !mailbox.CustomHandle {
			if host != mailbox.Host {
				newHandle := allocateUniqueHandle(state, mailbox.Handle, host, mailbox.ID)
				if mailbox.Address != "" && !slices.Contains(mailbox.Aliases, mailbox.Address) {
					mailbox.Aliases = append(mailbox.Aliases, mailbox.Address)
				}
				mailbox.Handle = newHandle
				mailbox.Host = host
				mailbox.Address = newHandle + "@" + host
			}
		}
		previousHarness := mailbox.Harness
		if explicitHarnessSlug != "" && explicitHarnessSlug != "agent" {
			mailbox.Harness = explicitHarnessSlug
		} else if harnessSlug != "" && (mailbox.Harness == "" || mailbox.Harness == "agent") {
			mailbox.Harness = harnessSlug
		}
		if workspace != "" {
			mailbox.Workspace = workspace
		}
		if registration != nil {
			mailbox.Repository = repository
			mailbox.Branch = branch
			if protocol.IsLobbyMemberMailbox(mailbox) {
				mailbox.Channels = buildLobbyChannels(repository, state.MailboxAgentChannels[mailbox.ID])
			}
		} else if protocol.IsLobbyMemberMailbox(mailbox) {
			mailbox.Channels = buildLobbyChannels(mailbox.Repository, state.MailboxAgentChannels[mailbox.ID])
		}
		// A registration replaces the previous capability. Ordinary mailbox
		// lookups pass no registration and must preserve it.
		if registration != nil || mutation != nil {
			mailbox.PushCapable = pushCapable
			mailbox.CheckpointHook = checkpointHook
		}
		if requestedName != "" && !mailbox.CustomHandle {
			if targetHandle, targetHost, _, err := protocol.NormalizeRenameTarget(requestedName, mailbox.Host); err == nil {
				uniqueHandle := allocateUniqueHandle(state, targetHandle, targetHost, mailbox.ID)
				newAddress := uniqueHandle + "@" + targetHost
				if mailbox.Address != "" && mailbox.Address != newAddress && !slices.Contains(mailbox.Aliases, mailbox.Address) {
					mailbox.Aliases = append(mailbox.Aliases, mailbox.Address)
				}
				mailbox.Handle = uniqueHandle
				mailbox.Host = targetHost
				mailbox.Address = newAddress
				mailbox.CustomHandle = true
			}
		} else if !mailbox.CustomHandle && harnessSlug != "agent" && !protocol.IsAgentPoolName(mailbox.Handle) &&
			(strings.HasPrefix(mailbox.Handle, "agent") || (explicitHarnessSlug != "" && explicitHarnessSlug != "agent" && previousHarness != explicitHarnessSlug)) {
			numericSuffix := shortNumericSeed(sessionID+":"+clientID, processID)
			if strings.HasPrefix(mailbox.Handle, "agent") && processID <= 0 {
				if trimmedSuffix := strings.TrimPrefix(mailbox.Handle, "agent"); trimmedSuffix != "" {
					upgradedBase := harnessSlug + trimmedSuffix
					uniqueHandle := allocateUniqueHandle(state, upgradedBase, mailbox.Host, mailbox.ID)
					newAddress := uniqueHandle + "@" + mailbox.Host
					if mailbox.Address != "" && mailbox.Address != newAddress && !slices.Contains(mailbox.Aliases, mailbox.Address) {
						mailbox.Aliases = append(mailbox.Aliases, mailbox.Address)
					}
					mailbox.Handle = uniqueHandle
					mailbox.Address = newAddress
					numericSuffix = -1
				}
			}
			if numericSuffix > 0 {
				upgradedBase := fmt.Sprintf("%s%d", harnessSlug, numericSuffix)
				uniqueHandle := allocateUniqueHandle(state, upgradedBase, mailbox.Host, mailbox.ID)
				newAddress := uniqueHandle + "@" + mailbox.Host
				if mailbox.Address != "" && mailbox.Address != newAddress && !slices.Contains(mailbox.Aliases, mailbox.Address) {
					mailbox.Aliases = append(mailbox.Aliases, mailbox.Address)
				}
				mailbox.Handle = uniqueHandle
				mailbox.Address = newAddress
			}
		}
		mailbox.UnreadCount = countUnreadMailForMailbox(state, mailbox.ID)
		mailbox.UpdatedAt = nowText
		mailbox.LastSeenAt = nowText
		state.Mailboxes[mailbox.ID] = mailbox
		return mailbox, droppedFields, supersededSessionID
	}

	mailboxID := protocol.NewIdentifier("mbox")
	customHandle := false
	var chosenHandle string
	chosenHost := host

	if requestedName != "" {
		if targetHandle, targetHost, _, err := protocol.NormalizeRenameTarget(requestedName, host); err == nil {
			chosenHost = targetHost
			chosenHandle = allocateUniqueHandle(state, targetHandle, chosenHost, mailboxID)
			customHandle = true
		}
	}
	if chosenHandle == "" {
		chosenHandle = allocateFriendlyHandle(state, sessionID+":"+clientID, mailboxID)
	}
	if chosenHandle == "" {
		numericSuffix := shortNumericSeed(sessionID+":"+clientID, processID)
		baseHandle := fmt.Sprintf("%s%d", harnessSlug, numericSuffix)
		chosenHandle = allocateUniqueHandle(state, baseHandle, chosenHost, mailboxID)
	}

	mailbox := protocol.AgentMailbox{
		ID:             mailboxID,
		Address:        chosenHandle + "@" + chosenHost,
		Handle:         chosenHandle,
		Host:           chosenHost,
		CustomHandle:   customHandle,
		Kind:           "mcp-session",
		Status:         "online",
		Harness:        harnessSlug,
		Workspace:      workspace,
		Repository:     repository,
		Branch:         branch,
		PushCapable:    pushCapable,
		CheckpointHook: checkpointHook,
		ClientID:       clientID,
		SessionID:      sessionID,
		UnreadCount:    0,
		CreatedAt:      nowText,
		UpdatedAt:      nowText,
		LastSeenAt:     nowText,
	}
	stampMailboxOwner(&mailbox, owner)
	if protocol.IsLobbyMemberMailbox(mailbox) {
		mailbox.Channels = buildLobbyChannels(repository)
	}
	state.Mailboxes[mailbox.ID] = mailbox
	return mailbox, droppedFields, ""
}

func (service *Service) ensureInstanceMailboxInState(
	state *store.State,
	instance protocol.AgentInstance,
	allocation protocol.InstanceAllocation,
	nowText string,
) protocol.AgentMailbox {
	return service.ensureInstanceMailboxWithMutationInState(state, nil, instance, allocation, nowText)
}

func (service *Service) ensureInstanceMailboxWithMutationInState(
	state *store.State,
	mutation *store.Mutation,
	instance protocol.AgentInstance,
	allocation protocol.InstanceAllocation,
	nowText string,
) protocol.AgentMailbox {
	leaseRepository := ""
	leaseBranch := ""
	if lease, hasLease := latestWorkspaceLeaseForInstanceMailboxInState(state, instance, allocation); hasLease {
		if sanitizedRepository, ok := sanitizeRegistrationField(repositoryNameFromWorkspaceLease(lease), service.redactor); ok {
			leaseRepository = sanitizedRepository
		}
		if sanitizedBranch, ok := sanitizeRegistrationField(lease.Branch, service.redactor); ok {
			leaseBranch = sanitizedBranch
		}
	}

	for mailboxID, existing := range state.Mailboxes {
		if existing.Kind == "instance" && existing.InstanceID == instance.ID {
			existing.Status = mailboxStatusForInstance(instance.Status)
			if allocation.NodeID != "" {
				existing.NodeID = allocation.NodeID
			}
			if allocation.Workspace != "" {
				existing.Workspace = allocation.Workspace
			}
			if allocation.HarnessID != "" {
				existing.Harness = protocol.NormalizeHarnessMailSlug(allocation.HarnessID)
			}
			existing.Repository = leaseRepository
			existing.Branch = leaseBranch
			if protocol.IsLobbyMemberMailbox(existing) {
				existing.Channels = buildLobbyChannels(leaseRepository, instance.RoomChannels, state.MailboxAgentChannels[existing.ID])
			}
			existing.PushCapable = true
			existing.UnreadCount = countUnreadMailForMailbox(state, existing.ID)
			existing.UpdatedAt = nowText
			existing.LastSeenAt = nowText
			state.Mailboxes[mailboxID] = existing
			if existing.Status == "released" && existing.LobbyJoinedAt != "" {
				service.postLobbyLeaveInState(state, mutation, &existing, nowText)
			}
			return existing
		}
	}

	host := service.defaultMasterHost()
	if node, exists := state.Nodes[allocation.NodeID]; exists {
		if strings.TrimSpace(node.Name) != "" {
			host = protocol.NormalizeHostnameSlug(node.Name)
		} else if strings.TrimSpace(node.ID) != "" {
			host = protocol.NormalizeHostnameSlug(node.ID)
		}
	} else if strings.TrimSpace(allocation.NodeID) != "" {
		host = protocol.NormalizeHostnameSlug(allocation.NodeID)
	}

	harnessSlug := protocol.NormalizeHarnessMailSlug(allocation.HarnessID)
	mailboxID := protocol.NewIdentifier("mbox")
	customHandle := false
	var chosenHandle string

	if instance.Purpose != nil && instance.Purpose.Name != nil && strings.TrimSpace(*instance.Purpose.Name) != "" {
		if sanitized, ok := protocol.SanitizeMailHandle(*instance.Purpose.Name); ok {
			chosenHandle = allocateUniqueHandle(state, sanitized, host, mailboxID)
			customHandle = true
		}
	}
	if chosenHandle == "" {
		chosenHandle = allocateFriendlyHandle(state, instance.ID, mailboxID)
	}
	if chosenHandle == "" {
		numericSuffix := shortNumericSeed(instance.ID, 0)
		chosenHandle = allocateUniqueHandle(state, fmt.Sprintf("%s%d", harnessSlug, numericSuffix), host, mailboxID)
	}

	mailbox := protocol.AgentMailbox{
		ID:           mailboxID,
		Address:      chosenHandle + "@" + host,
		Handle:       chosenHandle,
		Host:         host,
		CustomHandle: customHandle,
		Kind:         "instance",
		Status:       mailboxStatusForInstance(instance.Status),
		Harness:      harnessSlug,
		Workspace:    allocation.Workspace,
		Repository:   leaseRepository,
		Branch:       leaseBranch,
		PushCapable:  true,
		InstanceID:   instance.ID,
		NodeID:       allocation.NodeID,
		ThreadID:     instance.ThreadID,
		UnreadCount:  0,
		CreatedAt:    nowText,
		UpdatedAt:    nowText,
		LastSeenAt:   nowText,
	}
	if protocol.IsLobbyMemberMailbox(mailbox) {
		mailbox.Channels = buildLobbyChannels(leaseRepository, instance.RoomChannels)
	}
	state.Mailboxes[mailbox.ID] = mailbox
	return mailbox
}

func sanitizeRegistrationField(raw string, redactor *protocol.Redactor) (string, bool) {
	if raw == "" {
		return "", true
	}
	if !utf8.ValidString(raw) || len(raw) > protocol.IdentifierMaximumBytes || strings.ContainsAny(raw, "\x00\r\n") {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", true
	}
	if redactor.ContainsSecret(trimmed) {
		return "", false
	}
	return trimmed, true
}

func repositoryChannel(repository string) (string, bool) {
	trimmed := strings.TrimSpace(repository)
	if trimmed == "" {
		return "", false
	}
	normalized, err := protocol.NormalizeRoomChannel(trimmed)
	if err != nil {
		return "", false
	}
	return normalized, true
}

func buildLobbyChannels(repository string, extraSets ...[]string) []string {
	var extras []string
	addChannel := func(raw string) {
		normalized, err := protocol.NormalizeRoomChannel(raw)
		if err != nil || normalized == protocol.DefaultRoomChannel {
			return
		}
		if !slices.Contains(extras, normalized) {
			extras = append(extras, normalized)
		}
	}
	if repoChannel, ok := repositoryChannel(repository); ok && repoChannel != protocol.DefaultRoomChannel {
		addChannel(repoChannel)
	}
	for _, set := range extraSets {
		for _, raw := range set {
			addChannel(raw)
		}
	}
	slices.Sort(extras)
	channels := make([]string, 0, 1+len(extras))
	channels = append(channels, protocol.DefaultRoomChannel)
	channels = append(channels, extras...)
	return channels
}

func latestWorkspaceLeaseForInstanceMailboxInState(
	state *store.State,
	instance protocol.AgentInstance,
	allocation protocol.InstanceAllocation,
) (protocol.WorkspaceLease, bool) {
	if instance.ID == "" {
		return protocol.WorkspaceLease{}, false
	}
	var best protocol.WorkspaceLease
	found := false
	for _, lease := range state.WorkspaceLeases {
		if protocol.IsTerminalWorkspaceLeaseStatus(lease.Status) {
			continue
		}
		if instance.ThreadID != "" && lease.ThreadID != "" && lease.ThreadID != instance.ThreadID {
			continue
		}
		if allocation.NodeID != "" && lease.NodeID != "" && lease.NodeID != allocation.NodeID {
			continue
		}
		if !workspaceLeaseBelongsToInstanceInState(state, lease, instance.ID) {
			continue
		}
		updatedComparison := compareTimestamps(lease.UpdatedAt, best.UpdatedAt)
		createdComparison := compareTimestamps(lease.CreatedAt, best.CreatedAt)
		if !found ||
			updatedComparison > 0 ||
			(updatedComparison == 0 && createdComparison > 0) ||
			(updatedComparison == 0 && createdComparison == 0 && lease.ID > best.ID) {
			best = lease
			found = true
		}
	}
	return best, found
}

func repositoryNameFromWorkspaceLease(lease protocol.WorkspaceLease) string {
	if candidate := repositoryBaseName(lease.Repository); candidate != "" {
		return candidate
	}
	if candidate := repositoryBaseName(lease.SourcePath); candidate != "" {
		return candidate
	}
	return ""
}

func repositoryBaseName(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	normalized := strings.ReplaceAll(trimmed, "\\", "/")
	normalized = strings.TrimRight(normalized, "/")
	if normalized == "" {
		return ""
	}
	base := normalized
	if lastSeparator := strings.LastIndexAny(normalized, "/:"); lastSeparator >= 0 {
		base = normalized[lastSeparator+1:]
	}
	base = strings.TrimSuffix(base, ".git")
	base = strings.TrimSpace(base)
	if base == "" || base == "." || base == ".." {
		return ""
	}
	return base
}

func (service *Service) syncInstanceMailboxInState(
	state *store.State,
	instanceID string,
	nowText string,
) {
	service.syncInstanceMailboxWithMutationInState(state, nil, instanceID, nowText)
}

func (service *Service) syncInstanceMailboxWithMutationInState(
	state *store.State,
	mutation *store.Mutation,
	instanceID string,
	nowText string,
) {
	instance, exists := state.Instances[instanceID]
	if !exists {
		return
	}
	allocation, _ := state.LatestAllocationForInstance(instanceID)
	service.ensureInstanceMailboxWithMutationInState(state, mutation, instance, allocation, nowText)
}

func (service *Service) enqueuePendingInstanceMailWakeInState(
	state *store.State,
	instanceID string,
	nowText string,
) bool {
	instance, exists := state.Instances[instanceID]
	if !exists || (instance.Status != "ready" && instance.Status != "idle") {
		return false
	}

	var targetMailbox protocol.AgentMailbox
	foundMailbox := false
	for _, mailbox := range state.Mailboxes {
		if mailbox.Kind == "instance" && mailbox.InstanceID == instanceID {
			targetMailbox = mailbox
			foundMailbox = true
			break
		}
	}
	if !foundMailbox {
		return false
	}

	var pendingMessages []protocol.MailMessage
	for _, message := range state.MailMessages {
		if message.ToMailboxID == targetMailbox.ID && !message.Read && message.WakeRequested && !message.WakeDispatched {
			pendingMessages = append(pendingMessages, message)
		}
	}
	if len(pendingMessages) == 0 {
		return false
	}

	slices.SortFunc(pendingMessages, func(left, right protocol.MailMessage) int {
		if compared := cmp.Compare(left.Sequence, right.Sequence); compared != 0 {
			return compared
		}
		return cmp.Compare(left.ID, right.ID)
	})

	wakeTaskID := service.createMailWakeTaskInState(state, instance, targetMailbox, pendingMessages, nowText)
	for _, pending := range pendingMessages {
		pending.WakeDispatched = true
		pending.WakeTaskID = wakeTaskID
		pending.Read = true
		pending.ReadAt = nowText
		state.MailMessages[pending.ID] = pending
	}
	targetMailbox.UnreadCount = countUnreadMailForMailbox(state, targetMailbox.ID)
	targetMailbox.UpdatedAt = nowText
	state.Mailboxes[targetMailbox.ID] = targetMailbox
	return true
}

func (service *Service) createMailWakeTaskInState(
	state *store.State,
	instance protocol.AgentInstance,
	recipientMailbox protocol.AgentMailbox,
	messages []protocol.MailMessage,
	nowText string,
) string {
	threadID := instance.ThreadID
	if threadID == "" {
		threadID = protocol.NewIdentifier("thread")
		instance.ThreadID = threadID
		state.Instances[instance.ID] = instance
	}
	if _, exists := state.Threads[threadID]; !exists {
		state.Threads[threadID] = protocol.Thread{
			ID:        threadID,
			Title:     fmt.Sprintf("Agent Mail (%s)", recipientMailbox.Address),
			Status:    "open",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
	}

	requirements := instanceRequirementsToExecutionRequirements(instance.Requirements)
	if allocation, hasAllocation := state.ActiveAllocationForInstance(instance.ID); hasAllocation && allocation.Workspace != "" {
		if requirements.Workspace == nil {
			requirements.Workspace = &protocol.WorkspaceRequirements{Path: allocation.Workspace}
		} else if requirements.Workspace.Path == "" {
			workspaceCopy := *requirements.Workspace
			workspaceCopy.Path = allocation.Workspace
			requirements.Workspace = &workspaceCopy
		}
	}
	// Preserve session binding continuity across wake turns by avoiding fresh worktree isolation on wake tasks.
	if requirements.Workspace != nil && requirements.Workspace.Isolation != "" {
		workspaceCopy := *requirements.Workspace
		workspaceCopy.Isolation = ""
		requirements.Workspace = &workspaceCopy
	}

	first := messages[0]
	title := "Mail from " + first.FromAddress
	if len(messages) > 1 {
		title = fmt.Sprintf("Mail (%d messages, latest from %s)", len(messages), messages[len(messages)-1].FromAddress)
	} else if first.Subject != "" {
		title = fmt.Sprintf("Mail from %s: %s", first.FromAddress, protocol.TruncateUTF8Head(first.Subject, 120))
	}

	var promptBuilder strings.Builder
	fmt.Fprintf(&promptBuilder, "You received Orchestra mail addressed to %s.\n", recipientMailbox.Address)
	for _, message := range messages {
		fmt.Fprintf(&promptBuilder, "\n--- Mail Message %s ---\n", message.ID)
		fmt.Fprintf(&promptBuilder, "From: %s\n", message.FromAddress)
		fmt.Fprintf(&promptBuilder, "To: %s\n", message.ToAddress)
		if message.Subject != "" {
			fmt.Fprintf(&promptBuilder, "Subject: %s\n", message.Subject)
		}
		if message.ReplyToID != "" {
			fmt.Fprintf(&promptBuilder, "In-Reply-To: %s\n", message.ReplyToID)
		}
		if len(message.ArtifactIDs) > 0 {
			fmt.Fprintf(&promptBuilder, "Attached Artifacts: %s\n", strings.Join(message.ArtifactIDs, ", "))
		}
		promptBuilder.WriteString("\n")
		promptBuilder.WriteString(message.Body)
		if !strings.HasSuffix(message.Body, "\n") {
			promptBuilder.WriteByte('\n')
		}
	}
	fmt.Fprintf(
		&promptBuilder,
		"\nHandle the request above. If the sender expects a response or follow-up, reply using `send_mail` (`to: %q`, `replyToId: %q`), then finalize this turn with `update_task`.\n",
		messages[len(messages)-1].FromAddress,
		messages[len(messages)-1].ID,
	)

	taskID := protocol.NewIdentifier("task")
	task := protocol.Task{
		ID:       taskID,
		ThreadID: threadID,
		Origin: protocol.TaskOrigin{
			Kind: "operator",
		},
		Title:               title,
		Instructions:        protocol.TruncateUTF8Head(promptBuilder.String(), protocol.PromptMaximumBytes),
		Status:              "ready",
		AttemptCount:        0,
		MaxAttempts:         protocol.MaximumTaskAttempts,
		Dependencies:        []protocol.TaskDependency{},
		Requirements:        requirements,
		PlacementInstanceID: instance.ID,
		PreferredInstanceID: instance.ID,
		CreatedAt:           nowText,
		UpdatedAt:           nowText,
	}
	state.Tasks[taskID] = task
	return taskID
}

func (service *Service) ensureCallerMailboxInState(
	state *store.State,
	caller CallerIdentity,
	fromOverride string,
	nowText string,
) (protocol.AgentMailbox, error) {
	switch caller.Kind {
	case "run":
		if caller.InstanceID == "" {
			return protocol.AgentMailbox{}, forbiddenError("worker run has no associated instance mailbox")
		}
		instance, exists := state.Instances[caller.InstanceID]
		if !exists {
			return protocol.AgentMailbox{}, notFound(fmt.Sprintf("instance %s does not exist", caller.InstanceID))
		}
		allocation, _ := state.LatestAllocationForInstance(instance.ID)
		return service.ensureInstanceMailboxInState(state, instance, allocation, nowText), nil

	case "orchestrator-client":
		if caller.Observer {
			return protocol.AgentMailbox{}, observerForbiddenError("use agent mail")
		}
		if caller.SessionID != "" && service.isSupersededSessionID(caller.SessionID) {
			return protocol.AgentMailbox{}, forbiddenError("session was superseded by a resumed connection")
		}
		owner := mailboxOwnerFromCaller(caller)
		effectiveClientID := caller.ClientID
		if caller.SessionID != "" {
			service.clientsMutex.RLock()
			liveSession := service.clients[caller.SessionID]
			service.clientsMutex.RUnlock()
			if liveSession != nil {
				if liveSession.isSuperseded() {
					return protocol.AgentMailbox{}, forbiddenError("session was superseded by a resumed connection")
				}
				if sameMailboxSessionOwner(liveSession.owner, owner) {
					if currentID := liveSession.currentClientID(); currentID != "" {
						effectiveClientID = currentID
					}
				}
			}
		}
		return service.upsertClientMailboxWithOwnerInState(state, effectiveClientID, caller.SessionID, nil, owner, nowText), nil

	case "operator":
		defaultHost := service.defaultMasterHost()
		requested := strings.TrimSpace(fromOverride)
		if requested == "" {
			requested = "operator@" + defaultHost
		}
		handle, host, address, err := protocol.NormalizeRenameTarget(requested, defaultHost)
		if err != nil {
			return protocol.AgentMailbox{}, invalidRequest(err.Error())
		}
		for mailboxID, existing := range state.Mailboxes {
			if existing.Address == address {
				existing.LastSeenAt = nowText
				existing.UnreadCount = countUnreadMailForMailbox(state, existing.ID)
				state.Mailboxes[mailboxID] = existing
				return existing, nil
			}
		}
		mailbox := protocol.AgentMailbox{
			ID:           protocol.NewIdentifier("mbox"),
			Address:      address,
			Handle:       handle,
			Host:         host,
			CustomHandle: true,
			Kind:         "operator",
			Status:       "online",
			Harness:      "operator",
			UnreadCount:  0,
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
			LastSeenAt:   nowText,
		}
		state.Mailboxes[mailbox.ID] = mailbox
		return mailbox, nil

	default:
		return protocol.AgentMailbox{}, forbiddenError("caller cannot access agent mail")
	}
}

func resolveMailboxInState(state *store.State, rawTarget string) (protocol.AgentMailbox, bool) {
	trimmed := strings.ToLower(strings.TrimSpace(rawTarget))
	if trimmed == "" {
		return protocol.AgentMailbox{}, false
	}

	if strings.Contains(trimmed, "@") {
		_, _, normalizedAddress, ok := protocol.ParseMailAddress(trimmed)
		if !ok {
			return protocol.AgentMailbox{}, false
		}
		var fallback protocol.AgentMailbox
		hasFallback := false
		for _, mailbox := range state.Mailboxes {
			if mailbox.Address == normalizedAddress {
				if isActiveMailboxStatus(mailbox.Status) {
					return mailbox, true
				}
				if !hasFallback || mailbox.UpdatedAt > fallback.UpdatedAt {
					fallback = mailbox
					hasFallback = true
				}
			}
		}
		if hasFallback {
			return fallback, true
		}

		for _, mailbox := range state.Mailboxes {
			if slices.Contains(mailbox.Aliases, normalizedAddress) {
				if isActiveMailboxStatus(mailbox.Status) {
					return mailbox, true
				}
				if !hasFallback || mailbox.UpdatedAt > fallback.UpdatedAt {
					fallback = mailbox
					hasFallback = true
				}
			}
		}
		return fallback, hasFallback
	}

	handle, ok := protocol.NormalizeMailHandle(trimmed)
	if !ok {
		return protocol.AgentMailbox{}, false
	}
	var activeMatches []protocol.AgentMailbox
	var inactiveMatches []protocol.AgentMailbox
	for _, mailbox := range state.Mailboxes {
		if mailbox.Handle == handle {
			if isActiveMailboxStatus(mailbox.Status) {
				activeMatches = append(activeMatches, mailbox)
			} else if mailbox.Status != "released" {
				inactiveMatches = append(inactiveMatches, mailbox)
			}
		}
	}
	if len(activeMatches) == 1 {
		return activeMatches[0], true
	}
	if len(activeMatches) == 0 && len(inactiveMatches) == 1 {
		return inactiveMatches[0], true
	}
	return protocol.AgentMailbox{}, false
}

func allocateUniqueHandle(
	state *store.State,
	desiredHandle string,
	host string,
	excludeMailboxID string,
) string {
	normalizedBase, ok := protocol.NormalizeMailHandle(desiredHandle)
	if !ok {
		normalizedBase = "agent"
	}
	candidate := normalizedBase
	for suffix := 2; suffix < 100000; suffix++ {
		address := candidate + "@" + host
		taken := false
		for mailboxID, existing := range state.Mailboxes {
			if mailboxID == excludeMailboxID {
				continue
			}
			if existing.Address == address || (isActiveMailboxStatus(existing.Status) && slices.Contains(existing.Aliases, address)) {
				taken = true
				break
			}
		}
		if !taken {
			return candidate
		}
		suffixText := fmt.Sprintf("-%d", suffix)
		maximumBaseLength := protocol.MailHandleMaximumBytes - len(suffixText)
		baseSegment := normalizedBase
		if len(baseSegment) > maximumBaseLength {
			baseSegment = strings.Trim(baseSegment[:maximumBaseLength], "-_.")
		}
		candidate = baseSegment + suffixText
	}
	return fmt.Sprintf("%s-%d", normalizedBase, time.Now().UnixNano()%10000)
}

// allocateFriendlyHandle draws an unused name from the agent name pool,
// preferring the same name on every reconnect of a given session. Unlike
// allocateUniqueHandle the reservation check spans every host on the hub, so a
// bare handle mentioned in the lobby identifies one agent. It returns an empty
// string once the pool is exhausted, leaving the caller to fall back to a
// harness-derived handle.
func allocateFriendlyHandle(state *store.State, seed string, excludeMailboxID string) string {
	names := protocol.AgentNames()
	if len(names) == 0 {
		return ""
	}
	reserved := reservedAgentNames(state, excludeMailboxID)
	digest := sha256.Sum256([]byte(seed))
	startIndex := int(binary.BigEndian.Uint32(digest[:4]) % uint32(len(names)))
	for offset := range names {
		candidate := names[(startIndex+offset)%len(names)]
		if !reserved[candidate] {
			return candidate
		}
	}
	return ""
}

// reservedAgentNames collects the handles a new mailbox must avoid. A released
// mailbox is unreachable by bare handle, and one the lobby retention sweep has
// hidden has been offline past the retention window, so both release their
// names back to the pool.
func reservedAgentNames(state *store.State, excludeMailboxID string) map[string]bool {
	reserved := map[string]bool{}
	for mailboxID, mailbox := range state.Mailboxes {
		if mailboxID == excludeMailboxID || mailbox.Status == "released" || mailbox.LobbyHidden {
			continue
		}
		if mailbox.Handle != "" {
			reserved[mailbox.Handle] = true
		}
		for _, alias := range mailbox.Aliases {
			if aliasHandle, _, found := strings.Cut(alias, "@"); found && aliasHandle != "" {
				reserved[aliasHandle] = true
			}
		}
	}
	return reserved
}

func shortNumericSeed(seed string, processID int) int {
	if processID >= 100 && processID <= 99999 {
		return processID
	}
	if processID > 99999 {
		return (processID % 9000) + 1000
	}
	digest := sha256.Sum256([]byte(seed))
	number := int(binary.BigEndian.Uint32(digest[:4])%9000) + 1000
	return number
}

func isActiveMailboxStatus(status string) bool {
	return status == "online" || status == "idle" || status == "busy"
}

func mailboxStatusForInstance(instanceStatus string) string {
	switch instanceStatus {
	case "busy":
		return "busy"
	case "draining", "released", "failed":
		return "released"
	default:
		return "idle"
	}
}

func countUnreadMailForMailbox(state *store.State, mailboxID string) int {
	count := 0
	for _, message := range state.MailMessages {
		if message.ToMailboxID == mailboxID && !message.Read {
			count++
		}
	}
	return count
}

func isLobbyMemberCallerInState(state *store.State, caller CallerIdentity, mailbox protocol.AgentMailbox) bool {
	if !protocol.IsLobbyMemberMailbox(mailbox) {
		return false
	}
	switch caller.Kind {
	case "orchestrator-client":
		return true
	case "run":
		return isResidentInstanceCallerInState(state, caller)
	default:
		return false
	}
}

func lobbyCandidateHandlesForMailbox(state *store.State, mailbox protocol.AgentMailbox) []string {
	handles := mailboxHandles(mailbox)
	if mailbox.Kind == "instance" && mailbox.InstanceID != "" {
		if instance, exists := state.Instances[mailbox.InstanceID]; exists && instance.Handle != "" {
			if normalized, ok := protocol.NormalizeMailHandle(instance.Handle); ok && !slices.Contains(handles, normalized) {
				handles = append(handles, normalized)
			}
		}
	}
	return handles
}

func isLobbyMessageAuthoredByMailbox(
	state *store.State,
	entry protocol.RoomMessage,
	mailbox protocol.AgentMailbox,
	candidateHandles []string,
) bool {
	if state != nil && entry.ID != "" {
		if authorMailboxID, hasAuthorMailbox := state.LobbyMessageAuthorMailboxes[entry.ID]; hasAuthorMailbox {
			return authorMailboxID == mailbox.ID
		}
	}
	switch mailbox.Kind {
	case "instance":
		if entry.Author.Kind != "task" {
			return false
		}
		if entry.Author.InstanceID != "" && mailbox.InstanceID != "" {
			return entry.Author.InstanceID == mailbox.InstanceID
		}
		if normalizedAuthorHandle, ok := protocol.NormalizeMailHandle(entry.Author.Handle); ok {
			return slices.Contains(candidateHandles, normalizedAuthorHandle)
		}
		return false

	case "mcp-session":
		if entry.Author.Kind != "orchestrator" {
			return false
		}
		if entry.Author.ClientID != "" {
			if mailbox.ClientID != "" && entry.Author.ClientID == mailbox.ClientID {
				if entry.Author.Handle == "" {
					return true
				}
				sharedClientID := false
				for otherID, other := range state.Mailboxes {
					if otherID != mailbox.ID && other.Kind == "mcp-session" && other.ClientID == mailbox.ClientID {
						sharedClientID = true
						break
					}
				}
				if !sharedClientID {
					return true
				}
				if normalizedAuthorHandle, ok := protocol.NormalizeMailHandle(entry.Author.Handle); ok {
					return slices.Contains(candidateHandles, normalizedAuthorHandle)
				}
				return false
			}
			for otherID, other := range state.Mailboxes {
				if otherID != mailbox.ID && other.Kind == "mcp-session" && other.ClientID == entry.Author.ClientID {
					return false
				}
			}
		}
		if normalizedAuthorHandle, ok := protocol.NormalizeMailHandle(entry.Author.Handle); ok {
			return slices.Contains(candidateHandles, normalizedAuthorHandle)
		}
		return false

	default:
		return false
	}
}

func summarizeLobbyUnreadForMailbox(
	state *store.State,
	mailbox protocol.AgentMailbox,
	scope *protocol.AccessGrantScope,
) (int, int, int64) {
	if state == nil || !protocol.IsLobbyMemberMailbox(mailbox) || !protocol.ScopeAllowsThread(scope, protocol.LobbyThreadID) {
		return 0, 0, 0
	}
	messages := state.RoomMessages[protocol.LobbyThreadID]
	if len(messages) == 0 {
		return 0, 0, 0
	}
	candidateHandles := lobbyCandidateHandlesForMailbox(state, mailbox)
	unreadCount := 0
	unreadMentionCount := 0
	var firstUnreadMentionSequence int64
	for _, entry := range messages {
		if entry.Sequence <= mailbox.LobbyReadSequence {
			continue
		}
		if strings.EqualFold(entry.Kind, protocol.RoomMessageKindPresence) {
			continue
		}
		if !protocol.InstanceSubscribesToRoomChannel(mailbox.Channels, entry.Channel) {
			continue
		}
		if !protocol.ScopeAllowsRoomChannel(scope, entry.Channel) {
			continue
		}
		if isLobbyMessageAuthoredByMailbox(state, entry, mailbox, candidateHandles) {
			continue
		}
		unreadCount++
		if len(candidateHandles) > 0 {
			parsedMentions := parsedMentionsForRoomMessage(entry)
			if matchesAnyHandle(candidateHandles, parsedMentions.Handles) {
				unreadMentionCount++
				if firstUnreadMentionSequence == 0 {
					firstUnreadMentionSequence = entry.Sequence
				}
			}
		}
	}
	return unreadCount, unreadMentionCount, firstUnreadMentionSequence
}

func countLobbyUnreadForMailbox(
	state *store.State,
	mailbox protocol.AgentMailbox,
	scope *protocol.AccessGrantScope,
) (int, int) {
	unreadCount, unreadMentionCount, _ := summarizeLobbyUnreadForMailbox(state, mailbox, scope)
	return unreadCount, unreadMentionCount
}

func nextMailSequenceForMailbox(state *store.State, mailboxID string) int64 {
	var maximumSequence int64
	for _, message := range state.MailMessages {
		if message.ToMailboxID == mailboxID && message.Sequence > maximumSequence {
			maximumSequence = message.Sequence
		}
	}
	return maximumSequence + 1
}

func nextSentSequenceForMailbox(state *store.State, mailboxID string) int64 {
	var maximumSequence int64
	for _, message := range state.MailMessages {
		if message.FromMailboxID == mailboxID {
			maximumSequence = max(maximumSequence, message.SentSequence)
		}
	}
	return maximumSequence + 1
}

func collectMailMessages(
	state *store.State,
	mailboxID string,
	box string,
	input ReadMailInput,
) []protocol.MailMessage {
	var matched []protocol.MailMessage
	for _, message := range state.MailMessages {
		if input.ConversationID != "" && message.ConversationID != input.ConversationID {
			continue
		}
		if box == "sent" {
			if message.FromMailboxID != mailboxID || message.SentSequence <= input.AfterSentSequence {
				continue
			}
		} else {
			if message.ToMailboxID != mailboxID {
				continue
			}
			if input.UnreadOnly && message.Read {
				continue
			}
			if input.AfterSequence > 0 && message.Sequence <= input.AfterSequence {
				continue
			}
		}
		matched = append(matched, message)
	}

	slices.SortFunc(matched, func(left, right protocol.MailMessage) int {
		if box == "sent" {
			return cmp.Compare(left.SentSequence, right.SentSequence)
		}
		if compared := cmp.Compare(left.Sequence, right.Sequence); compared != 0 {
			return compared
		}
		if compared := cmp.Compare(left.CreatedAt, right.CreatedAt); compared != 0 {
			return compared
		}
		return cmp.Compare(left.ID, right.ID)
	})
	if matched == nil {
		matched = []protocol.MailMessage{}
	}
	return matched
}
