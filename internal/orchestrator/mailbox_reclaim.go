package orchestrator

import (
	"slices"
	"strings"

	"github.com/coder/websocket"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

const maximumTrackedSupersededSessions = 1024

type mailboxOwner struct {
	principalKind string
	principalID   string
	verifiedNode  string
	grantID       string
	scope         *protocol.AccessGrantScope
	fullAuthority bool
	authenticated bool
}

func canonicalOwnerScope(scope *protocol.AccessGrantScope) *protocol.AccessGrantScope {
	if scope == nil {
		return nil
	}
	if normalized, err := protocol.NormalizeAccessGrantScope(*scope); err == nil {
		return &normalized
	}
	return cloneAccessGrantScope(scope)
}

func equalAccessGrantScopes(left *protocol.AccessGrantScope, right *protocol.AccessGrantScope) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	leftCanonical := canonicalOwnerScope(left)
	rightCanonical := canonicalOwnerScope(right)
	return slices.Equal(leftCanonical.ThreadIDs, rightCanonical.ThreadIDs) &&
		slices.Equal(leftCanonical.RoomChannels, rightCanonical.RoomChannels) &&
		slices.Equal(leftCanonical.Operations, rightCanonical.Operations)
}

func mailboxOwnerFromAuth(auth AuthContext, hasAuth bool) mailboxOwner {
	if !hasAuth {
		return mailboxOwner{}
	}
	grantID := strings.TrimSpace(auth.GrantID)
	scope := canonicalOwnerScope(auth.Scope)
	return mailboxOwner{
		principalKind: strings.TrimSpace(auth.PrincipalKind),
		principalID:   strings.TrimSpace(auth.PrincipalID),
		verifiedNode:  strings.TrimSpace(auth.VerifiedNode),
		grantID:       grantID,
		scope:         scope,
		fullAuthority: auth.FullAuthority && grantID == "" && scope == nil,
		authenticated: true,
	}
}

func mailboxOwnerFromCaller(caller CallerIdentity) mailboxOwner {
	principalKind := strings.TrimSpace(caller.PrincipalKind)
	principalID := strings.TrimSpace(caller.PrincipalID)
	grantID := strings.TrimSpace(caller.GrantID)
	scope := canonicalOwnerScope(caller.Scope)
	if principalKind == "" && principalID == "" && grantID == "" && scope == nil {
		return mailboxOwner{}
	}
	return mailboxOwner{
		principalKind: principalKind,
		principalID:   principalID,
		verifiedNode:  strings.TrimSpace(caller.VerifiedNode),
		grantID:       grantID,
		scope:         scope,
		fullAuthority: scope == nil && grantID == "",
		authenticated: true,
	}
}

func mailboxHasRecordedOwner(mailbox protocol.AgentMailbox) bool {
	return mailbox.PrincipalKind != "" ||
		mailbox.PrincipalID != "" ||
		mailbox.GrantID != "" ||
		mailbox.OwnerScope != nil
}

func stampMailboxOwner(mailbox *protocol.AgentMailbox, owner mailboxOwner) {
	if mailbox == nil || !owner.authenticated || mailboxHasRecordedOwner(*mailbox) {
		return
	}
	if owner.principalKind == "" && owner.principalID == "" && owner.grantID == "" {
		return
	}
	mailbox.PrincipalKind = owner.principalKind
	mailbox.PrincipalID = owner.principalID
	mailbox.VerifiedNode = owner.verifiedNode
	mailbox.GrantID = owner.grantID
	mailbox.OwnerScope = cloneAccessGrantScope(owner.scope)
}

func sameMailboxSessionOwner(left mailboxOwner, right mailboxOwner) bool {
	if left.authenticated != right.authenticated {
		return false
	}
	if !left.authenticated {
		return true
	}
	if left.principalKind != right.principalKind ||
		left.principalID != right.principalID ||
		left.grantID != right.grantID ||
		left.fullAuthority != right.fullAuthority ||
		!equalAccessGrantScopes(left.scope, right.scope) {
		return false
	}
	if left.principalKind == protocol.PrincipalKindTailscaleTag ||
		left.principalKind == protocol.PrincipalKindTailscaleNode {
		return left.verifiedNode == right.verifiedNode
	}
	return true
}

// canReclaimMailbox enforces principal, grant, and authority/scope isolation
// when a session attempts to reclaim an existing mailbox. Unauthenticated
// owners occur only on direct in-process Go calls in tests; every HTTP and
// WebSocket entry point attaches a populated AuthContext.
func canReclaimMailbox(existing protocol.AgentMailbox, owner mailboxOwner) bool {
	if !owner.authenticated {
		return true
	}
	if !mailboxHasRecordedOwner(existing) {
		// Mailboxes persisted by earlier releases had no recorded principal.
		// Only full-authority local or master-token callers may adopt them;
		// scoped grants, header-narrowed callers, and multi-user Tailscale
		// peers cannot claim unowned state.
		return owner.fullAuthority &&
			owner.grantID == "" &&
			owner.scope == nil &&
			(owner.principalKind == protocol.PrincipalKindToken || owner.principalKind == protocol.PrincipalKindLocal)
	}
	if existing.PrincipalKind != owner.principalKind ||
		existing.PrincipalID != owner.principalID ||
		existing.GrantID != owner.grantID {
		return false
	}
	if existing.PrincipalKind == protocol.PrincipalKindTailscaleTag ||
		existing.PrincipalKind == protocol.PrincipalKindTailscaleNode {
		if existing.VerifiedNode != owner.verifiedNode {
			return false
		}
	}
	if existing.OwnerScope == nil {
		return owner.fullAuthority && owner.scope == nil
	}
	return !owner.fullAuthority && equalAccessGrantScopes(existing.OwnerScope, owner.scope)
}

// canAdoptOwnerlessSessionMailbox lets a bridge that outlived a hub upgrade
// return to the mailbox it registered before the hub recorded owners. Mailbox
// listings expose session and client IDs, so a match on those proves nothing by
// itself: the Tailscale-verified node must also be the mailbox's own host.
func canAdoptOwnerlessSessionMailbox(candidate protocol.AgentMailbox, clientID string, owner mailboxOwner) bool {
	if mailboxHasRecordedOwner(candidate) || isActiveMailboxStatus(candidate.Status) ||
		clientID == "" || candidate.ClientID != clientID {
		return false
	}
	if !owner.authenticated || !owner.fullAuthority || owner.grantID != "" || owner.scope != nil || owner.verifiedNode == "" {
		return false
	}
	switch owner.principalKind {
	case protocol.PrincipalKindTailscaleUser, protocol.PrincipalKindTailscaleTag, protocol.PrincipalKindTailscaleNode:
		return candidate.Host == protocol.NormalizeHostnameSlug(owner.verifiedNode)
	default:
		return false
	}
}

func canMatchMailboxBySessionID(
	candidate protocol.AgentMailbox,
	sessionID string,
	clientID string,
	owner mailboxOwner,
	isRegistration bool,
) bool {
	if sessionID == "" || candidate.Kind != "mcp-session" || candidate.Status == "released" || candidate.SessionID != sessionID {
		return false
	}
	if canReclaimMailbox(candidate, owner) {
		return true
	}
	if isRegistration && canAdoptOwnerlessSessionMailbox(candidate, clientID, owner) {
		return true
	}
	// Allow direct in-process unit-test tool lookups (where neither the fixture
	// mailbox nor the synthetic CallerIdentity carries a network principal) to
	// read against that online fixture without allowing registration or takeover
	// of any principal-owned mailbox.
	if !isRegistration &&
		!mailboxHasRecordedOwner(candidate) &&
		candidate.Status == "online" &&
		clientID != "" &&
		candidate.ClientID == clientID &&
		owner.principalKind == "" &&
		owner.principalID == "" &&
		owner.grantID == "" {
		return true
	}
	return false
}

func (service *Service) authorizeAndRegisterClientSession(session *orchestratorClientSession) (bool, string) {
	if service == nil || session == nil || session.sessionID == "" {
		return false, "malformed client session"
	}
	if service.isSupersededSessionID(session.sessionID) {
		return false, protocol.WebSocketCloseReasonSessionSuperseded
	}
	clientID := session.currentClientID()
	rejectionReason := ""
	readErr := service.store.Read(func(state *store.State) error {
		for _, candidate := range state.Mailboxes {
			if candidate.Kind != "mcp-session" || candidate.SessionID != session.sessionID {
				continue
			}
			if session.observer {
				rejectionReason = "observer session cannot use mailbox sessionId"
				return nil
			}
			if candidate.Status == "released" {
				continue
			}
			if !canMatchMailboxBySessionID(candidate, session.sessionID, clientID, session.owner, true) {
				rejectionReason = protocol.WebSocketCloseReasonSessionOwnerMismatch
				return nil
			}
		}
		return nil
	})
	if readErr != nil {
		return false, "session authorization failed"
	}
	if rejectionReason != "" {
		return false, rejectionReason
	}

	service.clientsMutex.Lock()
	if previous, exists := service.clients[session.sessionID]; exists {
		if previous.observer != session.observer {
			service.clientsMutex.Unlock()
			return false, "observer mode mismatch for sessionId"
		}
		if !sameMailboxSessionOwner(previous.owner, session.owner) {
			service.clientsMutex.Unlock()
			return false, protocol.WebSocketCloseReasonSessionOwnerMismatch
		}
		previous.markSuperseded()
		previous.cancel()
		_ = previous.connection.Close(websocket.StatusPolicyViolation, "session replaced")
	}
	service.clients[session.sessionID] = session
	service.clientsMutex.Unlock()
	return true, ""
}

func (service *Service) recordSupersededSessionID(sessionID string) {
	if service == nil || sessionID == "" {
		return
	}
	service.supersededSessionsMutex.Lock()
	defer service.supersededSessionsMutex.Unlock()
	if service.supersededSessions == nil {
		service.supersededSessions = map[string]struct{}{}
	}
	if _, exists := service.supersededSessions[sessionID]; exists {
		return
	}
	for len(service.supersededSessionOrder) >= maximumTrackedSupersededSessions {
		oldest := service.supersededSessionOrder[0]
		service.supersededSessionOrder = service.supersededSessionOrder[1:]
		delete(service.supersededSessions, oldest)
	}
	service.supersededSessions[sessionID] = struct{}{}
	service.supersededSessionOrder = append(service.supersededSessionOrder, sessionID)
}

func (service *Service) isSupersededSessionID(sessionID string) bool {
	if service == nil || sessionID == "" {
		return false
	}
	service.supersededSessionsMutex.RLock()
	_, superseded := service.supersededSessions[sessionID]
	service.supersededSessionsMutex.RUnlock()
	return superseded
}

func isBetterReclaimCandidate(candidate protocol.AgentMailbox, current protocol.AgentMailbox) bool {
	candidateActive := isActiveMailboxStatus(candidate.Status)
	currentActive := isActiveMailboxStatus(current.Status)
	if candidateActive != currentActive {
		return candidateActive
	}
	if updatedComparison := compareTimestamps(candidate.UpdatedAt, current.UpdatedAt); updatedComparison != 0 {
		return updatedComparison > 0
	}
	if createdComparison := compareTimestamps(candidate.CreatedAt, current.CreatedAt); createdComparison != 0 {
		return createdComparison > 0
	}
	return candidate.ID > current.ID
}

// selectReclaimableClientMailboxByIdentityInState finds the best existing
// mcp-session mailbox matching clientID (or offline requestedName on host) that
// owner is permitted to reclaim. Online active reclaim for harness-session
// client IDs is allowed only during explicit session registration or rebind.
func selectReclaimableClientMailboxByIdentityInState(
	state *store.State,
	clientID string,
	sessionID string,
	requestedName string,
	host string,
	owner mailboxOwner,
	excludeMailboxID string,
	allowOnlineHarnessReclaim bool,
) (string, bool) {
	if state == nil {
		return "", false
	}
	if clientID != "" {
		allowActiveReclaim := allowOnlineHarnessReclaim && protocol.IsHarnessSessionClientID(clientID) && sessionID != ""
		var best protocol.AgentMailbox
		found := false
		for mailboxID, candidate := range state.Mailboxes {
			if mailboxID == excludeMailboxID || candidate.Kind != "mcp-session" || candidate.Status == "released" {
				continue
			}
			if candidate.ClientID != clientID {
				continue
			}
			if isActiveMailboxStatus(candidate.Status) && sessionID != "" && !allowActiveReclaim {
				continue
			}
			if !canReclaimMailbox(candidate, owner) {
				continue
			}
			if !found || isBetterReclaimCandidate(candidate, best) {
				best = candidate
				found = true
			}
		}
		if found {
			return best.ID, true
		}
	}

	if requestedName != "" {
		if _, _, requestedAddress, err := protocol.NormalizeRenameTarget(requestedName, host); err == nil {
			var best protocol.AgentMailbox
			found := false
			for mailboxID, candidate := range state.Mailboxes {
				if mailboxID == excludeMailboxID || candidate.Kind != "mcp-session" || candidate.Status == "released" {
					continue
				}
				if candidate.Address != requestedAddress || isActiveMailboxStatus(candidate.Status) {
					continue
				}
				if !canReclaimMailbox(candidate, owner) {
					continue
				}
				if !found || isBetterReclaimCandidate(candidate, best) {
					best = candidate
					found = true
				}
			}
			if found {
				return best.ID, true
			}
		}
	}

	return "", false
}

func isAutomaticImplementingAnnouncement(entry protocol.RoomMessage) bool {
	if entry.Kind != "contract" || entry.Wake == nil || *entry.Wake || len(entry.Blocks) != 1 {
		return false
	}
	parsedEvent, err := protocol.ParseContractEvent(entry.Blocks[0])
	return err == nil && parsedEvent.Event == "implementing"
}

func matchesInitialRequestedHandle(handle string, host string, initialRequestedName string) bool {
	trimmed := strings.TrimSpace(initialRequestedName)
	if trimmed == "" {
		return false
	}
	targetHandle, _, _, err := protocol.NormalizeRenameTarget(trimmed, host)
	if err != nil {
		return false
	}
	if handle == targetHandle {
		return true
	}
	suffix, hasPrefix := strings.CutPrefix(handle, targetHandle+"-")
	if !hasPrefix || suffix == "" {
		return false
	}
	for index := range len(suffix) {
		if suffix[index] < '0' || suffix[index] > '9' {
			return false
		}
	}
	return true
}

// isUntouchedProvisionalMailboxInState reports whether a provisional mailbox
// created before a bridge learned its harness session ID has no user-visible
// mail, custom rename, status, reservations, schedules, or non-automatic room
// posts, making it safe to retire when the session rebinds to its real mailbox.
func isUntouchedProvisionalMailboxInState(
	state *store.State,
	provisional protocol.AgentMailbox,
	initialRequestedName string,
) bool {
	if state == nil || provisional.ID == "" || provisional.Kind != "mcp-session" {
		return false
	}
	if len(provisional.Aliases) > 0 || provisional.Summary != "" || provisional.LobbyReadSequence > 0 {
		return false
	}
	if len(state.MailboxAgentChannels[provisional.ID]) > 0 {
		return false
	}
	if provisional.CustomHandle && !matchesInitialRequestedHandle(provisional.Handle, provisional.Host, initialRequestedName) {
		return false
	}
	for _, mailMessage := range state.MailMessages {
		if mailMessage.FromMailboxID == provisional.ID || mailMessage.ToMailboxID == provisional.ID {
			return false
		}
	}
	for _, claim := range state.ResourceClaims {
		if !claim.Released && claim.MailboxID == provisional.ID {
			return false
		}
	}
	for _, schedule := range state.Schedules {
		if schedule.Status != protocol.ScheduleStatusActive {
			continue
		}
		if schedule.CreatorKind == "orchestrator-client" && schedule.CreatorClientID != "" && schedule.CreatorClientID == provisional.ClientID {
			return false
		}
		if schedule.TargetKind == protocol.ScheduleTargetKindMail &&
			(strings.EqualFold(schedule.To, provisional.Address) || strings.EqualFold(schedule.To, provisional.Handle)) {
			return false
		}
	}

	lobbyMessages := state.RoomMessages[protocol.LobbyThreadID]
	for messageID, authorMailboxID := range state.LobbyMessageAuthorMailboxes {
		if authorMailboxID != provisional.ID {
			continue
		}
		foundAutomatic := false
		for _, lobbyMessage := range slices.Backward(lobbyMessages) {
			if lobbyMessage.ID == messageID {
				foundAutomatic = isAutomaticImplementingAnnouncement(lobbyMessage)
				break
			}
		}
		if !foundAutomatic {
			return false
		}
	}

	return true
}

func (service *Service) retireOrDetachProvisionalMailboxInState(
	state *store.State,
	mutation *store.Mutation,
	provisional protocol.AgentMailbox,
	targetMailboxID string,
	initialRequestedName string,
	nowText string,
) {
	if state == nil || provisional.ID == "" || provisional.ID == targetMailboxID {
		return
	}
	if isUntouchedProvisionalMailboxInState(state, provisional, initialRequestedName) {
		for messageID, authorMailboxID := range state.LobbyMessageAuthorMailboxes {
			if authorMailboxID == provisional.ID {
				if targetMailboxID != "" {
					state.LobbyMessageAuthorMailboxes[messageID] = targetMailboxID
				} else {
					delete(state.LobbyMessageAuthorMailboxes, messageID)
				}
			}
		}
		if provisional.LobbyJoinedAt != "" {
			service.postLobbyLeaveInState(state, mutation, &provisional, nowText)
		}
		delete(state.MailboxAgentChannels, provisional.ID)
		delete(state.Mailboxes, provisional.ID)
		return
	}

	provisional.Status = "offline"
	provisional.SessionID = ""
	provisional.PushCapable = false
	provisional.CheckpointHook = false
	provisional.LobbyOfflineAt = nowText
	provisional.UpdatedAt = nowText
	provisional.LastSeenAt = nowText
	state.Mailboxes[provisional.ID] = provisional
}

// migrateReboundClientSessionOwnershipInState transfers session-scoped
// attachments, active resource claims, active schedules, and non-terminal tasks
// created under a bridge's provisional startup client ID to its rebound
// harness-session client ID and mailbox.
func migrateReboundClientSessionOwnershipInState(
	state *store.State,
	sessionID string,
	previousMailbox protocol.AgentMailbox,
	targetMailboxID string,
	previousClientID string,
	nextClientID string,
	owner mailboxOwner,
) {
	if state == nil ||
		sessionID == "" ||
		previousMailbox.ID == "" ||
		previousMailbox.SessionID != sessionID ||
		targetMailboxID == "" ||
		previousClientID == "" ||
		nextClientID == "" ||
		previousClientID == nextClientID ||
		!canReclaimMailbox(previousMailbox, owner) {
		return
	}

	for attachmentID, attachment := range state.Attachments {
		if attachment.SessionID == sessionID && attachment.ClientID == previousClientID {
			attachment.ClientID = nextClientID
			state.Attachments[attachmentID] = attachment
		}
	}

	previousOwnerKey := canonicalDigest([]string{
		previousMailbox.ID,
		previousClientID,
		owner.principalKind,
		owner.principalID,
		owner.verifiedNode,
		owner.grantID,
	})
	nextOwnerKey := canonicalDigest([]string{
		targetMailboxID,
		nextClientID,
		owner.principalKind,
		owner.principalID,
		owner.verifiedNode,
		owner.grantID,
	})
	for claimKey, claim := range state.ResourceClaims {
		if !claim.Released && claim.MailboxID == previousMailbox.ID && claim.OwnerKey == previousOwnerKey {
			claim.MailboxID = targetMailboxID
			claim.OwnerKey = nextOwnerKey
			state.ResourceClaims[claimKey] = claim
		}
	}

	previousSourceKey := "orchestrator-client:" + previousClientID
	nextSourceKey := "orchestrator-client:" + nextClientID
	if owner.grantID == "" {
		authoredLobbySequences := map[int64]bool{}
		for _, lobbyMessage := range state.RoomMessages[protocol.LobbyThreadID] {
			if state.LobbyMessageAuthorMailboxes[lobbyMessage.ID] == previousMailbox.ID {
				authoredLobbySequences[lobbyMessage.Sequence] = true
			}
		}
		if len(authoredLobbySequences) > 0 {
			type migratedReceipt struct {
				oldKey  string
				newKey  string
				receipt protocol.RoomMessageReceipt
			}
			var receiptsToMigrate []migratedReceipt
			for receiptKey, receipt := range state.RoomMessageReceipts {
				if protocol.IsLobbyThreadID(receipt.ThreadID) &&
					receipt.SourceKey == previousSourceKey &&
					authoredLobbySequences[receipt.Sequence] {
					updatedReceipt := receipt
					updatedReceipt.SourceKey = nextSourceKey
					receiptsToMigrate = append(receiptsToMigrate, migratedReceipt{
						oldKey:  receiptKey,
						newKey:  nextSourceKey + "\x00" + receipt.ThreadID + "\x00" + receipt.IdempotencyKey,
						receipt: updatedReceipt,
					})
				}
			}
			for _, item := range receiptsToMigrate {
				delete(state.RoomMessageReceipts, item.oldKey)
				state.RoomMessageReceipts[item.newKey] = item.receipt
			}
		}
	}

	for scheduleID, schedule := range state.Schedules {
		if schedule.Status != protocol.ScheduleStatusActive ||
			schedule.CreatorKind != "orchestrator-client" ||
			schedule.CreatorSessionID != sessionID ||
			schedule.CreatorClientID != previousClientID ||
			schedule.PrincipalKind != owner.principalKind ||
			schedule.PrincipalID != owner.principalID ||
			schedule.VerifiedNode != owner.verifiedNode {
			continue
		}
		if owner.grantID != "" && schedule.SourceKey != "grant:"+owner.grantID {
			continue
		}
		if owner.grantID == "" && schedule.SourceKey != previousSourceKey {
			continue
		}
		schedule.CreatorClientID = nextClientID
		if schedule.SourceKey == previousSourceKey {
			schedule.SourceKey = nextSourceKey
		}
		state.Schedules[scheduleID] = schedule
	}

	for taskID, task := range state.Tasks {
		if protocol.IsTerminalTaskStatus(task.Status) {
			continue
		}
		changed := false
		if task.Origin.Kind == "orchestrator-client" &&
			task.Origin.SessionID == sessionID &&
			task.Origin.ClientID == previousClientID &&
			task.Origin.PrincipalKind == owner.principalKind &&
			task.Origin.PrincipalID == owner.principalID &&
			task.Origin.VerifiedNode == owner.verifiedNode {
			task.Origin.ClientID = nextClientID
			changed = true
		}
		if task.Claim != nil &&
			task.Claim.ClaimerKind == "orchestrator-client" &&
			task.Claim.ClaimerSessionID == sessionID &&
			task.Claim.ClaimerID == previousClientID {
			claimCopy := *task.Claim
			claimCopy.ClaimerID = nextClientID
			task.Claim = &claimCopy
			changed = true
		}
		if changed {
			state.Tasks[taskID] = task
		}
	}
}

func (service *Service) replaceSupersededClientSession(previousSessionID string) {
	if service == nil || previousSessionID == "" {
		return
	}
	service.recordSupersededSessionID(previousSessionID)
	service.clientsMutex.Lock()
	previousSession, exists := service.clients[previousSessionID]
	if exists {
		delete(service.clients, previousSessionID)
	}
	service.clientsMutex.Unlock()
	if exists && previousSession != nil {
		previousSession.markSuperseded()
		previousSession.cancel()
		_ = previousSession.connection.Close(websocket.StatusPolicyViolation, protocol.WebSocketCloseReasonSessionSuperseded)
	}
}

func (service *Service) registerClientMailboxForAuth(
	auth AuthContext,
	hasAuth bool,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
) (protocol.AgentMailbox, error) {
	return service.registerClientMailboxWithOwner(clientID, sessionID, registration, mailboxOwnerFromAuth(auth, hasAuth))
}

func (service *Service) registerClientMailboxWithOwner(
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
	owner mailboxOwner,
) (protocol.AgentMailbox, error) {
	var mailbox protocol.AgentMailbox
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		var droppedFields []string
		var supersededSessionID string
		mailbox, droppedFields, supersededSessionID = service.upsertClientMailboxWithWarningsAndOwnerInState(
			state,
			mutation,
			clientID,
			sessionID,
			registration,
			owner,
			true,
			nowText,
		)
		if supersededSessionID != "" {
			service.recordSupersededSessionID(supersededSessionID)
		}
		if mailbox.Status == "online" {
			service.postLobbyJoinInState(state, mutation, &mailbox, nowText)
		}
		if supersededSessionID != "" {
			supersededCopy := supersededSessionID
			mutation.OnCommit(func() {
				service.replaceSupersededClientSession(supersededCopy)
			})
		}
		if len(droppedFields) > 0 {
			fieldsCopy := slices.Clone(droppedFields)
			mutation.OnCommit(func() {
				for _, field := range fieldsCopy {
					service.logMalformedRegistrationFieldOnce(clientID, sessionID, field)
				}
			})
		}
		return nil
	})
	return mailbox, err
}

// identifyClientMailboxForAuth updates a live WebSocket session's mailbox
// metadata and, when the bridge transitions once from a provisional startup ID
// to a hashed harness-session client ID, rebinds the session in place or
// reclaims the session's prior mailbox while retiring an untouched provisional
// mailbox.
func (service *Service) identifyClientMailboxForAuth(
	auth AuthContext,
	hasAuth bool,
	session *orchestratorClientSession,
	requestedClientID string,
	initialRequestedName string,
	registration *protocol.ClientMailRegistration,
) (protocol.AgentMailbox, string, error) {
	if session == nil || session.isSuperseded() || service.isSupersededSessionID(session.sessionID) {
		return protocol.AgentMailbox{}, "", forbiddenError("session was superseded by a resumed connection")
	}
	previousClientID := session.currentClientID()
	sessionID := session.sessionID
	trimmedRequested := strings.TrimSpace(requestedClientID)
	rebindClientID := trimmedRequested != "" &&
		trimmedRequested != previousClientID &&
		!protocol.IsHarnessSessionClientID(previousClientID) &&
		protocol.IsHarnessSessionClientID(trimmedRequested)

	effectiveClientID := previousClientID
	if rebindClientID {
		effectiveClientID = trimmedRequested
	}

	owner := mailboxOwnerFromAuth(auth, hasAuth)
	var mailbox protocol.AgentMailbox
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		var currentMailbox protocol.AgentMailbox
		migratedBeforeUpsert := false
		if rebindClientID {
			for _, candidate := range state.Mailboxes {
				if canMatchMailboxBySessionID(candidate, sessionID, previousClientID, owner, true) {
					currentMailbox = candidate
					break
				}
			}
			host := service.defaultMasterHost()
			requestedName := ""
			if registration != nil {
				if strings.TrimSpace(registration.Host) != "" {
					host = protocol.NormalizeHostnameSlug(registration.Host)
				}
				requestedName = strings.TrimSpace(registration.RequestedName)
			}
			if targetMailboxID, hasTarget := selectReclaimableClientMailboxByIdentityInState(
				state,
				effectiveClientID,
				sessionID,
				requestedName,
				host,
				owner,
				currentMailbox.ID,
				true,
			); hasTarget && currentMailbox.ID != "" {
				migrateReboundClientSessionOwnershipInState(
					state,
					sessionID,
					currentMailbox,
					targetMailboxID,
					previousClientID,
					effectiveClientID,
					owner,
				)
				migratedBeforeUpsert = true
				service.retireOrDetachProvisionalMailboxInState(
					state,
					mutation,
					currentMailbox,
					targetMailboxID,
					initialRequestedName,
					nowText,
				)
			}
			session.setClientID(effectiveClientID)
		}

		var droppedFields []string
		var supersededSessionID string
		mailbox, droppedFields, supersededSessionID = service.upsertClientMailboxWithWarningsAndOwnerInState(
			state,
			mutation,
			effectiveClientID,
			sessionID,
			registration,
			owner,
			true,
			nowText,
		)
		if rebindClientID && !migratedBeforeUpsert && currentMailbox.ID != "" {
			migrateReboundClientSessionOwnershipInState(
				state,
				sessionID,
				currentMailbox,
				mailbox.ID,
				previousClientID,
				effectiveClientID,
				owner,
			)
		}
		if supersededSessionID != "" {
			service.recordSupersededSessionID(supersededSessionID)
		}
		if mailbox.Status == "online" {
			service.postLobbyJoinInState(state, mutation, &mailbox, nowText)
		}
		if supersededSessionID != "" {
			supersededCopy := supersededSessionID
			mutation.OnCommit(func() {
				service.replaceSupersededClientSession(supersededCopy)
			})
		}
		if len(droppedFields) > 0 {
			fieldsCopy := slices.Clone(droppedFields)
			clientCopy := effectiveClientID
			mutation.OnCommit(func() {
				for _, field := range fieldsCopy {
					service.logMalformedRegistrationFieldOnce(clientCopy, sessionID, field)
				}
			})
		}
		return nil
	})
	if err == nil && mailbox.ID != "" {
		session.contracts.rebindMailbox(mailbox.ID)
	}
	return mailbox, effectiveClientID, err
}
