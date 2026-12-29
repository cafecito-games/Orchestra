package orchestrator

import (
	"slices"
	"strings"

	"github.com/coder/websocket"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

type mailboxOwner struct {
	principalKind string
	principalID   string
	verifiedNode  string
	grantID       string
	fullAuthority bool
	authenticated bool
}

func mailboxOwnerFromAuth(auth AuthContext, hasAuth bool) mailboxOwner {
	if !hasAuth {
		return mailboxOwner{}
	}
	return mailboxOwner{
		principalKind: strings.TrimSpace(auth.PrincipalKind),
		principalID:   strings.TrimSpace(auth.PrincipalID),
		verifiedNode:  strings.TrimSpace(auth.VerifiedNode),
		grantID:       strings.TrimSpace(auth.GrantID),
		fullAuthority: auth.FullAuthority,
		authenticated: true,
	}
}

func mailboxOwnerFromCaller(caller CallerIdentity) mailboxOwner {
	if strings.TrimSpace(caller.PrincipalKind) == "" &&
		strings.TrimSpace(caller.PrincipalID) == "" &&
		strings.TrimSpace(caller.GrantID) == "" &&
		caller.Scope == nil {
		return mailboxOwner{}
	}
	return mailboxOwner{
		principalKind: strings.TrimSpace(caller.PrincipalKind),
		principalID:   strings.TrimSpace(caller.PrincipalID),
		verifiedNode:  strings.TrimSpace(caller.VerifiedNode),
		grantID:       strings.TrimSpace(caller.GrantID),
		fullAuthority: caller.Scope == nil && strings.TrimSpace(caller.GrantID) == "",
		authenticated: true,
	}
}

func mailboxHasRecordedOwner(mailbox protocol.AgentMailbox) bool {
	return mailbox.PrincipalKind != "" || mailbox.PrincipalID != "" || mailbox.GrantID != ""
}

func stampMailboxOwner(mailbox *protocol.AgentMailbox, owner mailboxOwner) {
	if mailbox == nil || !owner.authenticated || mailboxHasRecordedOwner(*mailbox) {
		return
	}
	mailbox.PrincipalKind = owner.principalKind
	mailbox.PrincipalID = owner.principalID
	mailbox.VerifiedNode = owner.verifiedNode
	mailbox.GrantID = owner.grantID
}

// canReclaimMailbox enforces principal and grant isolation when a new session
// attempts to reclaim an existing mailbox by client ID or requested name.
func canReclaimMailbox(existing protocol.AgentMailbox, owner mailboxOwner) bool {
	if !owner.authenticated {
		return !mailboxHasRecordedOwner(existing)
	}
	if !mailboxHasRecordedOwner(existing) {
		// Mailboxes persisted by earlier releases had no recorded principal.
		// Only full-authority local or master-token callers may adopt them;
		// scoped grants and multi-user Tailscale peers cannot claim unowned state.
		return owner.fullAuthority &&
			owner.grantID == "" &&
			(owner.principalKind == protocol.PrincipalKindToken || owner.principalKind == protocol.PrincipalKindLocal)
	}
	if existing.PrincipalKind != owner.principalKind ||
		existing.PrincipalID != owner.principalID ||
		existing.GrantID != owner.grantID {
		return false
	}
	if existing.PrincipalKind == protocol.PrincipalKindTailscaleTag ||
		existing.PrincipalKind == protocol.PrincipalKindTailscaleNode {
		return existing.VerifiedNode == owner.verifiedNode
	}
	return true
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
// owner is permitted to reclaim. Derived harness-session client IDs belong to a
// single conversation, so they may reclaim a mailbox whose previous WebSocket
// connection has not yet timed out.
func selectReclaimableClientMailboxByIdentityInState(
	state *store.State,
	clientID string,
	sessionID string,
	requestedName string,
	host string,
	owner mailboxOwner,
	excludeMailboxID string,
) (string, bool) {
	if state == nil {
		return "", false
	}
	if clientID != "" {
		allowActiveReclaim := protocol.IsHarnessSessionClientID(clientID) && sessionID != ""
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

func rebindClientSessionAttachmentsInState(
	state *store.State,
	sessionID string,
	previousClientID string,
	nextClientID string,
) {
	if state == nil || sessionID == "" || previousClientID == "" || nextClientID == "" || previousClientID == nextClientID {
		return
	}
	for attachmentID, attachment := range state.Attachments {
		if attachment.SessionID == sessionID && attachment.ClientID == previousClientID {
			attachment.ClientID = nextClientID
			state.Attachments[attachmentID] = attachment
		}
	}
}

func (service *Service) replaceSupersededClientSession(previousSessionID string) {
	if service == nil || previousSessionID == "" {
		return
	}
	service.clientsMutex.Lock()
	previousSession, exists := service.clients[previousSessionID]
	if exists {
		delete(service.clients, previousSessionID)
	}
	service.clientsMutex.Unlock()
	if exists && previousSession != nil {
		previousSession.cancel()
		_ = previousSession.connection.Close(websocket.StatusPolicyViolation, "mailbox reclaimed by resumed session")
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
			nowText,
		)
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
		if rebindClientID {
			var currentMailbox protocol.AgentMailbox
			for _, candidate := range state.Mailboxes {
				if candidate.Kind == "mcp-session" && candidate.SessionID == sessionID {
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
			); hasTarget && currentMailbox.ID != "" {
				service.retireOrDetachProvisionalMailboxInState(
					state,
					mutation,
					currentMailbox,
					targetMailboxID,
					initialRequestedName,
					nowText,
				)
			}
			rebindClientSessionAttachmentsInState(state, sessionID, previousClientID, effectiveClientID)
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
			nowText,
		)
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
