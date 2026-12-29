package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	ConversationIDPattern        = "^conv-[0-9a-f]{16}$"
	HarnessSessionClientIDPrefix = "mcp-client-hs-"
	harnessSessionDomainTag      = "orchestra-harness-session"
	harnessSessionMaximumBytes   = 256
	MailHandleMaximumBytes       = 64
	MailHostMaximumBytes         = 64
	MailAddressMaximumBytes      = MailHandleMaximumBytes + 1 + MailHostMaximumBytes
	MailSubjectMaximumBytes      = 512
	MailboxSummaryMaximumBytes   = 280
	MaximumMailboxStatusChannels = 16
	DefaultMailReadLimit         = 50
	MaximumMailReadLimit         = 200
)

type DeliveryMode string

const (
	DeliveryModeToolHook      DeliveryMode = "tool_hook"
	DeliveryModeChannel       DeliveryMode = "channel"
	DeliveryModeOrchestraCall DeliveryMode = "orchestra_call"
	DeliveryModeOffline       DeliveryMode = "offline"
	DeliveryModeWakeTask      DeliveryMode = "wake_task"
	DeliveryModeNotRequested  DeliveryMode = "not_requested"
)

const (
	HintViaToolHook   = "tool_hook"
	HintViaToolResult = "tool_result"
)

// SenderDeliveryHint tells a sender when the recipient will actually see mail
// sent with mode. Only a wake task starts an idle recipient, so every other
// requested mode carries a hint.
func SenderDeliveryHint(mode DeliveryMode) string {
	switch mode {
	case DeliveryModeToolHook:
		return "The recipient sees this mail after its next tool call. An idle session is not woken unless it follows its inbox (`orchestra mail watch`); follow up in the lobby if it is urgent."
	case DeliveryModeChannel:
		return "Channel delivery to the recipient is unconfirmed. An idle session may not see this mail until its next Orchestra call unless it follows its inbox (`orchestra mail watch`); follow up in the lobby if it is urgent."
	case DeliveryModeOrchestraCall:
		return "The recipient sees this mail on its next Orchestra tool call. An idle session is not woken unless it follows its inbox (`orchestra mail watch`); follow up in the lobby if it is urgent."
	case DeliveryModeOffline:
		return "The recipient has no live session. The mail waits unread in its inbox."
	default:
		return ""
	}
}

// FormatDeliveryMode returns a human-readable label for a delivery mode.
// Channel delivery is always labeled as unconfirmed.
func FormatDeliveryMode(mode DeliveryMode) string {
	switch mode {
	case DeliveryModeChannel:
		return string(mode) + " (unconfirmed)"
	case "":
		return "unknown"
	default:
		return string(mode)
	}
}

var (
	MailboxKinds    = []string{"mcp-session", "instance", "operator"}
	MailboxStatuses = []string{"online", "idle", "busy", "offline", "released"}

	mailComponentPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]{0,62}[a-z0-9])?$`)
)

type AgentMailbox struct {
	LobbyHidden             bool              `json:"lobbyHidden,omitempty"`
	ID                      string            `json:"id"`
	Address                 string            `json:"address"`
	Handle                  string            `json:"handle"`
	Host                    string            `json:"host"`
	Aliases                 []string          `json:"aliases,omitempty"`
	CustomHandle            bool              `json:"customHandle,omitempty"`
	Kind                    string            `json:"kind"`
	Status                  string            `json:"status"`
	Harness                 string            `json:"harness,omitempty"`
	Workspace               string            `json:"workspace,omitempty"`
	Summary                 string            `json:"summary,omitempty"`
	Repository              string            `json:"repository,omitempty"`
	Branch                  string            `json:"branch,omitempty"`
	Channels                []string          `json:"channels,omitempty"`
	LobbyJoinedAt           string            `json:"lobbyJoinedAt,omitempty"`
	LobbyOfflineAt          string            `json:"lobbyOfflineAt,omitempty"`
	LobbyReadSequence       int64             `json:"lobbyReadSequence,omitempty"`
	LobbyUnreadCount        *int              `json:"lobbyUnreadCount,omitempty"`
	LobbyUnreadMentionCount *int              `json:"lobbyUnreadMentionCount,omitempty"`
	PushCapable             bool              `json:"pushCapable,omitempty"`
	CheckpointHook          bool              `json:"checkpointHook,omitempty"`
	ClientID                string            `json:"clientId,omitempty"`
	SessionID               string            `json:"sessionId,omitempty"`
	PrincipalKind           string            `json:"principalKind,omitempty"`
	PrincipalID             string            `json:"principalId,omitempty"`
	VerifiedNode            string            `json:"verifiedNode,omitempty"`
	GrantID                 string            `json:"grantId,omitempty"`
	OwnerScope              *AccessGrantScope `json:"ownerScope,omitempty"`
	InstanceID              string            `json:"instanceId,omitempty"`
	NodeID                  string            `json:"nodeId,omitempty"`
	ThreadID                string            `json:"threadId,omitempty"`
	UnreadCount             int               `json:"unreadCount"`
	CreatedAt               string            `json:"createdAt"`
	UpdatedAt               string            `json:"updatedAt"`
	LastSeenAt              string            `json:"lastSeenAt"`
}

type MailMessage struct {
	ConversationID string `json:"conversationId,omitempty"`
	ID             string `json:"id"`
	Sequence       int64  `json:"sequence"`
	// SentSequence counts the messages a mailbox has sent, starting at 1.
	// Sequence is per recipient, so it cannot order a sent folder.
	SentSequence    int64             `json:"sentSequence,omitempty"`
	SourceKey       string            `json:"sourceKey"`
	IdempotencyKey  string            `json:"idempotencyKey"`
	Digest          string            `json:"digest"`
	FromMailboxID   string            `json:"fromMailboxId,omitempty"`
	FromAddress     string            `json:"from"`
	PrincipalKind   string            `json:"principalKind,omitempty"`
	PrincipalID     string            `json:"principalId,omitempty"`
	VerifiedNode    string            `json:"verifiedNode,omitempty"`
	ToMailboxID     string            `json:"toMailboxId"`
	ToAddress       string            `json:"to"`
	ReplyToID       string            `json:"replyToId,omitempty"`
	Subject         string            `json:"subject,omitempty"`
	Body            string            `json:"body"`
	Blocks          []StructuredBlock `json:"blocks,omitempty"`
	ArtifactIDs     []string          `json:"artifactIds,omitempty"`
	WakeRequested   bool              `json:"wakeRequested"`
	WakeDispatched  bool              `json:"wakeDispatched,omitempty"`
	WakeTaskID      string            `json:"wakeTaskId,omitempty"`
	DeliveryMode    DeliveryMode      `json:"deliveryMode,omitempty"`
	Read            bool              `json:"read"`
	ReadAt          string            `json:"readAt,omitempty"`
	PushAttemptedAt string            `json:"pushAttemptedAt,omitempty"`
	HintedAt        string            `json:"hintedAt,omitempty"`
	HintedVia       string            `json:"hintedVia,omitempty"`
	CreatedAt       string            `json:"createdAt"`
}

// UnmarshalJSON accepts the legacy deliveredPushAt key, which recorded the same
// unconfirmed push attempt under a name that implied confirmed delivery.
func (message *MailMessage) UnmarshalJSON(data []byte) error {
	type plainMailMessage MailMessage
	decoded := struct {
		*plainMailMessage
		LegacyPushAttemptedAt string `json:"deliveredPushAt,omitempty"`
	}{plainMailMessage: (*plainMailMessage)(message)}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if message.PushAttemptedAt == "" {
		message.PushAttemptedAt = decoded.LegacyPushAttemptedAt
	}
	return nil
}

type MailReceipt struct {
	ID             string `json:"id"`
	SourceKey      string `json:"sourceKey"`
	IdempotencyKey string `json:"idempotencyKey"`
	Digest         string `json:"digest"`
	MessageID      string `json:"messageId"`
	CreatedAt      string `json:"createdAt"`
}

type ClientMailRegistration struct {
	RequestedName  string `json:"requestedName,omitempty"`
	Host           string `json:"host,omitempty"`
	Harness        string `json:"harness,omitempty"`
	Workspace      string `json:"workspace,omitempty"`
	Repository     string `json:"repository,omitempty"`
	Branch         string `json:"branch,omitempty"`
	Observer       bool   `json:"observer,omitempty"`
	PushCapable    bool   `json:"pushCapable,omitempty"`
	CheckpointHook bool   `json:"checkpointHook,omitempty"`
	ProcessID      int    `json:"processId,omitempty"`
}

// IsLobbyMemberMailbox reports whether mailbox participates as a lobby member.
// Interactive MCP sessions and resident instances are lobby members; operator mailboxes are not.
func IsLobbyMemberMailbox(mailbox AgentMailbox) bool {
	return mailbox.Kind == "mcp-session" || mailbox.Kind == "instance"
}

type MailNotification struct {
	MailboxAddress string      `json:"mailboxAddress"`
	Message        MailMessage `json:"message"`
	OccurredAt     string      `json:"occurredAt"`
}

func NormalizeMailHandle(raw string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" || len(normalized) > MailHandleMaximumBytes || LooksSecretLike(normalized) {
		return "", false
	}
	if !mailComponentPattern.MatchString(normalized) {
		return "", false
	}
	return normalized, true
}

func NormalizeMailHost(raw string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" || len(normalized) > MailHostMaximumBytes || LooksSecretLike(normalized) {
		return "", false
	}
	if !mailComponentPattern.MatchString(normalized) {
		return "", false
	}
	return normalized, true
}

// NormalizeHostnameSlug derives a clean mail host component from an OS hostname or node name.
func NormalizeHostnameSlug(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if firstSegment, _, hasDot := strings.Cut(trimmed, "."); hasDot && firstSegment != "" {
		trimmed = firstSegment
	}
	slug := sanitizeMailSlug(trimmed, MailHostMaximumBytes)
	if normalized, ok := NormalizeMailHost(slug); ok {
		return normalized
	}
	return "local"
}

// NormalizeHarnessMailSlug maps known harness and MCP client names to concise handle prefixes.
func NormalizeHarnessMailSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case strings.Contains(lower, "claude"):
		return "claude"
	case strings.Contains(lower, "codex"):
		return "codex"
	case strings.Contains(lower, "opencode"):
		return "opencode"
	case strings.Contains(lower, "antigravity") || lower == "agy":
		return "antigravity"
	case strings.Contains(lower, "cursor"):
		return "cursor"
	case strings.Contains(lower, "gemini"):
		return "gemini"
	}
	slug := sanitizeMailSlug(lower, 24)
	if slug == "" || slug == "orchestra" || slug == "mcp" ||
		strings.HasPrefix(slug, "mcp-client") || strings.HasPrefix(slug, "mcp-session") ||
		strings.HasPrefix(slug, "client-") || strings.HasPrefix(slug, "osess-") {
		return "agent"
	}
	return slug
}

// SanitizeMailHandle converts free-form purpose or node labels into a valid mail handle when possible.
func SanitizeMailHandle(raw string) (string, bool) {
	slug := sanitizeMailSlug(strings.ToLower(strings.TrimSpace(raw)), MailHandleMaximumBytes)
	return NormalizeMailHandle(slug)
}

func FormatMailAddress(handle, host string) (string, error) {
	normalizedHandle, handleOK := NormalizeMailHandle(handle)
	if !handleOK {
		return "", fmt.Errorf("invalid mail handle %q", handle)
	}
	normalizedHost, hostOK := NormalizeMailHost(host)
	if !hostOK {
		return "", fmt.Errorf("invalid mail host %q", host)
	}
	return normalizedHandle + "@" + normalizedHost, nil
}

func ParseMailAddress(raw string) (handle string, host string, address string, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > MailAddressMaximumBytes {
		return "", "", "", false
	}
	left, right, hasAt := strings.Cut(trimmed, "@")
	if !hasAt || strings.Contains(right, "@") {
		return "", "", "", false
	}
	normalizedHandle, handleOK := NormalizeMailHandle(left)
	normalizedHost, hostOK := NormalizeMailHost(right)
	if !handleOK || !hostOK {
		return "", "", "", false
	}
	return normalizedHandle, normalizedHost, normalizedHandle + "@" + normalizedHost, true
}

// NormalizeRenameTarget accepts either a bare handle ("auth-api") or a full address ("auth-api@fabrica")
// and returns the validated handle, host, and canonical address.
func NormalizeRenameTarget(raw string, defaultHost string) (string, string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", "", errors.New("mail name must not be empty")
	}
	if strings.Contains(trimmed, "@") {
		parsedHandle, parsedHost, parsedAddress, ok := ParseMailAddress(trimmed)
		if !ok {
			return "", "", "", fmt.Errorf("invalid mail address %q", raw)
		}
		return parsedHandle, parsedHost, parsedAddress, nil
	}
	normalizedHandle, handleOK := NormalizeMailHandle(trimmed)
	if !handleOK {
		return "", "", "", fmt.Errorf("invalid mail name %q: use letters, numbers, '.', '_', or '-'", raw)
	}
	normalizedHost, hostOK := NormalizeMailHost(defaultHost)
	if !hostOK {
		normalizedHost = NormalizeHostnameSlug(defaultHost)
	}
	return normalizedHandle, normalizedHost, normalizedHandle + "@" + normalizedHost, nil
}

// SanitizeHarnessSessionID validates a raw harness session, thread, or
// conversation identifier before deriving a client ID from it. Unexpanded hook
// placeholders and control characters are rejected.
func SanitizeHarnessSessionID(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > harnessSessionMaximumBytes || !utf8.ValidString(trimmed) {
		return "", false
	}
	if strings.Contains(trimmed, "${") {
		return "", false
	}
	for _, character := range trimmed {
		if character < 0x20 || character == 0x7f {
			return "", false
		}
	}
	return trimmed, true
}

// DeriveHarnessSessionClientID hashes a harness session identifier into an
// opaque, domain-separated client ID so the raw harness identifier is never
// sent to the hub.
func DeriveHarnessSessionClientID(harness string, rawSessionID string) (string, bool) {
	normalizedHarness := NormalizeHarnessMailSlug(harness)
	if normalizedHarness == "" || normalizedHarness == "agent" {
		return "", false
	}
	sanitizedSessionID, ok := SanitizeHarnessSessionID(rawSessionID)
	if !ok {
		return "", false
	}
	sum := sha256.Sum256([]byte(harnessSessionDomainTag + "\x00" + normalizedHarness + "\x00" + sanitizedSessionID))
	return HarnessSessionClientIDPrefix + hex.EncodeToString(sum[:]), true
}

// IsHarnessSessionClientID reports whether value is a SHA-256 client ID
// derived from a single harness session via DeriveHarnessSessionClientID.
func IsHarnessSessionClientID(value string) bool {
	suffix, hasPrefix := strings.CutPrefix(value, HarnessSessionClientIDPrefix)
	if !hasPrefix || len(suffix) != sha256.Size*2 {
		return false
	}
	for index := range len(suffix) {
		character := suffix[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func sanitizeMailSlug(raw string, maximumBytes int) string {
	var builder strings.Builder
	previousHyphen := false
	for _, character := range raw {
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') {
			if builder.Len() >= maximumBytes {
				break
			}
			builder.WriteRune(character)
			previousHyphen = false
			continue
		}
		if character == '-' || character == '_' || character == '.' || character == ' ' {
			if builder.Len() == 0 || previousHyphen || builder.Len()+1 >= maximumBytes {
				continue
			}
			if character == ' ' {
				character = '-'
			}
			builder.WriteRune(character)
			previousHyphen = true
		}
	}
	return strings.Trim(builder.String(), "-_.")
}
