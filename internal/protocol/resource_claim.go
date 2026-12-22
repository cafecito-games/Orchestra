package protocol

// ResourceClaim is a cooperative reservation. ID identifies one acquisition,
// so a stale release cannot cancel a later claim by the same mailbox.
type ResourceClaim struct {
	ID         string `json:"id"`
	Repository string `json:"repository"`
	Resource   string `json:"resource"`
	MailboxID  string `json:"mailboxId"`
	ClaimedAt  string `json:"claimedAt"`
	ExpiresAt  string `json:"expiresAt"`

	// These fields remain internal to the hub. A release preserves the original
	// acquisition receipt until it can no longer be replayed.
	OwnerKey      string `json:"ownerKey"`
	InitialExpiry string `json:"initialExpiry"`
	Released      bool   `json:"released,omitempty"`
}
