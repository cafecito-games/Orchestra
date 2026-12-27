package store

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// assignMissingSentSequences numbers mail stored without a SentSequence, after
// the sender's highest existing one, and returns the messages it changed.
// Assigned numbers never change, because readers hold them as cursors.
func (state *State) assignMissingSentSequences() []protocol.MailMessage {
	type unnumberedMessage struct {
		message   protocol.MailMessage
		createdAt time.Time
	}
	highest := map[string]int64{}
	var unnumbered []unnumberedMessage
	for _, message := range state.MailMessages {
		highest[message.FromMailboxID] = max(highest[message.FromMailboxID], message.SentSequence)
		if message.SentSequence == 0 && message.FromMailboxID != "" {
			// An unreadable time stays zero and sorts first. Comparing the text
			// would misorder times, which are stored without trailing zeros.
			createdAt, _ := time.Parse(time.RFC3339Nano, message.CreatedAt)
			unnumbered = append(unnumbered, unnumberedMessage{message: message, createdAt: createdAt})
		}
	}
	slices.SortFunc(unnumbered, func(left, right unnumberedMessage) int {
		return cmp.Or(left.createdAt.Compare(right.createdAt), cmp.Compare(left.message.ID, right.message.ID))
	})

	changed := make([]protocol.MailMessage, 0, len(unnumbered))
	for _, entry := range unnumbered {
		message := entry.message
		highest[message.FromMailboxID]++
		message.SentSequence = highest[message.FromMailboxID]
		state.MailMessages[message.ID] = message
		changed = append(changed, message)
	}
	return changed
}

// backfillSentSequences saves the numbers assigned to older mail in one
// transaction and keeps serialized in step with the saved records.
func (store *Store) backfillSentSequences(loaded *State, serialized map[string]map[string]string) error {
	changed := loaded.assignMissingSentSequences()
	if len(changed) == 0 {
		return nil
	}
	operationContext := context.Background()
	transaction, err := store.database.BeginTx(operationContext, nil)
	if err != nil {
		return fmt.Errorf("begin sent sequence backfill: %w", err)
	}
	defer func() {
		_ = transaction.Rollback()
	}()
	statement, err := transaction.PrepareContext(operationContext, `UPDATE kv_records SET payload_json = ? WHERE collection = ? AND record_id = ?`)
	if err != nil {
		return fmt.Errorf("prepare sent sequence backfill: %w", err)
	}
	defer statement.Close()
	for _, message := range changed {
		payload, err := json.Marshal(message)
		if err != nil {
			return fmt.Errorf("encode sent sequence of %s: %w", message.ID, err)
		}
		if _, err := statement.ExecContext(operationContext, string(payload), collectionMailMessages, message.ID); err != nil {
			return fmt.Errorf("backfill sent sequence of %s: %w", message.ID, err)
		}
		serialized[collectionMailMessages][message.ID] = string(payload)
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("commit sent sequence backfill: %w", err)
	}
	return nil
}
