package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func sentSequences(t *testing.T, opened *Store) map[string]int64 {
	t.Helper()
	sequences := map[string]int64{}
	require.NoError(t, opened.Read(func(state *State) error {
		for id, message := range state.MailMessages {
			sequences[id] = message.SentSequence
		}
		return nil
	}))
	return sequences
}

func putMail(t *testing.T, opened *Store, messages ...protocol.MailMessage) {
	t.Helper()
	_, err := opened.Mutate(func(state *State, _ *Mutation) error {
		for _, message := range messages {
			state.MailMessages[message.ID] = message
		}
		return nil
	})
	require.NoError(t, err)
}

func TestStoreBackfillsSentSequencesOnce(t *testing.T) {
	dataDirectory := t.TempDir()
	opened, err := Open(dataDirectory)
	require.NoError(t, err)
	putMail(t, opened,
		protocol.MailMessage{ID: "later", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:30:05.12Z"},
		protocol.MailMessage{ID: "earlier", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:30:05.1Z"},
		protocol.MailMessage{ID: "same-time-b", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:31:00Z"},
		protocol.MailMessage{ID: "same-time-a", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:31:00Z"},
		protocol.MailMessage{ID: "unreadable-time", FromMailboxID: "alice", CreatedAt: "yesterday"},
		protocol.MailMessage{ID: "other-sender", FromMailboxID: "bob", CreatedAt: "2026-12-21T16:32:00Z"},
		protocol.MailMessage{ID: "no-sender", CreatedAt: "2026-12-21T16:32:00Z"},
	)
	require.NoError(t, opened.Close())

	expected := map[string]int64{
		"unreadable-time": 1, "earlier": 2, "later": 3, "same-time-a": 4, "same-time-b": 5,
		"other-sender": 1, "no-sender": 0,
	}
	for range 2 {
		opened, err = Open(dataDirectory)
		require.NoError(t, err)
		require.Equal(t, expected, sentSequences(t, opened))
		require.NoError(t, opened.Close())
	}
}

func TestStoreBackfillKeepsAssignedSentSequences(t *testing.T) {
	dataDirectory := t.TempDir()
	opened, err := Open(dataDirectory)
	require.NoError(t, err)
	putMail(t, opened,
		protocol.MailMessage{ID: "numbered", FromMailboxID: "alice", SentSequence: 7, CreatedAt: "2026-12-21T16:30:00Z"},
		protocol.MailMessage{ID: "written-by-older-hub", FromMailboxID: "alice", CreatedAt: "2026-12-20T00:00:00Z"},
	)
	require.NoError(t, opened.Close())

	opened, err = Open(dataDirectory)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"numbered": 7, "written-by-older-hub": 8}, sentSequences(t, opened))

	// A later write must compare against the backfilled records, not the
	// payloads read before the backfill.
	putMail(t, opened, protocol.MailMessage{ID: "new", FromMailboxID: "alice", SentSequence: 9})
	require.NoError(t, opened.Close())
	opened, err = Open(dataDirectory)
	require.NoError(t, err)
	defer opened.Close()
	require.Equal(t, map[string]int64{"numbered": 7, "written-by-older-hub": 8, "new": 9}, sentSequences(t, opened))
}

func TestStoreFailsToOpenWhenTheSentSequenceBackfillCannotBeSaved(t *testing.T) {
	dataDirectory := t.TempDir()
	opened, err := Open(dataDirectory)
	require.NoError(t, err)
	putMail(t, opened,
		protocol.MailMessage{ID: "first", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:30:00Z"},
		protocol.MailMessage{ID: "second", FromMailboxID: "alice", CreatedAt: "2026-12-21T16:31:00Z"},
	)
	_, err = opened.database.ExecContext(t.Context(), `CREATE TRIGGER reject_second BEFORE UPDATE ON kv_records
WHEN NEW.record_id = 'second' BEGIN SELECT RAISE(ABORT, 'disk is unhappy'); END`)
	require.NoError(t, err)
	require.NoError(t, opened.Close())

	_, err = Open(dataDirectory)
	require.ErrorContains(t, err, "sent sequence")
}
