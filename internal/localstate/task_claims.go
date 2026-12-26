package localstate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// expiredTaskClaimGrace keeps a record past its recorded expiry. The hub may
// have extended the lease by up to the maximum claim TTL in a renewal whose
// response never arrived, so the recorded expiry can understate the real one.
// The remainder tolerates clock differences between this machine and the hub.
const expiredTaskClaimGrace = 2 * protocol.MaximumTaskClaimTTLSeconds * time.Second

// TaskClaimRecord is the fencing pair of a pull-task claim that an
// `orchestra mcp` bridge holds on behalf of its agent.
type TaskClaimRecord struct {
	Hub       string `json:"hub"`
	Epoch     int64  `json:"epoch"`
	Token     string `json:"token"`
	RenewedAt string `json:"renewedAt,omitempty"`
	ExpiresAt string `json:"expiresAt,omitempty"`
}

var errMalformedTaskClaimRecords = errors.New("decode task claim records")

type taskClaimRecordsDocument struct {
	Workspace string                     `json:"workspace"`
	Claims    map[string]TaskClaimRecord `json:"claims"`
}

// TaskClaimRecordsDirForConnectionFile derives the directory for held task
// claims alongside connectionFilePath so isolated data roots never collide.
func TaskClaimRecordsDirForConnectionFile(connectionFilePath string) string {
	if IsDisabledConnectionFilePath(connectionFilePath) {
		return ""
	}
	return filepath.Join(filepath.Dir(strings.TrimSpace(connectionFilePath)), "task-claims")
}

// TaskClaimRecordsPath returns the record file for one workspace. Claims are
// kept per workspace so a restarted bridge recovers its own agent's claims
// without sharing them with agents working in other checkouts.
func TaskClaimRecordsPath(recordsDirectory string, workspaceDirectory string) string {
	trimmedDirectory := strings.TrimSpace(recordsDirectory)
	trimmedWorkspace := strings.TrimSpace(workspaceDirectory)
	if trimmedDirectory == "" || trimmedWorkspace == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(filepath.Clean(trimmedWorkspace)))
	return filepath.Join(trimmedDirectory, hex.EncodeToString(digest[:16])+".json")
}

// ReadTaskClaimRecords returns the unexpired records in recordsPath. A missing
// file yields no records.
func ReadTaskClaimRecords(recordsPath string) (map[string]TaskClaimRecord, error) {
	if recordsPath == "" {
		return nil, nil
	}
	content, err := os.ReadFile(recordsPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var document taskClaimRecordsDocument
	if err := json.Unmarshal(content, &document); err != nil {
		return nil, fmt.Errorf("%w: %w", errMalformedTaskClaimRecords, err)
	}
	now := time.Now()
	for taskID, record := range document.Claims {
		if taskClaimRecordExpired(record, now) {
			delete(document.Claims, taskID)
		}
	}
	return document.Claims, nil
}

// UpdateTaskClaimRecords applies mutate to the current records and atomically
// writes the result as a 0600 file, removing the file once no records remain.
// The whole read-modify-write runs under an interprocess lock so bridges
// sharing a workspace keep each other's records.
func UpdateTaskClaimRecords(recordsPath string, workspaceDirectory string, mutate func(records map[string]TaskClaimRecord)) error {
	if recordsPath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(recordsPath), 0o700); err != nil {
		return err
	}
	// The lock file is left in place: removing it would let two processes hold
	// locks on different inodes for the same path.
	lock, err := os.OpenFile(recordsPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		_ = lock.Close()
	}()
	if err := lockFileExclusively(lock); err != nil {
		return err
	}
	defer func() {
		_ = unlockFile(lock)
	}()
	// A malformed file holds nothing recoverable and is replaced. Any other
	// read failure leaves the file alone so the claims in it are not lost.
	records, err := ReadTaskClaimRecords(recordsPath)
	if err != nil && !errors.Is(err, errMalformedTaskClaimRecords) {
		return err
	}
	if records == nil {
		records = map[string]TaskClaimRecord{}
	}
	mutate(records)
	if len(records) == 0 {
		removeErr := os.Remove(recordsPath)
		if errors.Is(removeErr, os.ErrNotExist) {
			return nil
		}
		return removeErr
	}
	encodedBytes, err := json.MarshalIndent(taskClaimRecordsDocument{
		Workspace: filepath.Clean(strings.TrimSpace(workspaceDirectory)),
		Claims:    records,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode task claim records: %w", err)
	}
	return writePrivateFileAtomically(recordsPath, append(encodedBytes, '\n'))
}

func taskClaimRecordExpired(record TaskClaimRecord, now time.Time) bool {
	expiresAt, err := time.Parse(time.RFC3339Nano, record.ExpiresAt)
	if err != nil {
		return false
	}
	return now.After(expiresAt.Add(expiredTaskClaimGrace))
}
