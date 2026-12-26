package localstate

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTaskClaimRecordsPath(t *testing.T) {
	assert.Empty(t, TaskClaimRecordsPath("", "/work/editor"))
	assert.Empty(t, TaskClaimRecordsPath("/state/task-claims", " "))
	assert.Empty(t, TaskClaimRecordsDirForConnectionFile("off"))
	assert.Equal(t, filepath.Join("/state", "task-claims"), TaskClaimRecordsDirForConnectionFile("/state/connection.json"))

	editorPath := TaskClaimRecordsPath("/state/task-claims", "/work/editor")
	assert.Equal(t, editorPath, TaskClaimRecordsPath("/state/task-claims", "/work/editor/"))
	assert.NotEqual(t, editorPath, TaskClaimRecordsPath("/state/task-claims", "/work/engine"))
}

func TestUpdateTaskClaimRecords_PersistsPrivatelyAndDropsExpired(t *testing.T) {
	recordsPath := TaskClaimRecordsPath(filepath.Join(t.TempDir(), "task-claims"), "/work/editor")
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)

	require.NoError(t, UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
		records["task-live"] = TaskClaimRecord{Epoch: 2, Token: "live", ExpiresAt: future}
		records["task-stale"] = TaskClaimRecord{Epoch: 1, Token: "stale", ExpiresAt: past}
	}))

	if runtime.GOOS != "windows" {
		information, err := os.Stat(recordsPath)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), information.Mode().Perm())
	}
	records, err := ReadTaskClaimRecords(recordsPath)
	require.NoError(t, err)
	assert.Equal(t, map[string]TaskClaimRecord{"task-live": {Epoch: 2, Token: "live", ExpiresAt: future}}, records)

	require.NoError(t, UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
		delete(records, "task-live")
	}))
	assert.NoFileExists(t, recordsPath)

	records, err = ReadTaskClaimRecords(recordsPath)
	require.NoError(t, err)
	assert.Empty(t, records)
}

func TestUpdateTaskClaimRecords_ConcurrentWritersKeepEveryRecord(t *testing.T) {
	recordsPath := TaskClaimRecordsPath(filepath.Join(t.TempDir(), "task-claims"), "/work/editor")
	const writerCount = 24

	var writers sync.WaitGroup
	for writerIndex := range writerCount {
		writers.Go(func() {
			taskID := fmt.Sprintf("task-%d", writerIndex)
			assert.NoError(t, UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
				records[taskID] = TaskClaimRecord{Hub: "https://hub.example", Epoch: 1, Token: taskID}
			}))
		})
	}
	writers.Wait()

	records, err := ReadTaskClaimRecords(recordsPath)
	require.NoError(t, err)
	assert.Len(t, records, writerCount)
}

func TestUpdateTaskClaimRecords_ReadFailureHandling(t *testing.T) {
	t.Run("an unreadable records path keeps what is there", func(t *testing.T) {
		recordsPath := filepath.Join(t.TempDir(), "records.json")
		require.NoError(t, os.Mkdir(recordsPath, 0o700))

		err := UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
			delete(records, "task-1")
		})

		require.Error(t, err)
		assert.DirExists(t, recordsPath)
	})

	t.Run("a malformed file is replaced", func(t *testing.T) {
		recordsPath := filepath.Join(t.TempDir(), "records.json")
		require.NoError(t, os.WriteFile(recordsPath, []byte("{not json"), 0o600))

		require.NoError(t, UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
			records["task-1"] = TaskClaimRecord{Hub: "https://hub.example", Epoch: 1, Token: "token"}
		}))

		records, err := ReadTaskClaimRecords(recordsPath)
		require.NoError(t, err)
		assert.Contains(t, records, "task-1")
	})
}

func TestReadTaskClaimRecords_KeepsRecordThroughUnacknowledgedRenewalWindow(t *testing.T) {
	recordsPath := TaskClaimRecordsPath(filepath.Join(t.TempDir(), "task-claims"), "/work/editor")
	recentlyExpired := time.Now().Add(-6 * time.Minute).UTC().Format(time.RFC3339Nano)
	require.NoError(t, UpdateTaskClaimRecords(recordsPath, "/work/editor", func(records map[string]TaskClaimRecord) {
		records["task-1"] = TaskClaimRecord{Hub: "https://hub.example", Epoch: 1, Token: "token", ExpiresAt: recentlyExpired}
	}))

	records, err := ReadTaskClaimRecords(recordsPath)
	require.NoError(t, err)
	assert.Contains(t, records, "task-1")
}
