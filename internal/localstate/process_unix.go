//go:build !windows

package localstate

import (
	"errors"
	"syscall"
)

// IsProcessAlive reports whether a process with the given identifier currently exists.
func IsProcessAlive(processID int) bool {
	if processID <= 0 {
		return false
	}
	err := syscall.Kill(processID, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
