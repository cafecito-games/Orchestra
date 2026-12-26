//go:build !unix

package localstate

import "os"

// Without advisory file locks, concurrent writers fall back to atomic
// replacement alone: the file stays well formed, but two simultaneous updates
// can lose one of them.
func lockFileExclusively(*os.File) error { return nil }

func unlockFile(*os.File) error { return nil }
