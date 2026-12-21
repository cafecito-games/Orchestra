//go:build !linux && !darwin

package service

import "runtime"

func newPlatformManager(_ Options) Manager {
	return NewUnsupportedManager(runtime.GOOS)
}
