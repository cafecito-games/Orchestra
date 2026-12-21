package service

import (
	"context"
	"fmt"
)

// UnsupportedManager fails closed on operating systems without user service
// management support.
type UnsupportedManager struct {
	platform string
}

// NewUnsupportedManager returns a Manager that always fails closed with an
// error naming platform.
func NewUnsupportedManager(platform string) *UnsupportedManager {
	if platform == "" {
		platform = "unknown"
	}
	return &UnsupportedManager{platform: platform}
}

func (manager *UnsupportedManager) err() error {
	return fmt.Errorf("%w: %s (supported platforms: linux, darwin)", ErrUnsupportedPlatform, manager.platform)
}

func (manager *UnsupportedManager) Name() string {
	return "unsupported"
}

func (manager *UnsupportedManager) UnitPath() (string, error) {
	return "", manager.err()
}

func (manager *UnsupportedManager) Render(_ Spec) ([]byte, error) {
	return nil, manager.err()
}

func (manager *UnsupportedManager) Install(_ context.Context, _ Spec) (InstallResult, error) {
	return InstallResult{}, manager.err()
}

func (manager *UnsupportedManager) Uninstall(_ context.Context) (UninstallResult, error) {
	return UninstallResult{}, manager.err()
}

func (manager *UnsupportedManager) Status(_ context.Context) (Status, error) {
	return Status{}, manager.err()
}
