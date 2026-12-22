// Package subscriptions resolves the local contract watches shared by the
// stdio bridge and the offline subscriptions commands.
package subscriptions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

const (
	sharedFile = ".orchestra/subscriptions.yaml"
	localFile  = ".orchestra/subscriptions.local.yaml"
	LegacyFile = ".orchestra-subscriptions.json"
	MaxBytes   = 32 * 1024
)

// Entry keeps the name and source information local. IDs on the wire are
// reserved for temporary watches created by watch_contract.
type Entry struct {
	Name    string   `json:"name"`
	Sources []string `json:"sources"`
	protocol.ContractWatch
}

type rule struct {
	Entry
	disabled bool
}

// Load applies the home, worktree and personal worktree layers, in that order.
// Invalid overrides must not silently reactivate or broaden inherited watches.
func Load(ctx context.Context, home, directory string) ([]Entry, error) {
	rules := make(map[string]rule)
	if home != "" {
		if _, err := loadYAML(rules, home, sharedFile, "~/"+sharedFile); err != nil {
			return nil, err
		}
	}
	root, err := worktree(ctx, directory)
	if err != nil {
		return nil, err
	}
	if root != "" {
		found, err := loadYAML(rules, root, sharedFile, sharedFile)
		if err != nil {
			return nil, err
		}
		if !found {
			if err := loadLegacy(rules, root); err != nil {
				return nil, fmt.Errorf("%s: %w", LegacyFile, err)
			}
		}
		if _, err := loadYAML(rules, root, localFile, localFile); err != nil {
			return nil, err
		}
	}
	entries := make([]Entry, 0, len(rules))
	for _, name := range slices.Sorted(maps.Keys(rules)) {
		r := rules[name]
		if !r.disabled {
			entries = append(entries, r.Entry)
		}
	}
	if len(entries) > protocol.MaxContractWatches {
		return nil, fmt.Errorf("merged subscriptions exceed the limit of %d active watches", protocol.MaxContractWatches)
	}
	return entries, nil
}

func worktree(ctx context.Context, directory string) (string, error) {
	if directory == "" {
		return "", nil
	}
	git, err := workspace.FindGit()
	if err != nil {
		return "", errors.New("cannot check repository subscription overrides without Git on PATH")
	}
	raw, err := git.RunWithTimeout(ctx, 5*time.Second, directory, "rev-parse", "--show-toplevel")
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		// workspace.Git forces LC_ALL=C. Only a normal lack of a worktree
		// allows global defaults without checking for local overrides.
		if failure, ok := errors.AsType[*workspace.GitError](err); ok && failure.Kind == workspace.GitErrorExit &&
			(strings.HasPrefix(failure.Stderr, "fatal: not a git repository (") ||
				failure.Stderr == "fatal: this operation must be run in a work tree") {
			return "", nil
		}
		return "", errors.New("cannot discover Git worktree for subscription overrides")
	}
	root, err := filepath.EvalSymlinks(strings.TrimSuffix(string(raw), "\n"))
	if err != nil {
		return "", errors.New("cannot resolve Git worktree")
	}
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return "", errors.New("cannot resolve workspace")
	}
	canonical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return "", errors.New("cannot resolve workspace")
	}
	relative, err := filepath.Rel(root, canonical)
	if err != nil || !filepath.IsLocal(relative) {
		return "", errors.New("workspace is outside checkout")
	}
	return root, nil
}

// A missing layer is optional. Never follow a repository symlink to a file
// outside the checkout, or allow a config file to select additional paths.
func readFile(directory, name string) ([]byte, error) {
	if !filepath.IsAbs(directory) {
		return nil, errors.New("expected an absolute directory")
	}
	root, err := os.OpenRoot(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("cannot open configuration directory")
	}
	defer root.Close()
	if parent := filepath.Dir(name); parent != "." {
		info, err := root.Lstat(parent)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		if err != nil || !info.IsDir() {
			return nil, errors.New("expected a non-symlink .orchestra directory")
		}
	}
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > MaxBytes {
		return nil, errors.New("expected a regular subscription file of at most 32 KiB")
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, errors.New("cannot open subscription file")
	}
	defer file.Close()
	if current, statErr := file.Stat(); statErr != nil || !os.SameFile(info, current) {
		return nil, errors.New("subscription file changed during open")
	}
	data, err := io.ReadAll(io.LimitReader(file, MaxBytes+1))
	if err != nil || len(data) > MaxBytes {
		return nil, errors.New("cannot read subscriptions within 32 KiB")
	}
	return data, nil
}

func loadLegacy(rules map[string]rule, root string) error {
	data, err := readFile(root, LegacyFile)
	if err != nil || data == nil {
		return err
	}
	var config struct {
		Subscriptions []protocol.ContractWatch `json:"subscriptions"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&config) != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) || config.Subscriptions == nil {
		return errors.New("invalid subscription JSON")
	}
	if err := protocol.ValidateContractWatches(config.Subscriptions); err != nil {
		return err
	}
	for i, watch := range config.Subscriptions {
		if watch.ID != "" {
			return errors.New("repository subscriptions cannot define temporary IDs")
		}
		name := fmt.Sprintf("legacy-%d", i+1)
		if _, exists := rules[name]; exists {
			return fmt.Errorf("global name %s conflicts with a legacy subscription", name)
		}
		rules[name] = rule{Entry: Entry{Name: name, Sources: []string{LegacyFile}, ContractWatch: watch}}
	}
	return nil
}
