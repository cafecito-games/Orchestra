package protocol

import (
	"errors"
	"io/fs"
	"slices"
	"strings"
)

const (
	MaxContractWatches = 32
	MaxContractPaths   = 32
	MaxContractNotices = 16
)

// ContractWatch is repository configuration when ID is empty. An ID denotes
// a temporary watch removable by the owning stdio bridge.
type ContractWatch struct {
	ID          string   `json:"id,omitempty"`
	Repository  string   `json:"repository"`
	Issue       int      `json:"issue,omitempty"`
	Events      []string `json:"events"`
	Paths       []string `json:"paths,omitempty"`
	UntilMerged bool     `json:"untilMerged,omitempty"`
}

// ContractWatchState follows the stdio process across socket reconnects. A nil
// cursor starts at the current lobby head, distinct from resuming at zero.
type ContractWatchState struct {
	Subscriptions []ContractWatch `json:"subscriptions"`
	AfterSequence *int64          `json:"afterSequence,omitempty"`
}

type ContractNotice struct {
	Summary string `json:"summary"`
	Urgent  bool   `json:"urgent,omitempty"`
}

type ContractUpdate struct {
	ThroughSequence int64            `json:"throughSequence"`
	Notices         []ContractNotice `json:"notices,omitempty"`
	// Only sent on configuration changes, including automatic expiration.
	Watches *[]ContractWatch `json:"subscriptions,omitempty"`
}

func ValidateContractWatches(watches []ContractWatch) error {
	if len(watches) > MaxContractWatches {
		return errors.New("at most 32 contract watches are allowed")
	}
	ids := make(map[string]bool)
	for _, watch := range watches {
		if watch.ID != "" {
			if !validContractText(watch.ID, 64) || !mailComponentPattern.MatchString(watch.ID) || ids[watch.ID] {
				return errors.New("temporary IDs must be unique lowercase handles")
			}
			ids[watch.ID] = true
		}
		if !IsContractRepository(watch.Repository) || watch.Issue < 0 || watch.Issue > 1<<31-1 {
			return errors.New("invalid contract repository or issue")
		}
		if watch.UntilMerged && (watch.Issue == 0 || watch.ID == "") {
			return errors.New("untilMerged requires a temporary issue watch")
		}
		if len(watch.Events) == 0 || len(watch.Events) > len(ContractEventNames) {
			return errors.New("specify the contract events to watch")
		}
		for _, event := range watch.Events {
			if !slices.Contains(ContractEventNames, event) {
				return errors.New("invalid contract event")
			}
		}
		if len(watch.Paths) > MaxContractPaths {
			return errors.New("too many contract watch paths")
		}
		for _, pattern := range watch.Paths {
			name := strings.TrimSuffix(pattern, "/**")
			if !validContractText(name, 256) || !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, `\:*?[]`) {
				return errors.New("paths must be exact repository-relative names or directory/**")
			}
		}
	}
	return nil
}
