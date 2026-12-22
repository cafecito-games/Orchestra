package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

const BlockSchemaContractEvent = "contract-event"

var (
	ContractEventNames        = []string{"implementing", "contract_changed", "integration_ready", "ci_failing", "merged", "superseded"}
	contractRepositoryPattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]+(/[a-zA-Z0-9_.-]+)?$`)
)

// ContractEvent is producer-reported metadata. Paths is nil when the diff is
// unknown, and a non-nil empty slice for a known, empty comparison.
type ContractEvent struct {
	Repository string   `json:"repository"`
	Issue      int      `json:"issue"`
	Event      string   `json:"event"`
	Branch     string   `json:"branch,omitempty"`
	Commit     string   `json:"commit,omitempty"`
	Replaces   string   `json:"replaces,omitempty"`
	BaseCommit string   `json:"baseCommit,omitempty"`
	Paths      []string `json:"paths,omitzero"`
	Affects    []string `json:"affects,omitempty"`
	Breaking   bool     `json:"breaking,omitempty"`
	Blocker    bool     `json:"blocker,omitempty"`
}

// ParseContractEvent checks the v1 wire format shared by publishers and consumers.
func ParseContractEvent(block StructuredBlock) (ContractEvent, error) {
	schema, version, err := parseBlockSchemaAndVersion(block.Schema, block.Version)
	if err != nil || schema != BlockSchemaContractEvent || version != 1 {
		return ContractEvent{}, errors.New("expected contract-event@1")
	}
	allowed := []string{"repository", "issue", "event", "branch", "commit", "replaces", "baseCommit", "paths", "affects", "breaking", "blocker"}
	if err := rejectUnknownBlockKeys(schema, block.Data, allowed); err != nil {
		return ContractEvent{}, err
	}
	for key, value := range block.Data {
		if value == nil || value == "" {
			return ContractEvent{}, fmt.Errorf("contract-event %s cannot be null or empty", key)
		}
	}
	payload, err := json.Marshal(block.Data)
	var event ContractEvent
	if err != nil || len(payload) > MaximumBlockDataBytes || json.Unmarshal(payload, &event) != nil {
		return ContractEvent{}, errors.New("invalid contract-event data")
	}
	if err := event.validate(); err != nil {
		return ContractEvent{}, err
	}
	return event, nil
}

func (event ContractEvent) validate() error {
	if !slices.Contains(ContractEventNames, event.Event) {
		return errors.New("contract-event event must be one of " + strings.Join(ContractEventNames, ", "))
	}
	if event.Issue <= 0 || event.Issue > 1<<31-1 {
		return errors.New("contract-event issue must be a positive 32-bit integer")
	}
	if !IsContractRepository(event.Repository) {
		return errors.New("contract-event repository must be a repository name or owner/name")
	}
	if event.Branch != "" && !validContractText(event.Branch, 256) {
		return errors.New("invalid contract-event branch")
	}
	if event.Event == "superseded" && event.Replaces == "" {
		return errors.New("contract-event superseded requires replaces")
	}
	if event.Event == "merged" || event.Event == "integration_ready" || event.Event == "superseded" || event.BaseCommit != "" || event.Replaces != "" {
		if event.Commit == "" {
			return errors.New("contract-event requires commit")
		}
	}
	for _, sha := range []string{event.Commit, event.Replaces, event.BaseCommit} {
		if sha != "" && (len(sha) != len(event.Commit) || !IsResolvedRevision(strings.ToLower(sha)) || strings.Trim(sha, "0") == "") {
			return errors.New("contract-event commits must be full Git object IDs of the same length")
		}
	}
	if event.Replaces != "" && strings.EqualFold(event.Replaces, event.Commit) {
		return errors.New("contract-event cannot replace a commit with itself")
	}
	for _, name := range event.Affects {
		if !validContractText(name, 256) {
			return errors.New("invalid contract-event affects entry")
		}
	}
	for _, name := range event.Paths {
		if !validContractText(name, 1024) || !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, `\:`) {
			return errors.New("contract-event paths must be repository-relative file names")
		}
	}
	return nil
}

// IsContractRepository accepts a plain checkout name or an owner-qualified
// repository identifier, never a local path or a remote URL.
func IsContractRepository(name string) bool {
	return validContractText(name, 256) && contractRepositoryPattern.MatchString(name) && fs.ValidPath(name) && name != "."
}

func validContractText(text string, limit int) bool {
	return text != "" && IsBoundedString(text, limit) && strings.TrimSpace(text) == text &&
		strings.IndexFunc(text, unicode.IsControl) == -1 && !LooksSecretLike(text) && !strings.Contains(text, RedactionMarker)
}
