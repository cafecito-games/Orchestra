package subscriptions

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"

	"go.yaml.in/yaml/v3"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

func loadYAML(rules map[string]rule, directory, file, source string) (bool, error) {
	data, err := readFile(directory, file)
	if err == nil && data == nil {
		return false, nil
	}
	if err == nil {
		err = mergeYAML(rules, data, source)
	}
	if err != nil {
		return false, fmt.Errorf("%s: %w", source, err)
	}
	return true, nil
}

// Inspect the small fixed schema directly. This distinguishes omitted fields
// from empty lists, rejects aliases and avoids echoing YAML values in errors.
func mergeYAML(rules map[string]rule, data []byte, source string) error {
	var doc yaml.Node
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if decoder.Decode(&doc) != nil || len(doc.Content) != 1 || !errors.Is(decoder.Decode(new(yaml.Node)), io.EOF) {
		return errors.New("expected one valid YAML document")
	}
	top := doc.Content[0]
	if top.Kind != yaml.MappingNode || len(top.Content) != 2 || top.Content[0].Value != "subscriptions" || top.Content[1].Kind != yaml.MappingNode {
		return errors.New("expected a single subscriptions mapping keyed by name")
	}
	seen := map[string]bool{}
	for pair := range slices.Chunk(top.Content[1].Content, 2) {
		key, fields := pair[0], pair[1]
		name := key.Value
		if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" || !namePattern.MatchString(name) || protocol.LooksSecretLike(name) || seen[name] {
			return fmt.Errorf("line %d: expected a unique subscription name of up to 64 letters, digits, dots, underscores or hyphens", key.Line)
		}
		seen[name] = true
		r := rules[name]
		r.Name = name
		r.Sources = append(r.Sources, source)
		if err := r.apply(fields); err != nil {
			return fmt.Errorf("line %d (%s): %w", key.Line, name, err)
		}
		rules[name] = r
	}
	return nil
}

func (r *rule) apply(fields *yaml.Node) error {
	if fields.Kind != yaml.MappingNode || len(fields.Content) == 0 {
		return errors.New("expected subscription fields")
	}
	seen := map[string]bool{}
	for pair := range slices.Chunk(fields.Content, 2) {
		key, value := pair[0], pair[1]
		if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" || seen[key.Value] {
			return fmt.Errorf("line %d: invalid or duplicate field", key.Line)
		}
		seen[key.Value] = true
		switch key.Value {
		case "enabled":
			var enabled bool
			if value.Kind != yaml.ScalarNode || value.ShortTag() != "!!bool" || value.Decode(&enabled) != nil {
				return errors.New("enabled must be true or false")
			}
			r.disabled = !enabled
		case "repository":
			if value.Kind != yaml.ScalarNode || value.ShortTag() != "!!str" {
				return errors.New("repository must be a string")
			}
			r.Repository = value.Value
		case "issue":
			if value.Kind != yaml.ScalarNode || value.ShortTag() != "!!int" || value.Decode(&r.Issue) != nil {
				return errors.New("issue must be an integer")
			}
		case "events", "paths":
			if value.Kind != yaml.SequenceNode {
				return fmt.Errorf("%s must be a list", key.Value)
			}
			items := make([]string, 0, len(value.Content))
			for _, item := range value.Content {
				if item.Kind != yaml.ScalarNode || item.ShortTag() != "!!str" {
					return fmt.Errorf("%s must contain only strings", key.Value)
				}
				items = append(items, item.Value)
			}
			if key.Value == "events" {
				r.Events = items
			} else {
				r.Paths = items
			}
		default:
			return fmt.Errorf("line %d: unknown field, expected repository, issue, events, paths or enabled", key.Line)
		}
	}
	if r.disabled && len(seen) == 1 && seen["enabled"] {
		return nil
	}
	return protocol.ValidateContractWatches([]protocol.ContractWatch{r.ContractWatch})
}
