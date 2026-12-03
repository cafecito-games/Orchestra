package harness

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/mcpserver"
)

const (
	opencodeConfigEnvironment               = "OPENCODE_CONFIG_CONTENT"
	opencodeDisableProjectConfigEnvironment = "OPENCODE_DISABLE_PROJECT_CONFIG"
)

func opencodeInlineConfiguration(existing string, mcpConfiguration mcpserver.Configuration) (string, error) {
	return opencodeRuntimeConfiguration(existing, mcpConfiguration, false)
}

func opencodeRuntimeConfiguration(existing string, mcpConfiguration mcpserver.Configuration, readOnly bool) (string, error) {
	configuration := map[string]any{}
	if strings.TrimSpace(existing) != "" {
		if err := json.Unmarshal([]byte(existing), &configuration); err != nil {
			return "", errors.New("OpenCode OPENCODE_CONFIG_CONTENT is not valid JSON")
		}
		if configuration == nil {
			configuration = map[string]any{}
		}
	}

	if mcpConfiguration.URL != "" {
		mcp, err := objectAt(configuration, "mcp")
		if err != nil {
			return "", err
		}
		server := map[string]any{
			"type": "remote",
			"url":  mcpConfiguration.URL,
			"headers": map[string]string{
				"Authorization": "Bearer {env:ORCHESTRA_MCP_TOKEN}",
			},
		}
		if rawServers, usesV2Shape := mcp["servers"]; usesV2Shape {
			servers, valid := rawServers.(map[string]any)
			if !valid {
				return "", errors.New("OpenCode OPENCODE_CONFIG_CONTENT mcp.servers must be an object")
			}
			servers[mcpServerName] = server
		} else {
			server["enabled"] = true
			mcp[mcpServerName] = server
		}
	}

	if readOnly {
		configuration["default_agent"] = "plan"
		for _, permissionKey := range []string{"permission", "permissions"} {
			permission, err := permissionObjectAt(configuration, permissionKey)
			if err != nil {
				return "", err
			}
			applyOpenCodeReadOnlyPermissions(permission)
		}

		for _, agentsKey := range []string{"agent", "agents"} {
			agents, err := objectAt(configuration, agentsKey)
			if err != nil {
				return "", err
			}
			if _, hasPlan := agents["plan"]; !hasPlan {
				agents["plan"] = map[string]any{}
			}
			for agentName := range agents {
				agentConfiguration, agentErr := objectAt(agents, agentName)
				if agentErr != nil {
					return "", agentErr
				}
				for _, permissionKey := range []string{"permission", "permissions"} {
					agentPermission, permissionErr := permissionObjectAt(agentConfiguration, permissionKey)
					if permissionErr != nil {
						return "", permissionErr
					}
					applyOpenCodeReadOnlyPermissions(agentPermission)
				}
			}
		}
	}

	encoded, err := json.Marshal(configuration)
	if err != nil {
		return "", errors.New("could not encode OpenCode runtime configuration")
	}
	return string(encoded), nil
}

func applyOpenCodeReadOnlyPermissions(permission map[string]any) {
	permission["edit"] = "deny"
	permission["write"] = "deny"
	permission["patch"] = "deny"
	permission["bash"] = "deny"
}

func permissionObjectAt(parent map[string]any, name string) (map[string]any, error) {
	raw, present := parent[name]
	if !present || raw == nil {
		child := map[string]any{}
		parent[name] = child
		return child, nil
	}
	if action, isString := raw.(string); isString {
		child := map[string]any{"*": action}
		parent[name] = child
		return child, nil
	}
	child, valid := raw.(map[string]any)
	if !valid || child == nil {
		return nil, errors.New("OpenCode OPENCODE_CONFIG_CONTENT " + name + " must be an object or permission string")
	}
	return child, nil
}

func objectAt(parent map[string]any, name string) (map[string]any, error) {
	raw, present := parent[name]
	if !present || raw == nil {
		child := map[string]any{}
		parent[name] = child
		return child, nil
	}
	child, valid := raw.(map[string]any)
	if !valid || child == nil {
		return nil, errors.New("OpenCode OPENCODE_CONFIG_CONTENT " + name + " must be an object")
	}
	return child, nil
}

func environmentValue(environment []string, name string) string {
	prefix := name + "="
	for _, entry := range environment {
		if after, ok := strings.CutPrefix(entry, prefix); ok {
			return after
		}
	}
	return ""
}

func replaceEnvironmentValue(environment []string, name, value string) []string {
	prefix := name + "="
	result := make([]string, 0, len(environment)+1)
	for _, entry := range environment {
		if !strings.HasPrefix(entry, prefix) {
			result = append(result, entry)
		}
	}
	return append(result, prefix+value)
}
