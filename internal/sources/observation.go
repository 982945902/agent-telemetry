// Package sources adapts local, read-only operational metadata to the registry.
package sources

import "time"

type Observation struct {
	Source     string         `json:"source"`
	Name       string         `json:"name"`
	ID         string         `json:"id"`
	SessionID  string         `json:"session_id,omitempty"`
	RunID      string         `json:"run_id,omitempty"`
	Version    string         `json:"version,omitempty"`
	InstanceID string         `json:"instance_id,omitempty"`
	ConfigHash string         `json:"config_hash,omitempty"`
	At         time.Time      `json:"at"`
	Data       map[string]any `json:"data"`
}
