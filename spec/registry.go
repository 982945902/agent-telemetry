// Package spec is the single source of field names and types for the SDKs and receiver.
//
//go:generate go run ../cmd/registry -root ..
package spec

import (
	"embed"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

const Version = "1.1.0"
const MaxCount = 1<<53 - 1

//go:embed *.json
var files embed.FS

var token = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._:-]{0,127}$`)
var name = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`)
var field = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
var compatible = regexp.MustCompile(`^1\.(0|[1-9][0-9]{0,5})\.(0|[1-9][0-9]{0,5})$`)

func minor(version string) int {
	_, rest, _ := strings.Cut(version, ".")
	v, _, _ := strings.Cut(rest, ".")
	n, _ := strconv.Atoi(v) // Already checked by Compatible.
	return n
}

func Token(s string) bool      { return token.MatchString(s) }
func Compatible(v string) bool { return compatible.MatchString(v) }

type Definition struct {
	Required map[string]string `json:"required"`
	Optional map[string]string `json:"optional"`
}

var Events = load()

func load() map[string]Definition {
	list, err := files.ReadDir(".")
	if err != nil {
		panic(err)
	}
	events := make(map[string]Definition)
	for _, f := range list {
		b, err := files.ReadFile(f.Name())
		if err != nil {
			panic(err)
		}
		var part map[string]Definition
		if err := json.Unmarshal(b, &part); err != nil {
			panic(err)
		}
		for n, d := range part {
			_, dup := events[n]
			if dup || !name.MatchString(n) || len(n) > 96 || strings.HasPrefix(n, "experimental.") || len(d.Required)+len(d.Optional) > 32 {
				panic("invalid registry event: " + n)
			}
			if d.Optional == nil {
				d.Optional = map[string]string{}
			}
			if d.Required == nil {
				d.Required = map[string]string{}
			}
			for _, fields := range []map[string]string{d.Required, d.Optional} {
				for k, t := range fields {
					if !field.MatchString(k) || (d.Required[k] != "" && d.Optional[k] != "") || !(t == "token" || t == "count" || t == "bool" || t == "number") {
						panic("invalid registry field: " + k)
					}
				}
			}
			events[n] = d
		}
	}
	return events
}

// Validate rejects arbitrary content. Unknown optional fields in a newer minor
// version are discarded instead of leaking text or breaking known event readers.
func Validate(n, version string, data map[string]any) (int, error) {
	if !Compatible(version) || len(data) > 32 || len(n) > 96 || !name.MatchString(n) {
		return 0, fmt.Errorf("invalid schema or event")
	}
	d, known := Events[n]
	experimental := strings.HasPrefix(n, "experimental.")
	if !known && !experimental {
		return 0, fmt.Errorf("unregistered event")
	}
	for k := range d.Required {
		if _, present := data[k]; !present {
			return 0, fmt.Errorf("missing required field")
		}
	}
	ignored := 0
	for k, v := range data {
		if !field.MatchString(k) {
			return 0, fmt.Errorf("invalid field")
		}
		t := d.Required[k]
		if t == "" {
			t = d.Optional[k]
		}
		if experimental {
			t = "number"
			if _, ok := v.(bool); ok {
				t = "bool"
			}
		} else if t == "" && minor(version) > minor(Version) {
			delete(data, k)
			ignored++
			continue
		}
		if !valid(t, v) {
			return 0, fmt.Errorf("unknown field or invalid value")
		}
	}
	return ignored, nil
}

func valid(t string, v any) bool {
	switch t {
	case "token":
		s, ok := v.(string)
		return ok && Token(s)
	case "bool":
		_, ok := v.(bool)
		return ok
	case "count", "number":
		var x float64
		switch n := v.(type) {
		case float64:
			x = n
		case int:
			x = float64(n)
		case int64:
			x = float64(n)
		case uint64:
			x = float64(n)
		default:
			return false
		}
		return x >= 0 && !math.IsInf(x, 0) && (t == "number" || x <= MaxCount && x == math.Trunc(x))
	}
	return false
}
