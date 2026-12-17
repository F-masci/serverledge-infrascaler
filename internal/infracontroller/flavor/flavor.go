package flavor

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/cost"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/power"
	"gopkg.in/yaml.v3"
)

// NodeFlavor describes a selectable node size (CPU, RAM, quota/hash-ring weight, and optional power/cost profiles)
// within a single ring. All flavors in the same ring share architecture and machine_tag.
type NodeFlavor struct {
	Name         string         `json:"name" yaml:"name"`
	MemoryMB     int64          `json:"memory_mb" yaml:"memory_mb"`
	CPUs         float64        `json:"cpus" yaml:"cpus"`
	Weight       int            `json:"weight" yaml:"weight"`
	PowerProfile *power.Profile `json:"power,omitempty" yaml:"power,omitempty"`
	CostProfile  *cost.Profile  `json:"cost,omitempty" yaml:"cost,omitempty"`
}

// Validate checks that flavor fields are well-formed and positive.
func (f NodeFlavor) Validate() error {
	if strings.TrimSpace(f.Name) == "" {
		return fmt.Errorf("flavor name is required")
	}
	if f.MemoryMB <= 0 {
		return fmt.Errorf("flavor %q: memory_mb must be > 0, got %d", f.Name, f.MemoryMB)
	}
	if f.CPUs <= 0 {
		return fmt.Errorf("flavor %q: cpus must be > 0, got %v", f.Name, f.CPUs)
	}
	if f.Weight < 1 {
		return fmt.Errorf("flavor %q: weight must be >= 1, got %d", f.Name, f.Weight)
	}
	if f.PowerProfile != nil {
		if err := f.PowerProfile.Validate(); err != nil {
			return fmt.Errorf("flavor %q: %w", f.Name, err)
		}
	}
	if f.CostProfile != nil {
		if err := f.CostProfile.Validate(); err != nil {
			return fmt.Errorf("flavor %q: %w", f.Name, err)
		}
	}
	return nil
}

// Normalize validates and returns a sorted copy of flavors.
func Normalize(flavors []NodeFlavor) ([]NodeFlavor, error) {
	if len(flavors) == 0 {
		return nil, fmt.Errorf("at least one node flavor is required")
	}

	seen := make(map[string]struct{}, len(flavors))
	out := make([]NodeFlavor, len(flavors))

	// Validate each flavor and check for duplicates, while copying to the output slice.
	for i, f := range flavors {
		f.Name = strings.TrimSpace(f.Name)
		if f.Weight == 0 {
			f.Weight = 1
		}
		if err := f.Validate(); err != nil {
			return nil, err
		}
		if _, dup := seen[f.Name]; dup {
			return nil, fmt.Errorf("duplicate flavor name %q", f.Name)
		}
		seen[f.Name] = struct{}{}
		out[i] = f
	}

	// Sort flavors by weight, then CPUs, then memory, then name for consistent ordering.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Weight != out[j].Weight {
			return out[i].Weight < out[j].Weight
		}
		if out[i].CPUs != out[j].CPUs {
			return out[i].CPUs < out[j].CPUs
		}
		if out[i].MemoryMB != out[j].MemoryMB {
			return out[i].MemoryMB < out[j].MemoryMB
		}
		return out[i].Name < out[j].Name
	})

	return out, nil
}

// ParseSpec parses a compact CLI flavor specification of the form:
//
//	"small:2:1024:1,medium:4:2048:2,large:8:4096:4"
//
// Each entry is "name:cpus:memory_mb[:weight]" (weight defaults to 1 if omitted).
func ParseSpec(spec string) ([]NodeFlavor, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")

	flavors := make([]NodeFlavor, 0, len(parts))
	for _, raw := range parts {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}

		fields := strings.Split(entry, ":")
		if len(fields) != 3 && len(fields) != 4 {
			return nil, fmt.Errorf("invalid flavor entry %q (expected name:cpus:memory_mb[:weight])", entry)
		}

		name := strings.TrimSpace(fields[0])
		cpus, err := strconv.ParseFloat(strings.TrimSpace(fields[1]), 64)
		if err != nil {
			return nil, fmt.Errorf("invalid cpus in flavor %q: %w", entry, err)
		}
		memMB, err := strconv.ParseInt(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid memory_mb in flavor %q: %w", entry, err)
		}
		weight := 1
		if len(fields) == 4 {
			weight, err = strconv.Atoi(strings.TrimSpace(fields[3]))
			if err != nil {
				return nil, fmt.Errorf("invalid weight in flavor %q: %w", entry, err)
			}
		}

		flavors = append(flavors, NodeFlavor{
			Name:     name,
			CPUs:     cpus,
			MemoryMB: memMB,
			Weight:   weight,
		})
	}

	return Normalize(flavors)
}

// filePayload supports both a top-level list of flavors and a { "flavors": [...] } object.
type filePayload struct {
	Flavors []NodeFlavor `json:"flavors" yaml:"flavors"`
}

// LoadFile reads node flavor definitions from a JSON or YAML file.
// The file may contain either a top-level array of flavors or an object with a "flavors" key.
func LoadFile(path string) ([]NodeFlavor, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read flavors file %q: %w", path, err)
	}

	var list []NodeFlavor
	if err := yaml.Unmarshal(data, &list); err == nil && len(list) > 0 {
		return Normalize(list)
	}

	var wrapper filePayload
	if err := yaml.Unmarshal(data, &wrapper); err != nil {
		return nil, fmt.Errorf("parse flavors file %q: %w", path, err)
	}
	if len(wrapper.Flavors) == 0 {
		return nil, fmt.Errorf("flavors file %q contains no flavors", path)
	}

	return Normalize(wrapper.Flavors)
}
