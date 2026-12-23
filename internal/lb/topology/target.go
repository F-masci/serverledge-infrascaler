package topology

import "github.com/labstack/echo/v4/middleware"

// GetTargetMachineTag returns the machine_tag associated with a target.
//
// Backward compatibility:
// if machine_tag is missing, the function falls back to arch.
// This preserves the old behavior where one ring was created for ARM and one for x86.
func GetTargetMachineTag(t *middleware.ProxyTarget) string {
	if t == nil || t.Meta == nil {
		return ""
	}

	if tag, ok := t.Meta["machine_tag"].(string); ok && tag != "" {
		return tag
	}

	if arch, ok := t.Meta["arch"].(string); ok && arch != "" {
		return arch
	}

	return ""
}

// GetTargetArch returns the physical/runtime architecture associated with a target.
func GetTargetArch(t *middleware.ProxyTarget) string {
	if t == nil || t.Meta == nil {
		return ""
	}

	if arch, ok := t.Meta["arch"].(string); ok && arch != "" {
		return arch
	}

	return ""
}

// GetTargetWeight returns the positive integer weight associated with a target (defaults to 1).
func GetTargetWeight(t *middleware.ProxyTarget) int {
	if t == nil || t.Meta == nil {
		return 1
	}

	if w, ok := t.Meta["weight"].(int); ok && w > 0 {
		return w
	}

	return 1
}
