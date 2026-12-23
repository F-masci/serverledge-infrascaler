package topology

import (
	"fmt"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

// MemoryChecker checks cached memory admission independently of CPU admission.
type MemoryChecker interface {
	HasEnoughMemory(target *middleware.ProxyTarget, fun *function.Function) bool
}

type DefaultMemoryChecker struct{}

func (m *DefaultMemoryChecker) HasEnoughMemory(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	metric, ok := NodeMetrics.GetMetric(candidate.Name)
	if !ok {
		return true
	}
	logging.L().Debug("checking candidate memory",
		"candidate", candidate.Name,
		"free_mb", metric.FreeMemoryMB,
		"function", fun.Name,
		"required_mb", fun.MemoryMB,
	)
	return metric.FreeMemoryMB >= fun.MemoryMB
}

// CPUChecker checks cached CPU admission independently of memory admission.
type CPUChecker interface {
	HasEnoughCPU(target *middleware.ProxyTarget, fun *function.Function) bool
}

type DefaultCPUChecker struct{}

func (c *DefaultCPUChecker) HasEnoughCPU(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	metric, ok := NodeMetrics.GetMetric(candidate.Name)
	if !ok {
		return true
	}
	logging.L().Debug("checking candidate CPU",
		"candidate", candidate.Name,
		"free_cpu", fmt.Sprintf("%.3f", metric.FreeCPU),
		"function", fun.Name,
		"required_cpu", fmt.Sprintf("%.3f", fun.CPUDemand),
	)
	return metric.FreeCPU >= fun.CPUDemand
}
