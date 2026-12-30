package monitoring

import (
	"github.com/labstack/echo/v4"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
	shared "github.com/serverledge-faas/serverledge/internal/telemetry/monitoring"
)

func timingSummary(t lbstats.TimingSummary) echo.Map {
	return echo.Map{
		"response":                   shared.Seconds(t.Response),
		"routing":                    shared.Seconds(t.Routing),
		"wake_wait":                  shared.Seconds(t.WakeWait),
		"proxy":                      shared.Seconds(t.Proxy),
		"worker_response":            shared.Seconds(t.WorkerResponse),
		"response_quantiles_seconds": shared.Quantiles(t.ResponseQuantiles),
	}
}

func timingStats(t lbstats.TimingStats) echo.Map {
	cumulative := timingSummary(t.Cumulative)
	cumulative["response_bins_ns"] = t.ResponseBinsNS
	return echo.Map{
		"window":     timingSummary(t.Window),
		"cumulative": cumulative,
	}
}
