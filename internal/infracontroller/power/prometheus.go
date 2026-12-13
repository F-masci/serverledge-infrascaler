package power

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// DefaultKeplerContainerQuery is the PromQL template for cumulative container energy (in Joules)
// exposed by Kepler. The single %s placeholder is replaced with sample.ProviderID (or NodeName).
const DefaultKeplerContainerQuery = `sum(kepler_container_joules_total{container_id="%s"})`

type promQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Value []any `json:"value"` // [unix_ts, "string_value"]
		} `json:"result"`
	} `json:"data"`
}

// NewPrometheusMeter builds an HTTPCounterMeter configured to query a Prometheus-compatible
// HTTP API (/api/v1/query) for a cumulative energy counter in Joules (e.g. Kepler/Scaphandre).
func NewPrometheusMeter(baseURL, queryTemplate string, client *http.Client) *HTTPCounterMeter {
	if queryTemplate == "" {
		queryTemplate = DefaultKeplerContainerQuery
	}
	base := strings.TrimRight(baseURL, "/")

	m := NewHTTPCounterMeter(base, "", client)
	m.BuildURL = func(sample NodeSample) (string, error) {
		if base == "" {
			return "", fmt.Errorf("prometheus base URL is required")
		}
		targetID := sample.ProviderID
		if targetID == "" {
			targetID = sample.NodeName
		}
		promQL := queryTemplate
		if strings.Contains(promQL, "%s") {
			promQL = fmt.Sprintf(promQL, targetID)
		}
		return fmt.Sprintf("%s/api/v1/query?query=%s", base, url.QueryEscape(promQL)), nil
	}
	m.ParseKWh = parsePrometheusJoules
	return m
}

// PrometheusFactory returns a Factory creating independent Prometheus meters per node.
func PrometheusFactory(baseURL, queryTemplate string, client *http.Client) Factory {
	return func() Meter {
		return NewPrometheusMeter(baseURL, queryTemplate, client)
	}
}

func parsePrometheusJoules(r io.Reader) (float64, bool, error) {
	var parsed promQueryResponse
	if err := json.NewDecoder(r).Decode(&parsed); err != nil {
		return 0, false, err
	}
	if parsed.Status != "success" {
		return 0, false, fmt.Errorf("prometheus query status=%q", parsed.Status)
	}
	if len(parsed.Data.Result) == 0 || len(parsed.Data.Result[0].Value) < 2 {
		// No sample yet for this container (e.g. newly started before first scrape).
		return 0, false, nil
	}
	valStr, ok := parsed.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, false, fmt.Errorf("unexpected prometheus sample value type %T", parsed.Data.Result[0].Value[1])
	}
	joules, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return 0, false, fmt.Errorf("parse prometheus sample value %q: %w", valStr, err)
	}
	return joules / joulesPerKWh, true, nil
}
