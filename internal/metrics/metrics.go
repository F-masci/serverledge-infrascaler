package metrics

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/node"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/push"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

var registry = prometheus.NewRegistry()
var ScrapingHandler http.Handler = nil

type RetrievedMetrics struct {
	EdgeColdStartProbability   map[string]map[string]float64
	RemoteColdStartProbability map[string]float64
	AvgRemoteExecutionTime     map[string]float64
	AvgEdgeExecutionTime       map[string]map[string]float64
	AvgRemoteInitTime          map[string]float64
	AvgEdgeInitTime            map[string]map[string]float64
	AvgOutputSize              map[string]float64
	BranchFrequency            map[string]map[string]float64
}

func (r RetrievedMetrics) String() string {
	s := ""
	s += "EDGE COLD START PROB:\n"
	s += fmt.Sprintf("  %v\n\n", r.EdgeColdStartProbability)
	s += "REMOTE COLD START PROB:\n"
	s += fmt.Sprintf("  %v\n\n", r.RemoteColdStartProbability)
	s += "REMOTE EXEC TIMES:\n"
	s += fmt.Sprintf("  %v\n\n", r.AvgRemoteExecutionTime)
	s += "EDGE EXEC TIMES:\n"
	s += fmt.Sprintf("  %v\n\n", r.AvgEdgeExecutionTime)
	s += "REMOTE INIT TIMES:\n"
	s += fmt.Sprintf("  %v\n\n", r.AvgRemoteInitTime)
	s += "EDGE INIT TIMES:\n"
	s += fmt.Sprintf("  %v\n\n", r.AvgEdgeInitTime)
	s += "OUTPUT SIZE:\n"
	s += fmt.Sprintf("  %v\n\n", r.AvgOutputSize)
	s += "BRANCH FREQ:\n"
	s += fmt.Sprintf("  %v\n\n", r.BranchFrequency)

	return s
}

func Init() {
	enabled := config.GetBool(config.METRICS_ENABLED, false)
	worker.Default.EnableDetails(enabled)
	if !enabled {
		return
	}
	log.Println("Metrics enabled.")

	registry.MustRegister(worker.Default.Collectors()...)
	ScrapingHandler = promhttp.HandlerFor(registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true})

	pushgatewayHost := config.GetString(config.METRICS_PROMETHEUS_PUSHGATEWAY_HOST, "")
	if pushgatewayHost != "" {

		pushgatewayPort := config.GetInt(config.METRICS_PROMETHEUS_PUSHGATEWAY_PORT, 9091)
		hostport := fmt.Sprintf("http://%s:%d", pushgatewayHost, pushgatewayPort)

		log.Println("Using Prometheus Pushgateway at:", hostport)

		go func(pushgatewayUrl string) {
			ticker := time.NewTicker(30 * time.Second)

			for {
				select {
				case <-ticker.C:
					// Push the entire registry in one go
					err := push.New(pushgatewayUrl, "serverledge").Gatherer(registry).
						Grouping("node", node.LocalNode.String()).
						Add()
					if err != nil {
						log.Printf("Could not push metrics: %v", err)
					}
				}
			}
		}(hostport)

	}

	jsonMetricsToLoad := config.GetString(config.METRICS_LOAD_JSON_FILE, "")
	if jsonMetricsToLoad == "" {
		go MetricsRetriever()
	} else {
		log.Println("Disabling metrics retriever and loading metrics from:", jsonMetricsToLoad)
		err := loadMetricsFromJSON(jsonMetricsToLoad)
		if err != nil {
			log.Printf("Error loading metrics: %v\n", err)
		}
		log.Println(retrievedMetrics)
	}
}

func loadMetricsFromJSON(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	err = decoder.Decode(&retrievedMetrics)
	return err
}
