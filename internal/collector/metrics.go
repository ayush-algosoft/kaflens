package collector

import (
	"encoding/json"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	ScrapesOK         prometheus.Counter
	ScrapeErrors      prometheus.Counter
	LastScrapeSeconds prometheus.Gauge
	LastScrapeUnix    prometheus.Gauge
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		ScrapesOK: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "kaflens", Subsystem: "collector",
			Name: "scrapes_ok_total", Help: "Successful Kafka scrapes",
		}),
		ScrapeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "kaflens", Subsystem: "collector",
			Name: "scrape_errors_total", Help: "Failed Kafka scrapes",
		}),
		LastScrapeSeconds: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "kaflens", Subsystem: "collector",
			Name: "last_scrape_seconds", Help: "Duration of the most recent scrape",
		}),
		LastScrapeUnix: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "kaflens", Subsystem: "collector",
			Name: "last_scrape_unix", Help: "Unix timestamp of last successful scrape",
		}),
	}
	reg.MustRegister(m.ScrapesOK, m.ScrapeErrors, m.LastScrapeSeconds, m.LastScrapeUnix)
	return m
}

// jsonEncode lives here so the collector package doesn't import encoding/json
// at the call site — small ergonomic win, keeps the buildSnapshot diff clean.
func jsonEncode(v any) ([]byte, error) { return json.Marshal(v) }
