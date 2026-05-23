package detector

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	IncidentsOpened   *prometheus.CounterVec
	IncidentsResolved prometheus.Counter
	RuleErrors        *prometheus.CounterVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		IncidentsOpened: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "kaflens", Subsystem: "detector",
			Name: "incidents_opened_total", Help: "New incidents opened by rule",
		}, []string{"rule"}),
		IncidentsResolved: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "kaflens", Subsystem: "detector",
			Name: "incidents_auto_resolved_total", Help: "Incidents auto-resolved by staleness sweep",
		}),
		RuleErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "kaflens", Subsystem: "detector",
			Name: "rule_errors_total", Help: "Errors per rule during evaluation",
		}, []string{"rule"}),
	}
	reg.MustRegister(m.IncidentsOpened, m.IncidentsResolved, m.RuleErrors)
	return m
}
