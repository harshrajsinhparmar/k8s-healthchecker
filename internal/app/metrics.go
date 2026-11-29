package app

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry *prometheus.Registry

	nodeReady     *prometheus.GaugeVec
	nodeUnhealthy *prometheus.GaugeVec
	podReady      *prometheus.GaugeVec
	podUnhealthy  *prometheus.GaugeVec
	actionsTotal  *prometheus.CounterVec

	scanErrors  prometheus.Counter
	scanSuccess prometheus.Gauge
	lastScan    prometheus.Gauge
}

func NewMetrics() (*Metrics, http.Handler) {
	registry := prometheus.NewRegistry()

	metrics := &Metrics{
		registry: registry,

		nodeReady: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_node_ready",
			Help: "Whether a node is Ready (1) or not Ready (0).",
		}, []string{"node"}),

		nodeUnhealthy: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_node_unhealthy",
			Help: "Whether a node is unhealthy (1) or healthy (0).",
		}, []string{"node"}),

		podReady: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_pod_ready",
			Help: "Whether a pod is Ready (1) or not Ready (0).",
		}, []string{"namespace", "pod"}),

		podUnhealthy: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_pod_unhealthy",
			Help: "Whether a pod is unhealthy after the configured grace period.",
		}, []string{"namespace", "pod", "reason"}),

		actionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "k8s_healthchecker_actions_total",
			Help: "Total number of self-healing actions attempted.",
		}, []string{"action", "result", "reason"}),

		scanErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "k8s_healthchecker_scan_errors_total",
			Help: "Total number of health scans that failed.",
		}),

		scanSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_scan_success",
			Help: "Whether the most recent scan succeeded (1) or failed (0).",
		}),

		lastScan: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "k8s_healthchecker_last_scan_timestamp_seconds",
			Help: "Unix timestamp of the most recent successful scan.",
		}),
	}

	registry.MustRegister(
		metrics.nodeReady,
		metrics.nodeUnhealthy,
		metrics.podReady,
		metrics.podUnhealthy,
		metrics.actionsTotal,
		metrics.scanErrors,
		metrics.scanSuccess,
		metrics.lastScan,
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
	)

	handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
	return metrics, handler
}

func (m *Metrics) RecordSnapshot(snapshot Snapshot) {
	m.nodeReady.Reset()
	m.nodeUnhealthy.Reset()
	m.podReady.Reset()
	m.podUnhealthy.Reset()

	for _, node := range snapshot.Nodes {
		ready := 0.0
		unhealthy := 0.0
		if node.Ready {
			ready = 1
		}
		if node.Unhealthy {
			unhealthy = 1
		}
		m.nodeReady.WithLabelValues(node.Name).Set(ready)
		m.nodeUnhealthy.WithLabelValues(node.Name).Set(unhealthy)
	}

	for _, pod := range snapshot.Pods {
		ready := 0.0
		if pod.Ready {
			ready = 1
		}
		m.podReady.WithLabelValues(pod.Namespace, pod.Name).Set(ready)

		if pod.Unhealthy {
			m.podUnhealthy.WithLabelValues(
				pod.Namespace,
				pod.Name,
				pod.Reason,
			).Set(1)
		}
	}

	m.scanSuccess.Set(1)
	m.lastScan.Set(float64(snapshot.GeneratedAt.Unix()))
}

func (m *Metrics) RecordScanFailure() {
	m.scanErrors.Inc()
	m.scanSuccess.Set(0)
}

func (m *Metrics) RecordAction(action, result, reason string) {
	m.actionsTotal.WithLabelValues(action, result, reason).Inc()
}
