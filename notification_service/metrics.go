package main

import (
	"github.com/prometheus/client_golang/prometheus"
)

var httpRequestsTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Общее количество http запросов",
	},
	[]string{"method", "endpoint", "status"},
)

var httpRequestDuration = prometheus.NewHistogramVec(
	prometheus.HistogramOpts{
		Name: "http_request_duration_seconds",
		Help: "Время отклика",
	},
	[]string{"method", "endpoint"},
)

var errorsTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "errors_total",
		Help: "Количество ошибок",
	},
	[]string{"method", "endpoint", "status"},
)

func initMetrics() {
	prometheus.MustRegister(
		httpRequestsTotal,
		httpRequestDuration,
		errorsTotal,
	)
}
