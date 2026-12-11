package main

import (
	"github.com/prometheus/client_golang/prometheus"
)

var ordersCreatedTotal = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "orders_created_total",
	Help: "Количество созданных заказов",
})

var ordersPaidTotal = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "orders_paid_total",
	Help: "Количество оплаченных заказов",
})

var ordersCancelledTotal = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "orders_cancelled_total",
	Help: "Количество отмененных заказов",
})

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
		ordersCreatedTotal,
		ordersPaidTotal,
		ordersCancelledTotal,
	)
}
