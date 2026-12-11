package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"
)

type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		rw := &responseWriter{
			ResponseWriter: w,
			status:         http.StatusOK,
		}

		next.ServeHTTP(rw, r)

		method := r.Method
		endpoint := r.Pattern

		if endpoint == "" {
			endpoint = "unknown"
		}

		statusCode := strconv.Itoa(rw.status)
		duration := time.Since(start).Seconds()

		httpRequestsTotal.WithLabelValues(method, endpoint, statusCode).Inc()

		httpRequestDuration.WithLabelValues(method, endpoint).Observe(duration)

		if rw.status >= 400 {
			errorsTotal.WithLabelValues(method, endpoint, statusCode).Inc()
		}

		level := slog.LevelInfo

		if rw.status >= 500 {
			level = slog.LevelError
		} else if rw.status >= 400 {
			level = slog.LevelWarn
		}

		span := trace.SpanFromContext(r.Context())
		traceID := span.SpanContext().TraceID().String()

		slog.Log(r.Context(), level, "HTTP request",
			"method", r.Method,
			"endpoint", r.URL.Path,
			"status", rw.status,
			"duration", time.Since(start).String(),
			"trace_id", traceID,
		)
	})
}

func main() {
	handler := slog.NewJSONHandler(os.Stdout, nil)
	logger := slog.New(handler).With("service_name", "api-gateway")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	secret := []byte(os.Getenv("JWT_SECRET"))
	if len(secret) == 0 {
		slog.Error("JWT_SECRET не задан")
		os.Exit(1)
	}

	catalogProxies := []*httputil.ReverseProxy{
		httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "catalog-1:8082"}),
		httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "catalog-2:8083"}),
	}
	for _, proxy := range catalogProxies {
		proxy.Transport = otelhttp.NewTransport(http.DefaultTransport)
	}

	var catalogCounter atomic.Uint64
	catalogProxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := (catalogCounter.Add(1) - 1) % 2
		catalogProxies[index].ServeHTTP(w, r)
	})

	mux := http.NewServeMux()

	authTarget := &url.URL{Scheme: "http", Host: "auth:8081"}
	authProxy := httputil.NewSingleHostReverseProxy(authTarget)
	authProxy.Transport = otelhttp.NewTransport(http.DefaultTransport)
	authHandler := http.StripPrefix("/auth", authProxy)

	mux.Handle("POST /auth/register", authHandler)
	loginLimiter := newRateLimiter(5, 15*time.Minute)
	mux.Handle("POST /auth/login", loginLimiter.middleware(authHandler))
	mux.Handle("GET /auth/health", authHandler)
	mux.Handle("GET /auth/api-docs/", authHandler)
	mux.Handle("GET /auth/me", requireAuth(secret, authHandler))

	catalogForward := http.StripPrefix("/api/catalog", catalogProxy)
	catalogHandler := requireAuth(secret, catalogForward)
	mux.Handle("POST /api/catalog/products", catalogHandler)
	mux.Handle("GET /api/catalog/products", catalogHandler)
	mux.Handle("GET /api/catalog/products/{id}", catalogHandler)
	mux.Handle("PUT /api/catalog/products/{id}", catalogHandler)
	mux.Handle("DELETE /api/catalog/products/{id}", catalogHandler)

	mux.Handle("GET /api/catalog/health", catalogForward)
	mux.Handle("GET /api/catalog/api-docs/", catalogForward)

	orderTarget := &url.URL{Scheme: "http", Host: "order:8084"}
	orderProxy := httputil.NewSingleHostReverseProxy(orderTarget)
	orderProxy.Transport = otelhttp.NewTransport(http.DefaultTransport)
	orderHandler := requireAuth(secret, orderProxy)

	mux.Handle("/api/orders", orderHandler)
	mux.Handle("/api/orders/", orderHandler)
	mux.Handle("GET /api/orders/health", http.StripPrefix("/api/orders", orderProxy))
	mux.Handle("GET /check-payment/{orderId}", orderHandler)

	graphqlTarget := &url.URL{Scheme: "http", Host: "graphql:8085"}
	graphqlProxy := httputil.NewSingleHostReverseProxy(graphqlTarget)
	graphqlProxy.Transport = otelhttp.NewTransport(http.DefaultTransport)
	mux.Handle("/graphql", requireAuth(secret, graphqlProxy))

	analyticsTarget := &url.URL{Scheme: "http", Host: "analytics:8088"}
	analyticsProxy := httputil.NewSingleHostReverseProxy(analyticsTarget)
	analyticsProxy.Transport = otelhttp.NewTransport(http.DefaultTransport)
	mux.Handle("GET /analytics/summary", requireAuth(secret, analyticsProxy))

	generalLimiter := newRateLimiter(100, 15*time.Minute)

	mux.Handle("GET /metrics", promhttp.Handler())

	httpHandler := otelhttp.NewHandler(
		loggingMiddleware(generalLimiter.middleware(mux)),
		"api-gateway",
	)

	slog.Info("Gateway слушает порт 8091")
	err := http.ListenAndServe(":8091", httpHandler)
	if err != nil {
		slog.Error("Ошибка работы Gateway", "error", err)
		os.Exit(1)
	}
}
