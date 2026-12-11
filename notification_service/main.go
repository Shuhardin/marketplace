package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/hashicorp/consul/api"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

func registerInConsul() {
	consulAddr := os.Getenv("CONSUL_ADDR")
	if consulAddr == "" {
		consulAddr = "localhost:8500"
	}

	config := api.DefaultConfig()
	config.Address = consulAddr

	client, err := api.NewClient(config)
	if err != nil {
		slog.Error("Не удалось подключиться к Consul", "error", err)
		return
	}

	name := os.Getenv("INSTANCE_NAME")
	if name == "" {
		name = "notification"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8087"
	}

	registration := &api.AgentServiceRegistration{
		ID:      name,
		Name:    "notification",
		Address: name,
		Port:    8087,
		Check: &api.AgentServiceCheck{
			HTTP:     "http://" + name + ":" + port + "/health",
			Interval: "10s",
			Timeout:  "5s",
		},
	}

	err = client.Agent().ServiceRegister(registration)
	if err != nil {
		slog.Error("Ошибка регистрации в Consul", "error", err)
		return
	}

	slog.Info("Зарегистрирован в Consul", "instance", name)
}

func loggingMiddleware(c *gin.Context) {
	start := time.Now()

	c.Next()

	status := c.Writer.Status()
	method := c.Request.Method
	endpoint := c.FullPath()
	statusCode := strconv.Itoa(status)
	duration := time.Since(start).Seconds()

	httpRequestsTotal.WithLabelValues(method, endpoint, statusCode).Inc()

	httpRequestDuration.WithLabelValues(method, endpoint).Observe(duration)

	if status >= 400 {
		errorsTotal.WithLabelValues(method, endpoint, statusCode).Inc()
	}

	level := slog.LevelInfo

	if status >= 500 {
		level = slog.LevelError
	} else if status >= 400 {
		level = slog.LevelWarn
	}

	span := trace.SpanFromContext(c.Request.Context())
	traceID := span.SpanContext().TraceID().String()

	slog.Log(c.Request.Context(), level, "HTTP request",
		"method", c.Request.Method,
		"endpoint", c.Request.URL.Path,
		"status", status,
		"duration", time.Since(start).String(),
		"trace_id", traceID,
	)
}

func main() {
	handler := slog.NewJSONHandler(os.Stdout, nil)
	logger := slog.New(handler).With("service_name", "notification")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	registerInConsul()
	connectRabbitMQ()

	subscribeToQueue("order_paid", func(ctx context.Context, body []byte) {
		ctx, span := otel.Tracer("notification").Start(
			ctx,
			"send_notification",
			trace.WithSpanKind(trace.SpanKindInternal),
		)
		defer span.End()

		traceID := trace.SpanContextFromContext(ctx).TraceID().String()
		var event PaymentCompletedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			slog.Error("Ошибка парсинга OrderPaid", "error", err, "trace_id", traceID)
			return
		}

		slog.Info("Успех! Оплата по заказу прошла", "order_id", event.OrderID, "transaction_id", event.TransactionID, "trace_id", traceID)
		slog.Info("Отправлено уведомление клиенту: заказ успешно оплачен", "order_id", event.OrderID, "trace_id", traceID)
	})

	subscribeToQueue("order_cancelled", func(ctx context.Context, body []byte) {
		ctx, span := otel.Tracer("notification").Start(
			ctx,
			"send_notification",
			trace.WithSpanKind(trace.SpanKindInternal),
		)
		defer span.End()

		traceID := trace.SpanContextFromContext(ctx).TraceID().String()
		var event OrderCancelledEvent
		if err := json.Unmarshal(body, &event); err != nil {
			slog.Error("Ошибка парсинга OrderCancelled", "error", err, "trace_id", traceID)
			return
		}

		slog.Warn("Отмена! Заказ не оплачен", "order_id", event.OrderID, "trace_id", traceID)
		slog.Info("Отправлено уведомление клиенту: заказ отменен", "order_id", event.OrderID, "trace_id", traceID)
	})

	r := gin.New()
	r.Use(otelgin.Middleware("notification"))
	r.Use(loggingMiddleware)
	r.Use(gin.Recovery())

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8087"
	}

	r.Run(":" + port)
}
