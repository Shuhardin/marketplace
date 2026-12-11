package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Структура для ответа
type Summary struct {
	TotalOrders    int     `json:"total_orders"`
	TotalPaidSum   float64 `json:"total_paid_sum"`
	CreatedCount   int     `json:"created_count"`
	PaidCount      int     `json:"paid_count"`
	CancelledCount int     `json:"cancelled_count"`
	AverageAmount  float64 `json:"average_amount"`
}

var (
	statsMu sync.Mutex
	stats   Summary
	// Храним суммы заказов по ID, чтобы при оплате знать, сколько прибавить к общей сумме
	orderAmounts = make(map[string]float64)
)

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
	logger := slog.New(handler).With("service_name", "analytics")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	if len(brokers) == 0 || brokers[0] == "" {
		brokers = []string{"kafka:9092"}
	}

	go consumeKafka(brokers)

	r := gin.New()
	r.Use(otelgin.Middleware("analytics"))
	r.Use(loggingMiddleware)
	r.Use(gin.Recovery())

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "OK"}) })

	r.GET("/analytics/summary", func(c *gin.Context) {
		statsMu.Lock()
		defer statsMu.Unlock()
		c.JSON(http.StatusOK, stats)
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8088"
	}
	slog.Info("Analytics Service запущен", "port", port)
	r.Run(":" + port)
}

func consumeKafka(brokers []string) {
	time.Sleep(15 * time.Second) // Ждем прогрев Kafka

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       "orders-events",
		GroupID:     "analytics-group" + uuid.New().String(), // другой GropID
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	slog.Info("Analytics consumer запущен")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Warn("Ошибка чтения Kafka", "error", err)
			time.Sleep(2 * time.Second)
			continue
		}

		func() {
			carrier := propagation.MapCarrier{}

			for _, header := range msg.Headers {
				carrier[header.Key] = string(header.Value)
			}

			ctx := otel.GetTextMapPropagator().Extract(
				context.Background(),
				carrier,
			)

			ctx, span := otel.Tracer("analytics").Start(
				ctx,
				"consume_kafka_event",
				trace.WithSpanKind(trace.SpanKindConsumer),
			)
			defer span.End()

			traceID := span.SpanContext().TraceID().String()

			var event struct {
				OrderID   string          `json:"orderId"`
				EventType string          `json:"eventType"`
				Payload   json.RawMessage `json:"payload"`
			}

			if err := json.Unmarshal(msg.Value, &event); err != nil {
				slog.Error("Ошибка парсинга события из Kafka",
					"error", err,
					"trace_id", traceID)
				return
			}

			processEvent(event.OrderID, event.EventType, event.Payload)

			slog.Info("Событие Kafka обработано",
				"order_id", event.OrderID,
				"event_type", event.EventType,
				"trace_id", traceID)
		}()

	}
}

func processEvent(orderID, eventType string, payload json.RawMessage) {
	statsMu.Lock()
	defer statsMu.Unlock()

	switch eventType {
	case "OrderCreated":
		var p struct {
			TotalAmount float64 `json:"totalAmount"`
		}
		_ = json.Unmarshal(payload, &p)

		stats.TotalOrders++
		stats.CreatedCount++
		ordersCreatedTotal.Inc()
		orderAmounts[orderID] = p.TotalAmount
		stats.AverageAmount = calculateAverage()

	case "OrderPaid":
		stats.PaidCount++
		ordersPaidTotal.Inc()
		stats.TotalPaidSum += orderAmounts[orderID]

	case "OrderCancelled":
		stats.CancelledCount++
		ordersCancelledTotal.Inc()
	}
	slog.Info("Аналитика обновлена", "stats", stats)
}

func calculateAverage() float64 {
	if stats.TotalOrders == 0 {
		return 0
	}
	var sum float64
	for _, amount := range orderAmounts {
		sum += amount
	}
	return sum / float64(stats.TotalOrders)
}
