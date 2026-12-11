package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	pb "order_service/proto"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/hashicorp/consul/api"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type OrderItem struct {
	ProductID string  `json:"product_id" binding:"required"`
	Quantity  int     `json:"quantity" binding:"required"`
	Price     float64 `json:"price"`
}

var instanceID = os.Getenv("INSTANCE_NAME")

func getOrders(c *gin.Context) { //заказы пользователя
	var userID = c.Query("userId")
	if userID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "обязателен userID"})
		return
	}

	list := getOrdersByUser(userID)

	c.JSON(http.StatusOK, gin.H{
		"instance_id": instanceID,
		"orders":      list,
		"count":       len(list),
	})
}

func getOrder(c *gin.Context) { //заказ по ID
	id := c.Param("id")

	order, exists := getOrderFromReadModel(id)
	if !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "нет такого заказа"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"instance_id": instanceID,
		"order":       order,
	})
}

// Демо-эндпоинт для проверки сырых событий из ES для отчета
func getOrderEvents(c *gin.Context) {
	id := c.Param("id")
	events := loadEvents(id)
	c.JSON(http.StatusOK, gin.H{
		"order_id": id,
		"count":    len(events),
		"events":   events,
	})
}

func createOrder(c *gin.Context) {
	ctx, span := otel.Tracer("order").Start(
		c.Request.Context(),
		"create_order",
		trace.WithSpanKind(trace.SpanKindInternal),
	)
	defer span.End()

	role := c.GetHeader("X-User-Role")
	if role != "user" && role != "admin" {
		c.JSON(http.StatusForbidden, gin.H{"error": "Нет прав на создание заказа"})
		return
	}

	// Временная структура для парсинга запроса
	var req struct {
		UserID string      `json:"user_id" binding:"required"`
		Items  []OrderItem `json:"items" binding:"required"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "user_id и items обязательны"})
		return
	}

	orderID := uuid.New().String()
	createdAt := time.Now().Format(time.RFC3339)

	var total float64
	for _, item := range req.Items {
		total += item.Price * float64(item.Quantity)
	}

	payload := map[string]interface{}{
		"userId":      req.UserID,
		"items":       req.Items,
		"totalAmount": total,
		"createdAt":   createdAt,
	}

	if err := EmitEvent(ctx, orderID, EventOrderCreated, payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	}

	publishEvent(ctx, "order_created", OrderCreatedEvent{
		OrderID:     orderID,
		UserID:      req.UserID,
		Items:       req.Items,
		TotalAmount: total,
		CreatedAt:   createdAt,
	})

	c.JSON(http.StatusCreated, gin.H{
		"instance_id": instanceID,
		"message":     "Заказ создан",
		"order":       orderID,
	})
}

func payOrder(c *gin.Context) {
	orderID := c.Param("id")

	payload := map[string]interface{}{
		"transactionId": "manual-tx-" + uuid.New().String()[:8],
	}

	if err := EmitEvent(c.Request.Context(), orderID, EventOrderPaid, payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Заказ оплачен", "order_id": orderID})
}

func cancelOrder(c *gin.Context) {
	orderID := c.Param("id")

	if err := EmitEvent(c.Request.Context(), orderID, EventOrderCancelled, map[string]interface{}{}); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "Заказ отменен", "order_id": orderID})
}

func healthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "OK"})
}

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
		name = "order-local"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8084"
	}

	registration := &api.AgentServiceRegistration{
		ID:      name,
		Name:    "order",
		Address: name,
		Port:    8084,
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

type CBState int

const (
	StateClosed CBState = iota
	StateOpen
	StateHalfOpen
)

type CircuitBreaker struct {
	mu           sync.Mutex
	state        CBState
	failures     int
	maxFailures  int
	resetTimeout time.Duration
	lastFailTime time.Time
}

func NewCircuitBreaker() *CircuitBreaker {
	return &CircuitBreaker{
		state:        StateClosed,
		maxFailures:  3,
		resetTimeout: 5 * time.Second,
	}
}

func (cb *CircuitBreaker) Execute(fn func() (interface{}, error)) (interface{}, error) {
	cb.mu.Lock()
	//проверка состояний
	if cb.state == StateOpen {
		if time.Since(cb.lastFailTime) > cb.resetTimeout {
			cb.state = StateHalfOpen
			slog.Info("Circuit Breaker", "state", "HALF-OPEN")
		} else {
			cb.mu.Unlock()
			return nil, errors.New("CB is OPEN")
		}
	}
	cb.mu.Unlock()

	res, err := fn()
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.failures++
		cb.lastFailTime = time.Now()
		if cb.failures >= cb.maxFailures || cb.state == StateHalfOpen {
			cb.state = StateOpen
			slog.Warn("Circuit Breaker", "state", "OPEN")
		}
	} else {
		if cb.state == StateHalfOpen {
			cb.state = StateClosed
			cb.failures = 0
			slog.Info("Circuit Breaker", "state", "CLOSED")
		}
		cb.failures = 0
	}
	return res, err
}

// gRPC клиент
var cb = NewCircuitBreaker()
var grpcClient pb.PaymentServiceClient

func initGRPCClient() {
	conn, err := grpc.NewClient("payment:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		slog.Error("Не удалось подключиться к gRPC", "error", err)
		os.Exit(1)
	}
	grpcClient = pb.NewPaymentServiceClient(conn)
	slog.Info("gRPC-клиент подключен к :50051")
}

// http эндпоинт
func checkPayment(c *gin.Context) {
	orderID := c.Param("orderId")
	simulate := c.Query("fail") == "true"

	res, err := cb.Execute(func() (interface{}, error) {
		return grpcClient.CheckPaymentStatus(c.Request.Context(), &pb.PaymentRequest{
			OrderId:         orderID,
			Amount:          100,
			SimulateFailure: simulate,
		})
	})

	if err != nil {
		c.JSON(http.StatusOK, gin.H{
			"transaction_id": "fallback-tx",
			"status":         "PROCESSING",
			"message":        "Платежная система временно недоступна, попробуйте позже",
		})
		return
	}

	c.JSON(http.StatusOK, res)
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
	logger := slog.New(handler).With("service_name", "order")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	// Инициализация кафки
	kafkaBrokers := []string{os.Getenv("KAFKA_BROKERS")}
	if kafkaBrokers[0] == "" {
		kafkaBrokers = []string{"kafka:9092"}
	}
	InitKafkaProducer(kafkaBrokers)
	StartProjectionWorker(kafkaBrokers)

	registerInConsul()
	connectRabbitMQ()
	initGRPCClient()
	//подписка на PaymentCompleted
	subscribeToQueue("payment_completed", func(ctx context.Context, body []byte) {
		traceID := trace.SpanContextFromContext(ctx).TraceID().String()
		var event PaymentCompletedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			slog.Error("Ошибка парсинга PaymentCompleted", "error", err, "trace_id", traceID)
			return
		}

		err := EmitEvent(ctx, event.OrderID, EventOrderPaid, map[string]interface{}{
			"transactionId": event.TransactionID,
		})
		if err != nil {
			slog.Error("Не удалось подтвердить оплату", "order_id", event.OrderID, "error", err, "trace_id", traceID)
		} else {
			slog.Info("Заказ подтвержден через сагу", "order_id", event.OrderID, "trace_id", traceID)
			publishEvent(ctx, "order_paid", event)
		}
	})

	//подписка на PaymentFailed (компенсация)
	subscribeToQueue("payment_failed", func(ctx context.Context, body []byte) {
		traceID := trace.SpanContextFromContext(ctx).TraceID().String()
		var event PaymentFailedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			slog.Error("Ошибка парсинга PaymentCompleted", "error", err, "trace_id", traceID)
			return
		}

		err := EmitEvent(ctx, event.OrderID, EventOrderCancelled, map[string]interface{}{
			"reason": event.Reason,
		})
		if err != nil {
			slog.Error("Не удалось отменить заказ", "order_id", event.OrderID, "error", err, "trace_id", traceID)
		} else {
			slog.Warn("Заказ отменен через сагу", "order_id", event.OrderID, "trace_id", traceID)
			publishEvent(ctx, "order_cancelled", map[string]string{
				"orderId": event.OrderID,
			})
		}
	})

	r := gin.New()
	r.Use(otelgin.Middleware("order"))
	r.Use(loggingMiddleware)
	r.Use(gin.Recovery())

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/health", healthCheck)

	//Чтение
	r.GET("/api/orders", getOrders)
	r.GET("/api/orders/:id", getOrder)
	r.GET("/api/orders/:id/events", getOrderEvents)

	//Запись
	r.POST("/api/orders", createOrder)
	r.POST("/api/orders/:id/pay", payOrder)
	r.POST("/api/orders/:id/cancel", cancelOrder)

	r.GET("/check-payment/:orderId", checkPayment)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8084"
	}

	r.Run(":" + port)
}
