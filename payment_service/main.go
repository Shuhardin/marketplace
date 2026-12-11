package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	pb "payment_service/proto"

	"github.com/hashicorp/consul/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// Функция регистрации в Consul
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
		name = "payment"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8086"
	}

	registration := &api.AgentServiceRegistration{
		ID:      name,
		Name:    "payment",
		Address: name,
		Port:    8086,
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

type paymentGRPCServer struct {
	pb.UnimplementedPaymentServiceServer
}

func (s *paymentGRPCServer) CheckPaymentStatus(ctx context.Context, req *pb.PaymentRequest) (*pb.PaymentResponse, error) {
	slog.Info("gRPC запрос", "order_id", req.OrderId, "simulate_failure", req.SimulateFailure)

	//имитация сбоя
	if req.SimulateFailure {
		slog.Error("Сбой Payment", "order_id", req.OrderId)
		return nil, status.Error(codes.Unavailable, "Payment_service временно недоступен")
	}

	//успешный ответ
	return &pb.PaymentResponse{
		TransactionId: "txn-" + req.OrderId,
		Status:        "SUCCESS",
		Message:       "Платеж прошел успешно",
	}, nil
}

func startGRPCServer() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		slog.Error("Ошибка подключения", "error", err)
		os.Exit(1)
	}

	s := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	pb.RegisterPaymentServiceServer(s, &paymentGRPCServer{})

	slog.Info("gRPC сервер запущен на :50051")

	go func() {
		if err := s.Serve(lis); err != nil {
			slog.Error("Ошибка подключения", "error", err)
			os.Exit(1)
		}
	}()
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
	logger := slog.New(handler).With("service_name", "payment")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	registerInConsul()
	connectRabbitMQ()
	startGRPCServer()

	//подписка на очередь OrderCreated
	subscribeToQueue("order_created", func(ctx context.Context, body []byte) {
		ctx, span := otel.Tracer("payment").Start(
			ctx,
			"process_payment",
			trace.WithSpanKind(trace.SpanKindInternal),
		)
		defer span.End()

		traceID := trace.SpanContextFromContext(ctx).TraceID().String()
		var event OrderCreatedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			slog.Error("Ошибка парсинга json OrderCreated", "error", err, "trace_id", traceID)
			return
		}

		slog.Info("Обработка заказа", "order_id", event.OrderID, "total_amount", event.TotalAmount, "trace_id", traceID)

		//имитация оплаты
		//если сумма <= 0, то будет ошибка
		//иначе 70% вероятность успеха
		if event.TotalAmount <= 0 {
			slog.Warn("Оплата заказа не прошла, сумма <= 0", "order_id", event.OrderID, "trace_id", traceID)
			publishEvent(ctx, "payment_failed", PaymentFailedEvent{
				OrderID: event.OrderID,
				Reason:  "Сумма заказа <= 0",
			})
			return
		}

		if rand.Intn(100) < 70 {
			slog.Info("Оплата заказа прошла успешно", "order_id", event.OrderID, "trace_id", traceID)
			publishEvent(ctx, "payment_completed", PaymentCompletedEvent{
				OrderID:       event.OrderID,
				TransactionID: uuid.New().String(),
			})
		} else {
			slog.Warn("Оплата заказа не прошла", "order_id", event.OrderID, "trace_id", traceID)
			publishEvent(ctx, "payment_failed", PaymentFailedEvent{
				OrderID: event.OrderID,
				Reason:  "Оплата не прошла, попробуйте снова",
			})
		}
	})

	r := gin.New()
	r.Use(otelgin.Middleware("payment"))
	r.Use(loggingMiddleware)
	r.Use(gin.Recovery())

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8086"
	}

	r.Run(":" + port)
}
