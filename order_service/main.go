package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	pb "order_service/proto"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/hashicorp/consul/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type OrderItem struct {
	ProductID string  `json:"product_id" binding:"required"`
	Quantity  int     `json:"quantity" binding:"required"`
	Price     float64 `json:"price"`
}

type Order struct {
	ID            string      `json:"id"`
	UserID        string      `json:"user_id" binding:"required"`
	CreatedAt     string      `json:"created_at"`
	Items         []OrderItem `json:"items" binding:"required"`
	Status        string      `json:"status"`
	TotalAmount   float64     `json:"total_amount"`
	TransactionID string      `json:"transaction_id"`
}

var orders = make(map[string]Order)
var ordersMutex sync.Mutex

var instanceID = os.Getenv("INSTANCE_NAME")

func getOrders(c *gin.Context) { //заказы пользователя
	var userID = c.Query("userId")
	if userID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "обязателен userID"})
		return
	}

	ordersMutex.Lock()
	defer ordersMutex.Unlock()

	var list = make([]Order, 0)
	for _, o := range orders {
		if userID == o.UserID {
			list = append(list, o)
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"instance_id": instanceID,
		"orders":      list,
		"count":       len(list),
	})
}

func getOrder(c *gin.Context) { //заказ по ID
	id := c.Param("id")

	ordersMutex.Lock()
	defer ordersMutex.Unlock()

	order, exists := orders[id]
	if !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "нет такого заказа"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"instance_id": instanceID,
		"order":       order,
	})
}

func createOrder(c *gin.Context) {
	var order Order
	if err := c.ShouldBindJSON(&order); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "user_id и items обязательны"})
		return
	}

	order.ID = uuid.New().String()
	order.CreatedAt = time.Now().Format(time.RFC3339)
	order.Status = "PENDING"

	order.TotalAmount = 0
	for _, item := range order.Items {
		order.TotalAmount += item.Price * float64(item.Quantity)
	}

	ordersMutex.Lock()
	orders[order.ID] = order
	ordersMutex.Unlock()

	publishEvent("order_created", OrderCreatedEvent{
		OrderID:     order.ID,
		UserID:      order.UserID,
		Items:       order.Items,
		TotalAmount: order.TotalAmount,
		CreatedAt:   order.CreatedAt,
	})

	c.JSON(http.StatusCreated, gin.H{
		"instance_id": instanceID,
		"message":     "Заказ создан",
		"order":       order,
	})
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
		log.Println("Не удалось подключиться к Consul:", err)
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
		log.Println("Ошибка регистрации в Consul:", err)
		return
	}

	log.Println("Зарегистрирован в Consul как", name)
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
			log.Println("CBState: HALF-OPEN")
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
			log.Println("CBState: OPEN")
		}
	} else {
		if cb.state == StateHalfOpen {
			cb.state = StateClosed
			cb.failures = 0
			log.Println("CBState: CLOSED")
		}
		cb.failures = 0
	}
	return res, err
}

// gRPC клиент
var cb = NewCircuitBreaker()
var grpcClient pb.PaymentServiceClient

func initGRPCClient() {
	conn, err := grpc.NewClient("payment:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Не удалось подключиться к gRPC: %v", err)
	}
	grpcClient = pb.NewPaymentServiceClient(conn)
	log.Println("gRPC-клиент подключен к :50051")
}

// http эндпоинт
func checkPayment(c *gin.Context) {
	orderID := c.Param("orderId")
	simulate := c.Query("fail") == "true"

	res, err := cb.Execute(func() (interface{}, error) {
		return grpcClient.CheckPaymentStatus(context.Background(), &pb.PaymentRequest{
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

func main() {
	registerInConsul()
	connectRabbitMQ()
	initGRPCClient()
	//подписка на PaymentCompleted
	subscribeToQueue("payment_completed", func(body []byte) {
		var event PaymentCompletedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			log.Println("Ошибка парсинга PaymentCompleted:", err)
			return
		}

		ordersMutex.Lock()
		if order, ok := orders[event.OrderID]; ok {
			order.Status = "CONFIRMED"
			order.TransactionID = event.TransactionID
			orders[event.OrderID] = order
			log.Printf("Заказ %s CONFIRMED\n", event.OrderID)
		}
		ordersMutex.Unlock()
	})

	//подписка на PaymentFailed (компенсация)
	subscribeToQueue("payment_failed", func(body []byte) {
		var event PaymentFailedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			log.Println("Ошибка парсинга PaymentCompleted:", err)
			return
		}

		ordersMutex.Lock()
		if order, ok := orders[event.OrderID]; ok {
			order.Status = "CANCELLED"
			orders[event.OrderID] = order
			log.Printf("Заказ %s CANCELLED по причине %s\n", event.OrderID, event.Reason)
		}
		ordersMutex.Unlock()

		publishEvent("order_cancelled", map[string]string{
			"orderId": event.OrderID,
		})
	})

	r := gin.Default()

	r.GET("/health", healthCheck)
	r.GET("/api/orders", getOrders)
	r.GET("/api/orders/:id", getOrder)
	r.POST("/api/orders", createOrder)

	r.GET("/check-payment/:orderId", checkPayment)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8084"
	}

	r.Run(":" + port)
}
