package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"

	pb "payment_service/proto"

	"github.com/hashicorp/consul/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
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
		log.Println("Не удалось подключиться к Consul:", err)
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
		log.Println("Ошибка регистрации в Consul:", err)
		return
	}

	log.Println("Зарегистрирован в Consul как", name)
}

type paymentGRPCServer struct {
	pb.UnimplementedPaymentServiceServer
}

func (s *paymentGRPCServer) CheckPaymentStatus(ctx context.Context, req *pb.PaymentRequest) (*pb.PaymentResponse, error) {
	log.Printf("gRPC запрос: order=%s, failure=%v\n", req.OrderId, req.SimulateFailure)

	//имитация сбоя
	if req.SimulateFailure {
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
		log.Fatalf("Ошибка подключения: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterPaymentServiceServer(s, &paymentGRPCServer{})

	log.Println("gRPC сервер запущен на :50051")

	go func() {
		if err := s.Serve(lis); err != nil {
			log.Fatalf("Ошибка подключения: %v", err)
		}
	}()
}

func main() {
	registerInConsul()
	connectRabbitMQ()
	startGRPCServer()

	//подписка на очередь OrderCreated
	subscribeToQueue("order_created", func(body []byte) {
		var event OrderCreatedEvent
		if err := json.Unmarshal(body, &event); err != nil {
			log.Println("Ошибка парсинга json OrderCreated:", err)
			return
		}

		log.Printf("Обработка заказа %s на сумму %.2f\n", event.OrderID, event.TotalAmount)

		//имитация оплаты
		//если сумма <= 0, то будет ошибка
		//иначе 70% вероятность успеха
		if event.TotalAmount <= 0 {
			log.Printf("Оплата заказа %s не прошла, сумма <= 0 \n", event.OrderID)
			publishEvent("payment_failed", PaymentFailedEvent{
				OrderID: event.OrderID,
				Reason:  "Сумма заказа <= 0",
			})
			return
		}

		if rand.Intn(100) < 70 {
			log.Printf("Оплата заказа %s прошла успешно:", event.OrderID)
			publishEvent("payment_completed", PaymentCompletedEvent{
				OrderID:       event.OrderID,
				TransactionID: uuid.New().String(),
			})
		} else {
			log.Printf("Оплата заказа %s не прошла:", event.OrderID)
			publishEvent("payment_failed", PaymentFailedEvent{
				OrderID: event.OrderID,
				Reason:  "Оплата не прошла, попробуйте снова",
			})
		}
	})

	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8086"
	}

	r.Run(":" + port)
}
