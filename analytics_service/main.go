package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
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

func main() {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	if len(brokers) == 0 || brokers[0] == "" {
		brokers = []string{"kafka:9092"}
	}

	go consumeKafka(brokers)

	r := gin.Default()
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
	log.Printf("Analytics Service запущен на :%s", port)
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

	log.Println("Analytics consumer запущен")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Ошибка чтения Kafka: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		var event struct {
			OrderID   string          `json:"orderId"`
			EventType string          `json:"eventType"`
			Payload   json.RawMessage `json:"payload"`
		}

		if err := json.Unmarshal(msg.Value, &event); err != nil {
			continue
		}

		processEvent(event.OrderID, event.EventType, event.Payload)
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
		orderAmounts[orderID] = p.TotalAmount
		stats.AverageAmount = calculateAverage()

	case "OrderPaid":
		stats.PaidCount++
		stats.TotalPaidSum += orderAmounts[orderID]

	case "OrderCancelled":
		stats.CancelledCount++
	}
	log.Printf("Аналитика обновлена: %+v", stats)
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
