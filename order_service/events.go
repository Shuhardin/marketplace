package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

// Модель для записи
type Event struct {
	EventID   string          `json:"eventId"`
	OrderID   string          `json:"orderId"`
	EventType string          `json:"eventType"`
	Payload   json.RawMessage `json:"payload"`
	Timestamp string          `json:"timestamp"`
	Version   int             `json:"version"`
}

const (
	EventOrderCreated   = "OrderCreated"
	EventOrderPaid      = "OrderPaid"
	EventOrderCancelled = "OrderCancelled"
)

const (
	StatusCreated   = "CREATED"
	StatusPaid      = "PAID"
	StatusCancelled = "CANCELLED"
)

var eventStore = make(map[string][]Event)
var eventStoreMutex sync.RWMutex

func saveEvent(event Event) {
	eventStoreMutex.Lock()
	defer eventStoreMutex.Unlock()

	eventStore[event.OrderID] = append(eventStore[event.OrderID], event)
}

func loadEvents(orderId string) []Event {
	eventStoreMutex.RLock()
	defer eventStoreMutex.RUnlock()

	return eventStore[orderId]
}

type Order struct {
	ID            string      `json:"id"`
	UserID        string      `json:"user_id" binding:"required"`
	CreatedAt     string      `json:"created_at"`
	Items         []OrderItem `json:"items" binding:"required"`
	Status        string      `json:"status"`
	TotalAmount   float64     `json:"total_amount"`
	TransactionID string      `json:"transaction_id"`
	Version       int         `json:"version"`
}

func (o *Order) apply(event Event) {
	switch event.EventType {
	case EventOrderCreated:
		var p struct {
			UserID      string      `json:"userId"`
			Items       []OrderItem `json:"items"`
			TotalAmount float64     `json:"totalAmount"`
			CreatedAt   string      `json:"createdAt"`
		}
		_ = json.Unmarshal(event.Payload, &p)

		o.ID = event.OrderID
		o.UserID = p.UserID
		o.Items = p.Items
		o.TotalAmount = p.TotalAmount
		o.CreatedAt = p.CreatedAt
		o.Status = StatusCreated

	case EventOrderPaid:
		var p struct {
			TransactionID string `json:"transactionId"`
		}
		_ = json.Unmarshal(event.Payload, &p)

		o.TransactionID = p.TransactionID
		o.Status = StatusPaid

	case EventOrderCancelled:
		o.Status = StatusCancelled
	}
	o.Version = event.Version
}

func Rehydrate(events []Event) *Order {
	o := &Order{}

	for _, e := range events {
		o.apply(e)
	}

	return o
}

func validateTransition(current *Order, eventType string) error {
	switch eventType {
	case EventOrderCreated:
		if current.Version > 0 {
			return (errors.New("заказ уже создан"))
		}
		return nil

	case EventOrderPaid:
		switch current.Status {
		case StatusPaid:
			return (errors.New("заказ уже оплачен"))
		case StatusCancelled:
			return (errors.New("отмененный заказ нельзя оплатить"))
		default:
			return nil
		}

	case EventOrderCancelled:
		switch current.Status {
		case StatusCancelled:
			return (errors.New("заказ уже отменен"))
		// case StatusPaid:
		// 	return (errors.New("нельзя отменить оплаченный заказ"))
		default:
			return nil
		}
	}
	return errors.New("неизвестное событие")
}

func EmitEvent(ctx context.Context, orderId string, eventType string, payload map[string]interface{}) error {
	traceID := trace.SpanContextFromContext(ctx).TraceID().String()

	current := Rehydrate(loadEvents(orderId))
	if err := validateTransition(current, eventType); err != nil {
		return err
	}

	payloadBytes, _ := json.Marshal(payload)

	event := Event{
		EventID:   uuid.New().String(),
		OrderID:   orderId,
		EventType: eventType,
		Payload:   payloadBytes,
		Timestamp: time.Now().Format(time.RFC3339),
		Version:   current.Version + 1,
	}

	saveEvent(event)
	slog.Info("Событие сохранено в EventStore", "order_id", orderId,
		"trace_id", traceID)

	if err := publishToKafka(ctx, event); err != nil {
		slog.Error("Не удалось отправить сообщение в Kafka", "error", err, "trace_id", traceID)
	}

	return nil
}

// Модель для чтения
type OrderReadModel struct {
	ID            string      `json:"id"`
	UserID        string      `json:"user_id" binding:"required"`
	CreatedAt     string      `json:"created_at"`
	Items         []OrderItem `json:"items" binding:"required"`
	Status        string      `json:"status"`
	TotalAmount   float64     `json:"total_amount"`
	TransactionID string      `json:"transaction_id"`
}

var readModelStore = make(map[string]OrderReadModel)
var readModelStoreMutex sync.RWMutex

func updateReadModel(e Event) {
	readModelStoreMutex.Lock()
	defer readModelStoreMutex.Unlock()

	card, exists := readModelStore[e.OrderID]
	if !exists {
		card.ID = e.OrderID
	}

	switch e.EventType {
	case EventOrderCreated:
		var p struct {
			UserID      string      `json:"userId"`
			Items       []OrderItem `json:"items"`
			TotalAmount float64     `json:"totalAmount"`
			CreatedAt   string      `json:"createdAt"`
		}

		_ = json.Unmarshal(e.Payload, &p)

		card.UserID = p.UserID
		card.Items = p.Items
		card.TotalAmount = p.TotalAmount
		card.CreatedAt = p.CreatedAt
		card.Status = StatusCreated

	case EventOrderCancelled:
		card.Status = StatusCancelled

	case EventOrderPaid:
		var p struct {
			TransactionID string `json:"transactionId"`
		}
		_ = json.Unmarshal(e.Payload, &p)

		card.TransactionID = p.TransactionID
		card.Status = StatusPaid
	}

	readModelStore[e.OrderID] = card
	slog.Info("readModelStore обновлен")
}

func getOrderFromReadModel(orderId string) (OrderReadModel, bool) {
	readModelStoreMutex.RLock()
	defer readModelStoreMutex.RUnlock()

	card, ok := readModelStore[orderId]
	return card, ok
}

func getOrdersByUser(userId string) []OrderReadModel {
	readModelStoreMutex.RLock()
	defer readModelStoreMutex.RUnlock()

	var orders []OrderReadModel

	for _, card := range readModelStore {
		if card.UserID == userId {
			orders = append(orders, card)
		}
	}

	return orders
}
