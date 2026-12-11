package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var rabbitConn *amqp.Connection
var rabbitChannel *amqp.Channel

// Только те структуры, которые Notification читает
type PaymentCompletedEvent struct {
	OrderID       string `json:"orderId"`
	TransactionID string `json:"transactionId"`
}

type OrderCancelledEvent struct {
	OrderID string `json:"orderId"`
}

func connectRabbitMQ() {
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}

	var err error
	for i := 0; i < 10; i++ {
		rabbitConn, err = amqp.Dial(url)
		if err == nil {
			break
		}
		slog.Warn("Попытка подключения к RabbitMQ", "attempt", i+1)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		slog.Error("Не удалось подключиться к RabbitMQ", "error", err)
		os.Exit(1)
	}

	rabbitChannel, err = rabbitConn.Channel()
	if err != nil {
		slog.Error("Не удалось создать канал", "error", err)
		os.Exit(1)
	}

	// Объявляем только те очереди, которые читаем
	declareQueue("order_paid")
	declareQueue("order_cancelled")

	slog.Info("Подключено к RabbitMQ")
}

func declareQueue(name string) {
	_, err := rabbitChannel.QueueDeclare(name, true, false, false, false, nil)
	if err != nil {
		slog.Error("Ошибка объявления очереди", "error", err)
		os.Exit(1)
	}
}

// publishEvent нет
// Notification только читает

func subscribeToQueue(queueName string, handler func(context.Context, []byte)) {
	msgs, err := rabbitChannel.Consume(queueName, "", true, false, false, false, nil)
	if err != nil {
		slog.Error("Ошибка подписки", "error", err)
		os.Exit(1)
	}

	go func() {
		for msg := range msgs {
			func() {
				carrier := propagation.MapCarrier{}

				for key, value := range msg.Headers {
					if str, ok := value.(string); ok {
						carrier[key] = str
					}
				}

				ctx := otel.GetTextMapPropagator().Extract(
					context.Background(),
					carrier,
				)

				ctx, span := otel.Tracer("notification").Start(
					ctx,
					"consume_"+queueName,
					trace.WithSpanKind(trace.SpanKindConsumer),
				)
				defer span.End()

				traceID := span.SpanContext().TraceID().String()

				slog.Info("Получено сообщение из RabbitMQ", "queue", queueName,
					"body", string(msg.Body),
					"trace_id", traceID)

				handler(ctx, msg.Body)
			}()
		}
	}()
}
