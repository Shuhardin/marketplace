package main

import (
	"context"
	"encoding/json"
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

type OrderItem struct {
	ProductID string `json:"productId"`
	Quantity  int    `json:"quantity"`
}

type OrderCreatedEvent struct { //событие создание заказа
	OrderID     string      `json:"orderId"`
	UserID      string      `json:"userId"`
	Items       []OrderItem `json:"items"`
	TotalAmount float64     `json:"totalAmount"`
	CreatedAt   string      `json:"createdAt"`
}

type PaymentCompletedEvent struct { //успешно выполнена оплата
	OrderID       string `json:"orderId"`
	TransactionID string `json:"transactionId"`
}

type PaymentFailedEvent struct { //операция оплаты провалена
	OrderID string `json:"orderId"`
	Reason  string `json:"reason"`
}

func connectRabbitMQ() { //подключение к RabbitMQ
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

	rabbitChannel, err = rabbitConn.Channel() //создание канала связи в туннеле Conn
	if err != nil {
		slog.Error("Не удалось подключить канал", "error", err)
		os.Exit(1)
	}

	//объявление очередей
	declareQueue("order_created")
	declareQueue("payment_completed")
	declareQueue("payment_failed")

	slog.Info("Подключено к RabbitMQ")
}

// объявление очереди
// если очереди нет, то она создается
// а если она есть, то ничего не происходит
func declareQueue(name string) {
	_, err := rabbitChannel.QueueDeclare(
		name,  //имя очереди
		true,  //сохранение при перезапуске
		false, //auto-delete
		false, //exclusive доступа всем
		false, //no wait ждем подтверждения
		nil,   //доп параметры
	)
	if err != nil {
		slog.Error("Ошибка объявления очереди", "error", err)
		os.Exit(1)
	}
}

func publishEvent(ctx context.Context, queueName string, event interface{}) {
	ctx, span := otel.Tracer("payment").Start(
		ctx,
		"publish_"+queueName,
		trace.WithSpanKind(trace.SpanKindProducer),
	)
	defer span.End()

	traceID := span.SpanContext().TraceID().String()

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	headers := amqp.Table{}

	for key, value := range carrier {
		headers[key] = value
	}

	body, err := json.Marshal(event)
	if err != nil {
		slog.Error("Ошибка сериализации", "error", err,
			"trace_id", traceID)
		return
	}

	err = rabbitChannel.Publish(
		"",        //exchange
		queueName, //routing key имя очереди
		false,     //mandatory подтверждение
		false,     //immediate немедленная доставка
		amqp.Publishing{ //сообщение для отправки
			ContentType: "application/json",
			Body:        body,
			Headers:     headers,
		},
	)
	if err != nil {
		slog.Error("Ошибка публикации", "error", err,
			"trace_id", traceID)
		return
	}

	slog.Info("Опубликовано", "queue", queueName,
		"body", string(body),
		"trace_id", traceID)
}

func subscribeToQueue(queueName string, handler func(context.Context, []byte)) {
	msgs, err := rabbitChannel.Consume( //метод канала
		queueName, //имя очереди
		"",        //consumer tag
		true,      //auto-ack
		false,     // exclucive
		false,     //no local
		false,     //no wait
		nil,       //args
	)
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

				ctx, span := otel.Tracer("payment").Start(
					ctx,
					"consume_"+queueName,
					trace.WithSpanKind(trace.SpanKindConsumer),
				)
				defer span.End()

				traceID := span.SpanContext().TraceID().String()

				slog.Info("Получено", "queue", queueName,
					"body", string(msg.Body),
					"trace_id", traceID)

				handler(ctx, msg.Body)
			}()
		}
	}()
}
