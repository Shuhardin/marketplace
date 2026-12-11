package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	kafkaTopic   = "orders-events"
	kafkaGroupID = "order-read-model-group"
)

var kafkaWriter *kafka.Writer

func InitKafkaProducer(brokers []string) {
	kafkaWriter = &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  kafkaTopic,
		Balancer:               &kafka.LeastBytes{},
		AllowAutoTopicCreation: true,
	}
	slog.Info("Kafka Writer готов к работе", "topic", kafkaTopic)
}

func publishToKafka(ctx context.Context, e Event) error {
	ctx, span := otel.Tracer("order").Start(
		ctx,
		"publish_"+e.EventType,
		trace.WithSpanKind(trace.SpanKindProducer),
	)
	defer span.End()

	traceID := span.SpanContext().TraceID().String()

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	var headers []kafka.Header

	for key, value := range carrier {
		headers = append(headers, kafka.Header{
			Key:   key,
			Value: []byte(value),
		})
	}

	data, err := json.Marshal(e)
	if err != nil {
		return err
	}

	slog.Info("ПОПЫТКА ОТПРАВИТЬ В КАФКУ", "event_type", e.EventType,
		"trace_id", traceID)

	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	err = kafkaWriter.WriteMessages(ctx, kafka.Message{
		Key:     []byte(e.OrderID),
		Value:   data,
		Headers: headers,
	})

	if err != nil {
		slog.Error("Ошибка отправки в Kafka", "error", err,
			"trace_id", traceID)
		return err
	}
	slog.Info("ОТПРАВЛЕНО В КАФКА", "event_type", e.EventType, "trace_id", traceID)

	return nil
}

func StartProjectionWorker(brokers []string) {
	go func() { // Бесконечный цикл в горутине
		time.Sleep(5 * time.Second) // Даем кафке время проснуться

		reader := kafka.NewReader(kafka.ReaderConfig{ // Создаем читателя
			Brokers:  brokers,
			Topic:    kafkaTopic,
			GroupID:  kafkaGroupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		})
		defer reader.Close()
		slog.Info("Kafka reader запущен")

		for { // Бесконечный цикл чтения
			msg, err := reader.ReadMessage(context.Background())
			if err != nil {
				slog.Error("Ошибка чтения из Kafka", "error", err)
				time.Sleep(2 * time.Second) // Если кафка упал, то ждем и пробуем через время снова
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

				ctx, span := otel.Tracer("order").Start(
					ctx,
					"consume_kafka_event",
					trace.WithSpanKind(trace.SpanKindConsumer),
				)
				defer span.End()

				traceID := span.SpanContext().TraceID().String()

				var event Event
				if err := json.Unmarshal(msg.Value, &event); err != nil {
					slog.Error("Ошибка парсинга события из Kafka",
						"error", err,
						"trace_id", traceID)
					return
				}

				updateReadModel(event)

				slog.Info("Проекция обновлена",
					"order_id", event.OrderID,
					"event_type", event.EventType,
					"trace_id", traceID)
			}()
		}
	}()
}
