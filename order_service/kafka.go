package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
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
	log.Printf("Kafka Writer готов к работе (топик: %s)", kafkaTopic)
}

func publishToKafka(e Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}

	log.Printf("ПОПЫТКА ОТПРАВИТЬ В КАФКУ %s", e.EventType)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err = kafkaWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.OrderID),
		Value: data,
	})

	if err != nil {
		log.Printf("Ошибка отправки в Kafka: %v", err)
		return err
	}
	log.Printf("ОТПРАВЛЕНО В КАФКА %s", e.EventType)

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
		log.Println("Kafka reader запущен")

		for { // Бесконечный цикл чтения
			msg, err := reader.ReadMessage(context.Background())
			if err != nil {
				log.Printf("Ошибка чтения из Kafka: %v", err)
				time.Sleep(2 * time.Second) // Если кафка упал, то ждем и пробуем через время снова
				continue
			}

			var event Event
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				log.Printf("Ошибка парсинга события из Kafka: %v", err)
				continue
			}

			updateReadModel(event)
			log.Printf("Проекция обновлена: заказ %s, событие %s", event.OrderID, event.EventType)
		}
	}()
}
