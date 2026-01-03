package producer

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaProducer struct {
	Writer *kafka.Writer
}

func NewKafkaProducer(brokerUrl string, topic string) *KafkaProducer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokerUrl),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    10,
		BatchTimeout: 10 * time.Millisecond,
	}
	fmt.Printf("Connected to Kafka at %s (Topic: %s)\n", brokerUrl, topic)

	return &KafkaProducer{Writer: w}
}

func (k *KafkaProducer) Push(ctx context.Context, key, value string) error {
	err := k.Writer.WriteMessages(
		ctx,
		kafka.Message{
			Key:   []byte(key),
			Value: []byte(value),
		},
	)
	if err != nil {
		return fmt.Errorf("Failed to write message: %w", err)
	}
	return nil
}

func (k *KafkaProducer) Close() error {
	return k.Writer.Close()
}
