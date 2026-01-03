package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Atharva7007/go-log-ingestor/internal/types"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func main() {
	conn, err := pgx.Connect(context.Background(), "postgres://user:password@localhost:5432/logs_db")

	if err != nil {
		panic("Failed to connect to database: " + err.Error())
	}
	fmt.Println("Connected to database successfully!")
	defer conn.Close(context.Background())

	kafkaReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "app-logs",
		GroupID: "my-group-1",
	})

	defer kafkaReader.Close()

	for {
		msg, err := kafkaReader.ReadMessage(context.Background())

		if err != nil {
			fmt.Println("Error reading message from Kafka:", err)
			continue
		}
		var job types.LogJob
		err = json.Unmarshal(msg.Value, &job)
		if err != nil {
			fmt.Printf("Failed to unmarshal: %v\n", err)
			continue
		}

		_, err = conn.Exec(context.Background(),
			"INSERT INTO logs (request_id, level, message) VALUES ($1, $2, $3)",
			job.ID, job.Level, job.Message)

		if err != nil {
			fmt.Printf("Failed to insert: %v\n", err)
		} else {
			fmt.Println("Saved to DB!")
		}
	}
}
