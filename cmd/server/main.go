package main

import (
	"fmt"
	"net/http"

	"github.com/Atharva7007/go-log-ingestor/internal/api"
	"github.com/Atharva7007/go-log-ingestor/internal/producer"
	"github.com/Atharva7007/go-log-ingestor/internal/worker"
	"github.com/go-chi/chi/v5"
)

func main() {

	const (
		WorkerCount = 5
		QueueSize   = 100
		Port        = ":8080"
		brokerUrl   = "localhost:9092"
		topicName   = "app-logs"
	)

	fmt.Println("Starting Log Ingestion Service...")

	kafkaProducer := producer.NewKafkaProducer(brokerUrl, topicName)
	defer kafkaProducer.Close()

	workerPool := worker.NewWorkerPool(WorkerCount, QueueSize, kafkaProducer)
	workerPool.Start()
	fmt.Printf("Worker Pool started with %d workers\n", WorkerCount)

	logHandler := api.NewLogHandler(workerPool)

	router := chi.NewRouter()
	router.Post("/ingest", logHandler.HandleIngest)

	fmt.Printf("Server listening on port %s\n", Port)
	if err := http.ListenAndServe(Port, router); err != nil {
		fmt.Println("Server failed to start:", err)
	}
}
