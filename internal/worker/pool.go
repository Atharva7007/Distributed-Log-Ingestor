package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/Atharva7007/go-log-ingestor/internal/producer"
	"github.com/Atharva7007/go-log-ingestor/internal/types"
)

type WorkerPool struct {
	JobQueue    chan types.LogJob
	WorkerCount int
	wg          sync.WaitGroup
	Producer    *producer.KafkaProducer
}

func NewWorkerPool(count int, bufferSize int, prod *producer.KafkaProducer) *WorkerPool {
	wp := WorkerPool{JobQueue: make(chan types.LogJob, bufferSize), WorkerCount: count, Producer: prod}
	return &wp
}

func (wp *WorkerPool) worker(id int) {
	fmt.Printf("[Worker %d] started working...\n", id)

	for job := range wp.JobQueue {
		fmt.Printf("[Worker %d] Processing Job: %s\n", id, job.Message)

		jobBytes, err := json.Marshal(job)
		if err != nil {
			fmt.Printf("Error marshaling job: %v\n", err)
			continue
		}

		err = wp.Producer.Push(context.Background(), job.ID, string(jobBytes))

		if err != nil {
			fmt.Println("Failed to push to Kafka.")
			fmt.Printf("ERROR: %v\n", err)
			continue
		}
		fmt.Println("Successfully pushed to Kafka!")

		// Simulate a processing task
		time.Sleep(500 * time.Millisecond)

		fmt.Printf("[Worker %d] Finished Job: %s\n", id, job.Message)
	}
	fmt.Printf("[Worker %d] stopped", id)
}

func (wp *WorkerPool) Start() {

	for i := 1; i <= wp.WorkerCount; i++ {
		wp.wg.Go(func() {
			go wp.worker(i)
		})
	}

	wp.wg.Wait()
}

func (wp *WorkerPool) Shutdown() {
	close(wp.JobQueue)
	wp.wg.Wait()
}
