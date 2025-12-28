package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

type JobType string

const (
	FileProcessing JobType = "FILE_PROCESSING"
	APICall        JobType = "API_CALL"
	Computation    JobType = "COMPUTATION"
)

type Job struct {
	ID        int
	Type      JobType
	Payload   interface{}
	CreatedAt time.Time
}

type Result struct {
	JobID       int
	Success     bool
	Output      interface{}
	Error       error
	ProcessedBy int
	Duration    time.Duration
}

type WorkerPool struct {
	workerCount int
	jobs        chan Job
	results     chan Result
	wg          sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
}

func NewWorkerPool(workerCount, jobQueueSize int) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())

	return &WorkerPool{
		workerCount: workerCount,
		jobs:        make(chan Job, jobQueueSize),
		results:     make(chan Result, jobQueueSize),
		ctx:         ctx,
		cancel:      cancel,
	}
}

func (wp *WorkerPool) Start() {
	log.Printf("🚀 Starting worker pool with %d workers\n", wp.workerCount)

	for i := 1; i <= wp.workerCount; i++ {
		wp.wg.Add(1)
		go wp.worker(i)
	}

	go wp.collectResults()
}

func (wp *WorkerPool) worker(id int) {
	defer wp.wg.Done()

	log.Printf("👷 Worker #%d started\n", id)

	for {
		select {
		case <-wp.ctx.Done():
			log.Printf("👋 Worker #%d shutting down\n", id)
			return

		case job, ok := <-wp.jobs:
			if !ok {
				log.Printf("👋 Worker #%d: job channel closed\n", id)
				return
			}

			wp.processJob(id, job)
		}
	}
}

func (wp *WorkerPool) processJob(workerID int, job Job) {
	startTime := time.Now()

	log.Printf("⚙️  Worker #%d processing Job #%d [%s]\n", workerID, job.ID, job.Type)

	result := Result{
		JobID:       job.ID,
		ProcessedBy: workerID,
	}

	switch job.Type {
	case FileProcessing:
		result.Output, result.Error = wp.simulateFileProcessing(job)
	case APICall:
		result.Output, result.Error = wp.simulateAPICall(job)
	case Computation:
		result.Output, result.Error = wp.simulateComputation(job)
	default:
		result.Error = fmt.Errorf("unknown job type: %s", job.Type)
	}

	result.Success = result.Error == nil
	result.Duration = time.Since(startTime)

	select {
	case wp.results <- result:
	case <-wp.ctx.Done():
		return
	}
}

func (wp *WorkerPool) simulateFileProcessing(job Job) (interface{}, error) {
	processingTime := time.Duration(rand.Intn(500)+200) * time.Millisecond

	select {
	case <-time.After(processingTime):
		filename := fmt.Sprintf("file_%d.txt", job.ID)
		return map[string]interface{}{
			"filename":     filename,
			"lines_processed": rand.Intn(1000) + 100,
			"size_bytes":     rand.Intn(10000) + 1000,
		}, nil
	case <-wp.ctx.Done():
		return nil, wp.ctx.Err()
	}
}

func (wp *WorkerPool) simulateAPICall(job Job) (interface{}, error) {
	processingTime := time.Duration(rand.Intn(800)+300) * time.Millisecond

	select {
	case <-time.After(processingTime):
		if rand.Float32() < 0.1 {
			return nil, fmt.Errorf("API timeout for job %d", job.ID)
		}

		return map[string]interface{}{
			"status_code": 200,
			"response_time_ms": processingTime.Milliseconds(),
			"data_fetched":    rand.Intn(500) + 50,
		}, nil
	case <-wp.ctx.Done():
		return nil, wp.ctx.Err()
	}
}

func (wp *WorkerPool) simulateComputation(_ Job) (interface{}, error) {
	processingTime := time.Duration(rand.Intn(600)+100) * time.Millisecond

	select {
	case <-time.After(processingTime):
		result := 0
		for i := 0; i < 1000000; i++ {
			result += i
		}

		return map[string]interface{}{
			"computation_result": result,
			"iterations":        1000000,
			"avg_time_per_op":   processingTime.Nanoseconds() / 1000000,
		}, nil
	case <-wp.ctx.Done():
		return nil, wp.ctx.Err()
	}
}

func (wp *WorkerPool) collectResults() {
	successCount := 0
	errorCount := 0
	totalDuration := time.Duration(0)

	for result := range wp.results {
		if result.Success {
			successCount++
			log.Printf("✅ Job #%d completed by Worker #%d (%.2fs)\n",
				result.JobID, result.ProcessedBy, result.Duration.Seconds())
		} else {
			errorCount++
			log.Printf("❌ Job #%d failed by Worker #%d: %v\n",
				result.JobID, result.ProcessedBy, result.Error)
		}

		totalDuration += result.Duration
	}

	if total := successCount + errorCount; total > 0 {
		log.Printf("\n📊 Final Statistics:\n")
		log.Printf("   Total Jobs: %d\n", total)
		log.Printf("   Successful: %d (%.1f%%)\n", successCount, float64(successCount)/float64(total)*100)
		log.Printf("   Failed: %d (%.1f%%)\n", errorCount, float64(errorCount)/float64(total)*100)
		log.Printf("   Avg Processing Time: %.2fs\n", totalDuration.Seconds()/float64(total))
	}
}

func (wp *WorkerPool) Submit(job Job) error {
	select {
	case wp.jobs <- job:
		return nil
	case <-wp.ctx.Done():
		return fmt.Errorf("worker pool is shutting down")
	default:
		return fmt.Errorf("job queue is full")
	}
}

func (wp *WorkerPool) Shutdown(timeout time.Duration) error {
	log.Printf("\n🛑 Initiating graceful shutdown...\n")

	close(wp.jobs)

	done := make(chan struct{})
	go func() {
		wp.wg.Wait()
		close(wp.results)
		close(done)
	}()

	select {
	case <-done:
		log.Printf("✅ All workers shut down successfully\n")
		return nil
	case <-time.After(timeout):
		wp.cancel()
		return fmt.Errorf("shutdown timeout exceeded")
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	const (
		numWorkers      = 5
		numJobs         = 20
		jobQueueSize    = 10
		shutdownTimeout = 30 * time.Second
	)

	log.Println("╔════════════════════════════════════════════╗")
	log.Println("║   Concurrent Job Queue (Worker Pool)      ║")
	log.Println("║   Production-Ready Implementation         ║")
	log.Println("╚════════════════════════════════════════════╝")
	log.Println()

	pool := NewWorkerPool(numWorkers, jobQueueSize)
	pool.Start()

	log.Printf("📥 Submitting %d jobs to the queue...\n\n", numJobs)

	jobTypes := []JobType{FileProcessing, APICall, Computation}

	for i := 1; i <= numJobs; i++ {
		job := Job{
			ID:        i,
			Type:      jobTypes[rand.Intn(len(jobTypes))],
			Payload:   fmt.Sprintf("payload_data_%d", i),
			CreatedAt: time.Now(),
		}

		if err := pool.Submit(job); err != nil {
			log.Printf("⚠️  Failed to submit Job #%d: %v\n", i, err)
		}

		time.Sleep(time.Duration(rand.Intn(100)) * time.Millisecond)
	}

	log.Printf("\n✅ All jobs submitted\n")

	if err := pool.Shutdown(shutdownTimeout); err != nil {
		log.Printf("⚠️  Shutdown warning: %v\n", err)
	}

	log.Println("\n🎉 Program completed successfully")
}
