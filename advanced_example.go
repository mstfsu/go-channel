package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	JobsSubmitted atomic.Int64
	JobsCompleted atomic.Int64
	JobsFailed    atomic.Int64
	TotalDuration atomic.Int64
	ActiveWorkers atomic.Int32
	QueueDepth    atomic.Int32
}

func (m *Metrics) RecordJob(duration time.Duration, success bool) {
	m.JobsCompleted.Add(1)
	m.TotalDuration.Add(int64(duration))
	if !success {
		m.JobsFailed.Add(1)
	}
}

func (m *Metrics) AvgDuration() time.Duration {
	completed := m.JobsCompleted.Load()
	if completed == 0 {
		return 0
	}
	return time.Duration(m.TotalDuration.Load() / completed)
}

func (m *Metrics) SuccessRate() float64 {
	completed := m.JobsCompleted.Load()
	if completed == 0 {
		return 0
	}
	failed := m.JobsFailed.Load()
	return float64(completed-failed) / float64(completed) * 100
}

func (m *Metrics) Print() {
	log.Printf("\n📊 Real-time Metrics:")
	log.Printf("   Jobs Submitted:   %d", m.JobsSubmitted.Load())
	log.Printf("   Jobs Completed:   %d", m.JobsCompleted.Load())
	log.Printf("   Jobs Failed:      %d", m.JobsFailed.Load())
	log.Printf("   Success Rate:     %.1f%%", m.SuccessRate())
	log.Printf("   Avg Duration:     %v", m.AvgDuration())
	log.Printf("   Active Workers:   %d", m.ActiveWorkers.Load())
	log.Printf("   Queue Depth:      %d\n", m.QueueDepth.Load())
}

type AdvancedWorkerPool struct {
	*WorkerPool
	metrics *Metrics
}

func NewAdvancedWorkerPool(workerCount, queueSize int) *AdvancedWorkerPool {
	return &AdvancedWorkerPool{
		WorkerPool: NewWorkerPool(workerCount, queueSize),
		metrics:    &Metrics{},
	}
}

func (awp *AdvancedWorkerPool) StartWithMonitoring(monitorInterval time.Duration) {
	awp.Start()
	go awp.monitorMetrics(monitorInterval)
}

func (awp *AdvancedWorkerPool) monitorMetrics(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-awp.ctx.Done():
			return
		case <-ticker.C:
			awp.metrics.Print()
		}
	}
}

func (awp *AdvancedWorkerPool) SubmitWithMetrics(job Job) error {
	awp.metrics.JobsSubmitted.Add(1)
	awp.metrics.QueueDepth.Add(1)

	err := awp.Submit(job)

	if err != nil {
		awp.metrics.QueueDepth.Add(-1)
	}

	return err
}

func (awp *AdvancedWorkerPool) workerWithMetrics(id int) {
	defer awp.wg.Done()

	log.Printf("👷 Worker #%d started\n", id)

	for {
		select {
		case <-awp.ctx.Done():
			log.Printf("👋 Worker #%d shutting down\n", id)
			return

		case job, ok := <-awp.jobs:
			if !ok {
				return
			}

			awp.metrics.QueueDepth.Add(-1)
			awp.metrics.ActiveWorkers.Add(1)

			awp.processJob(id, job)

			awp.metrics.ActiveWorkers.Add(-1)
		}
	}
}

type PriorityJob struct {
	Job
	Priority int
}

type PriorityWorkerPool struct {
	workerCount    int
	highPriority   chan Job
	mediumPriority chan Job
	lowPriority    chan Job
	results        chan Result
	wg             sync.WaitGroup
	ctx            context.Context
	cancel         context.CancelFunc
}

func NewPriorityWorkerPool(workerCount int) *PriorityWorkerPool {
	ctx, cancel := context.WithCancel(context.Background())

	return &PriorityWorkerPool{
		workerCount:    workerCount,
		highPriority:   make(chan Job, 50),
		mediumPriority: make(chan Job, 50),
		lowPriority:    make(chan Job, 50),
		results:        make(chan Result, 100),
		ctx:            ctx,
		cancel:         cancel,
	}
}

func (pwp *PriorityWorkerPool) Start() {
	log.Printf("🚀 Starting priority worker pool with %d workers\n", pwp.workerCount)

	for i := 1; i <= pwp.workerCount; i++ {
		pwp.wg.Add(1)
		go pwp.priorityWorker(i)
	}
}

func (pwp *PriorityWorkerPool) priorityWorker(id int) {
	defer pwp.wg.Done()

	for {
		select {
		case <-pwp.ctx.Done():
			return

		case job := <-pwp.highPriority:
			pwp.processJob(id, job, "HIGH")

		default:
			select {
			case <-pwp.ctx.Done():
				return

			case job := <-pwp.highPriority:
				pwp.processJob(id, job, "HIGH")

			case job := <-pwp.mediumPriority:
				pwp.processJob(id, job, "MEDIUM")

			default:
				select {
				case <-pwp.ctx.Done():
					return

				case job := <-pwp.highPriority:
					pwp.processJob(id, job, "HIGH")

				case job := <-pwp.mediumPriority:
					pwp.processJob(id, job, "MEDIUM")

				case job := <-pwp.lowPriority:
					pwp.processJob(id, job, "LOW")

				case <-time.After(100 * time.Millisecond):
				}
			}
		}
	}
}

func (pwp *PriorityWorkerPool) processJob(workerID int, job Job, priority string) {
	startTime := time.Now()

	log.Printf("⚙️  Worker #%d processing [%s] Job #%d [%s]\n",
		workerID, priority, job.ID, job.Type)

	time.Sleep(time.Duration(rand.Intn(300)+100) * time.Millisecond)

	result := Result{
		JobID:       job.ID,
		ProcessedBy: workerID,
		Success:     true,
		Duration:    time.Since(startTime),
	}

	select {
	case pwp.results <- result:
	case <-pwp.ctx.Done():
	}
}

func (pwp *PriorityWorkerPool) SubmitWithPriority(job Job, priority int) error {
	switch {
	case priority >= 7:
		select {
		case pwp.highPriority <- job:
			return nil
		case <-pwp.ctx.Done():
			return fmt.Errorf("pool shutting down")
		default:
			return fmt.Errorf("high priority queue full")
		}

	case priority >= 4:
		select {
		case pwp.mediumPriority <- job:
			return nil
		case <-pwp.ctx.Done():
			return fmt.Errorf("pool shutting down")
		default:
			return fmt.Errorf("medium priority queue full")
		}

	default:
		select {
		case pwp.lowPriority <- job:
			return nil
		case <-pwp.ctx.Done():
			return fmt.Errorf("pool shutting down")
		default:
			return fmt.Errorf("low priority queue full")
		}
	}
}

func (pwp *PriorityWorkerPool) Shutdown(timeout time.Duration) error {
	log.Printf("\n🛑 Shutting down priority worker pool...\n")

	close(pwp.highPriority)
	close(pwp.mediumPriority)
	close(pwp.lowPriority)

	done := make(chan struct{})
	go func() {
		pwp.wg.Wait()
		close(pwp.results)
		close(done)
	}()

	select {
	case <-done:
		log.Printf("✅ Priority worker pool shut down successfully\n")
		return nil
	case <-time.After(timeout):
		pwp.cancel()
		return fmt.Errorf("shutdown timeout exceeded")
	}
}

func RunAdvancedExample() {
	rand.Seed(time.Now().UnixNano())

	log.Println("\n\n🚀 Starting Advanced Worker Pool Examples\n")
	log.Println("📊 Example 1: Worker Pool with Metrics")
	log.Println("─────────────────────────────────────────────")

	advPool := NewAdvancedWorkerPool(5, 20)
	advPool.StartWithMonitoring(2 * time.Second)

	go func() {
		for result := range advPool.results {
			advPool.metrics.RecordJob(result.Duration, result.Success)
		}
	}()

	for i := 1; i <= 15; i++ {
		job := Job{
			ID:        i,
			Type:      []JobType{FileProcessing, APICall, Computation}[rand.Intn(3)],
			CreatedAt: time.Now(),
		}

		if err := advPool.SubmitWithMetrics(job); err != nil {
			log.Printf("⚠️  Failed to submit job: %v\n", err)
		}

		time.Sleep(200 * time.Millisecond)
	}

	advPool.Shutdown(5 * time.Second)
	advPool.metrics.Print()

	time.Sleep(2 * time.Second)

	log.Println("\n\n🎯 Example 2: Priority-Based Worker Pool")

	prioPool := NewPriorityWorkerPool(3)
	prioPool.Start()

	go func() {
		for range prioPool.results {
		}
	}()

	priorities := []struct {
		priority int
		label    string
	}{
		{9, "CRITICAL"},
		{5, "NORMAL"},
		{2, "LOW"},
		{8, "HIGH"},
		{1, "BACKGROUND"},
	}

	for i, p := range priorities {
		job := Job{
			ID:        i + 1,
			Type:      FileProcessing,
			CreatedAt: time.Now(),
		}

		if err := prioPool.SubmitWithPriority(job, p.priority); err != nil {
			log.Printf("⚠️  Failed to submit %s priority job: %v\n", p.label, err)
		} else {
			log.Printf("📥 Submitted Job #%d with %s priority (%d)\n", job.ID, p.label, p.priority)
		}

		time.Sleep(100 * time.Millisecond)
	}

	time.Sleep(2 * time.Second)
	prioPool.Shutdown(5 * time.Second)

	log.Println("\n🎉 Advanced examples completed!")
}
