package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerPool_BasicFunctionality(t *testing.T) {
	pool := NewWorkerPool(3, 10)

	jobCount := 5
	resultCount := int32(0)

	pool.Start()

	go func() {
		for range pool.results {
			atomic.AddInt32(&resultCount, 1)
		}
	}()

	for i := 1; i <= jobCount; i++ {
		job := Job{
			ID:        i,
			Type:      Computation,
			CreatedAt: time.Now(),
		}
		if err := pool.Submit(job); err != nil {
			t.Fatalf("Failed to submit job %d: %v", i, err)
		}
	}

	time.Sleep(2 * time.Second)

	if err := pool.Shutdown(5 * time.Second); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	processed := atomic.LoadInt32(&resultCount)
	if processed != int32(jobCount) {
		t.Errorf("Expected %d results, got %d", jobCount, processed)
	}
}

func TestWorkerPool_GracefulShutdown(t *testing.T) {
	pool := NewWorkerPool(2, 5)
	pool.Start()

	for i := 1; i <= 5; i++ {
		pool.Submit(Job{ID: i, Type: FileProcessing, CreatedAt: time.Now()})
	}

	err := pool.Shutdown(3 * time.Second)
	if err != nil {
		t.Errorf("Expected graceful shutdown, got error: %v", err)
	}
}

func TestWorkerPool_ContextCancellation(t *testing.T) {
	pool := NewWorkerPool(2, 5)
	pool.Start()

	go func() {
		for range pool.results {
		}
	}()

	pool.cancel()

	time.Sleep(100 * time.Millisecond)

	err := pool.Submit(Job{ID: 1, Type: APICall, CreatedAt: time.Now()})
	if err == nil {
		t.Error("Expected error when submitting to cancelled pool")
	}

	pool.Shutdown(1 * time.Second)
}

func TestWorkerPool_FullQueue(t *testing.T) {
	queueSize := 2
	pool := NewWorkerPool(1, queueSize)
	pool.Start()

	for i := 0; i < queueSize; i++ {
		if err := pool.Submit(Job{ID: i, Type: APICall, CreatedAt: time.Now()}); err != nil {
			t.Errorf("Failed to submit job %d: %v", i, err)
		}
	}

	err := pool.Submit(Job{ID: 999, Type: APICall, CreatedAt: time.Now()})
	if err == nil {
		t.Error("Expected error when queue is full")
	}

	pool.Shutdown(2 * time.Second)
}

func BenchmarkWorkerPool(b *testing.B) {
	pool := NewWorkerPool(5, 100)
	pool.Start()

	go func() {
		for range pool.results {
		}
	}()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		pool.Submit(Job{
			ID:        i,
			Type:      Computation,
			CreatedAt: time.Now(),
		})
	}

	pool.Shutdown(10 * time.Second)
}

func BenchmarkGoroutinePerJob(b *testing.B) {
	ctx := context.Background()
	results := make(chan Result, 100)

	go func() {
		for range results {
		}
	}()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		go func(id int) {
			startTime := time.Now()

			time.Sleep(10 * time.Millisecond)

			select {
			case results <- Result{
				JobID:    id,
				Success:  true,
				Duration: time.Since(startTime),
			}:
			case <-ctx.Done():
			}
		}(i)
	}

	close(results)
}

func BenchmarkWorkerPool_2Workers(b *testing.B)  { benchmarkWorkers(b, 2) }
func BenchmarkWorkerPool_5Workers(b *testing.B)  { benchmarkWorkers(b, 5) }
func BenchmarkWorkerPool_10Workers(b *testing.B) { benchmarkWorkers(b, 10) }
func BenchmarkWorkerPool_20Workers(b *testing.B) { benchmarkWorkers(b, 20) }

func benchmarkWorkers(b *testing.B, workerCount int) {
	pool := NewWorkerPool(workerCount, 100)
	pool.Start()

	go func() {
		for range pool.results {
		}
	}()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		pool.Submit(Job{ID: i, Type: Computation, CreatedAt: time.Now()})
	}

	pool.Shutdown(10 * time.Second)
}
