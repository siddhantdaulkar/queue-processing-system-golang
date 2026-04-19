package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

// jobQueue is the actual worker queue
type JobStore struct {
	mu             sync.Mutex
	jobs           map[int]*Job
	jobQueue       chan *Job
	nextID         int
	processingJobs map[int]*Job
}

func NewJobStore(queueSize int) *JobStore {
	return &JobStore{
		jobs:           make(map[int]*Job),
		jobQueue:       make(chan *Job, queueSize),
		nextID:         1,
		processingJobs: make(map[int]*Job),
	}
}

func (store *JobStore) AddJob(r JobRequest) (Job, error) {
	job := &Job{
		ID:       store.nextID,
		Data:     r,
		Status:   "queued",
		Attempts: 0,
	}
	select {
	case store.jobQueue <- job:
		store.mu.Lock()
		store.jobs[job.ID] = job
		store.nextID++
		store.mu.Unlock()
		return *job, nil
	default:
		return Job{}, fmt.Errorf("Queue is full")
	}
}

func (store *JobStore) StartWorkers(count int) {
	for i := 0; i < count; i++ {
		go store.work(i)
	}
}

func (store *JobStore) Stop() {
	close(store.jobQueue)
}

func (store *JobStore) work(workerId int) {
	for job := range store.jobQueue {
		log.Printf("Worker %d picked job %d\n", workerId, job.ID)
		store.markProcessing(job)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := processJob(ctx, job)
		if errors.Is(err, context.DeadlineExceeded) {
			log.Printf("Job %d timed out\n", job.ID)
		}
		cancel()
		if err != nil {
			store.handleRetry(job)
			continue
		}
		store.ackJob(job.ID)
	}
}

func (store *JobStore) markProcessing(job *Job) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.processingJobs[job.ID] = job
	job.Status = "processing"
}

func (store *JobStore) handleRetry(job *Job) {
	store.mu.Lock()
	job.Attempts++
	currentAttempt := job.Attempts
	store.mu.Unlock()
	log.Printf("Job %d failed attempt %d\n", job.ID, currentAttempt)
	if currentAttempt >= 3 {
		store.updateStatus(job.ID, "failed")
		return
	}
	backoff := time.Second * time.Duration(1<<currentAttempt)
	store.updateStatus(job.ID, "retrying")
	// actual requeue
	go func(job *Job, delay time.Duration) {
		time.Sleep(delay)

		select {
		case store.jobQueue <- job:
			log.Printf("Requeued job %d", job.ID)
		default:
			log.Printf("Queue full, dropping retry job %d", job.ID)
		}
	}(job, backoff)

}

func (store *JobStore) updateStatus(jobId int, status string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if job, ok := store.jobs[jobId]; ok {
		job.Status = status
	}
}

func processJob(ctx context.Context, _ *Job) error {
	select {
	case <-time.After(2 * time.Second): // simulate work
		if rand.Intn(5) == 0 {
			return fmt.Errorf("random failure")
		}
		return nil

	case <-ctx.Done():
		return ctx.Err() // timeout or cancel
	}
}

func (store *JobStore) GetJob(jobId int) (Job, bool) {
	store.mu.Lock()
	defer store.mu.Unlock()
	job, ok := store.jobs[jobId]
	if !ok {
		return Job{}, false
	}
	return *job, true
}

func (store *JobStore) ackJob(jobID int) {
	store.mu.Lock()
	defer store.mu.Unlock()

	delete(store.processingJobs, jobID)

	if job, ok := store.jobs[jobID]; ok {
		job.Status = "completed"
	}
}

func (store *JobStore) StartCleanupProcess() {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			store.mu.Lock()
			for _, job := range store.processingJobs {
				log.Printf("Recovering stuck job %d\n", job.ID)
				job.Status = "retrying"
				store.jobQueue <- job
			}
			store.processingJobs = make(map[int]*Job)
			store.mu.Unlock()
		}
	}()
}
