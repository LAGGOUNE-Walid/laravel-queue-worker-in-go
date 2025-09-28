package x

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// PHPWorker represents a persistent Laravel worker process
type PHPWorker struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	id      int
	jobs    chan Job
	results chan JobResult
	ctx     context.Context
	cancel  context.CancelFunc
}

type JobResult struct {
	JobID    string
	Success  bool
	Duration time.Duration
	Error    error
}

type Job struct {
	Payload        *JobPayload
	Failed         bool
	Deleted        bool
	Released       bool
	ConnectionName string
	Queue          string
}

type JobPayload struct {
	Uuid          string  `json:"uuid"`
	DisplayName   string  `json:"displayName"`
	Job           string  `json:"job"`
	MaxTries      *int64  `json:"maxTries"`
	MaxExceptions *int64  `json:"maxExceptions"`
	FailOnTimeout *bool   `json:"failOnTimeout"`
	Backoff       *int64  `json:"backoff"`
	Timeout       *int64  `json:"timeout"`
	RetryUntil    *int64  `json:"retryUntil"`
	Data          JobData `json:"data"`
	CreatedAt     int64   `json:"createdAt"`
	Id            string  `json:"id"`
	Attempts      *int64  `json:"attempts"`
	Delay         *int64  `json:"delay"`
}

type JobData struct {
	CommandName string `json:"commandName"`
	Command     string `json:"command"`
}

// ConcurrentWorkerPool manages multiple Laravel workers
type ConcurrentWorkerPool struct {
	workers     []*PHPWorker
	jobQueue    chan Job
	resultQueue chan JobResult
	workerCount int
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

func NewConcurrentWorkerPool(workerCount int) *ConcurrentWorkerPool {
	ctx, cancel := context.WithCancel(context.Background())

	pool := &ConcurrentWorkerPool{
		workers:     make([]*PHPWorker, 0, workerCount),
		jobQueue:    make(chan Job, workerCount*2),
		resultQueue: make(chan JobResult, workerCount*2),
		workerCount: workerCount,
		ctx:         ctx,
		cancel:      cancel,
	}

	// Start persistent Laravel workers
	for i := 0; i < workerCount; i++ {
		worker := pool.startLaravelWorker(i)
		pool.workers = append(pool.workers, worker)
	}

	// Start job distributor
	go pool.distributeJobs()

	// Start result collector
	go pool.collectResults()

	fmt.Printf("Started concurrent worker pool with %d Laravel workers\n", workerCount)
	return pool
}

func (pool *ConcurrentWorkerPool) startLaravelWorker(workerID int) *PHPWorker {
	ctx, cancel := context.WithCancel(pool.ctx)

	worker := &PHPWorker{
		id:      workerID,
		jobs:    make(chan Job, 10),
		results: make(chan JobResult, 10),
		ctx:     ctx,
		cancel:  cancel,
	}

	// Start the persistent Laravel queue worker process
	// Using Laravel's built-in daemon mode but with single job processing
	worker.cmd = exec.CommandContext(ctx, "php", "artisan", "queue:run-job")
	stdin, err := worker.cmd.StdinPipe()
	if err != nil {
		return nil
	}
	worker.cmd.Stdout = os.Stdout
	worker.cmd.Stderr = os.Stderr
	worker.stdin = stdin
	pool.wg.Add(1)
	go func() {
		defer pool.wg.Done()
		defer cancel()

		fmt.Printf("Laravel worker %d starting\n", workerID)

		for {
			select {
			case <-ctx.Done():
				fmt.Printf("Laravel worker %d stopping\n", workerID)
				return
			case job := <-worker.jobs:
				startTime := time.Now()

				// For each job, start a new Laravel worker process
				// This gives us process isolation while maintaining concurrency
				jobCmd := exec.CommandContext(ctx, "php", "artisan", "queue:run-job",
					string(mustMarshal(job.Payload)),
					`{"timeout":60}`,
				)
				msg, _ := json.Marshal(map[string]interface{}{
					"payload":  job.Payload,
					"woptions": options,
				})

				err := jobCmd.Run()
				duration := time.Since(startTime)

				result := JobResult{
					JobID:    job.Payload.Uuid,
					Success:  err == nil,
					Duration: duration,
					Error:    err,
				}

				select {
				case worker.results <- result:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return worker
}

func (pool *ConcurrentWorkerPool) distributeJobs() {
	pool.wg.Add(1)
	defer pool.wg.Done()

	workerIndex := 0

	for {
		select {
		case <-pool.ctx.Done():
			return
		case job := <-pool.jobQueue:
			// Round-robin job distribution
			worker := pool.workers[workerIndex]
			workerIndex = (workerIndex + 1) % len(pool.workers)

			select {
			case worker.jobs <- job:
			case <-pool.ctx.Done():
				return
			}
		}
	}
}

func (pool *ConcurrentWorkerPool) collectResults() {
	pool.wg.Add(1)
	defer pool.wg.Done()

	for {
		select {
		case <-pool.ctx.Done():
			return
		default:
			// Collect results from all workers
			for _, worker := range pool.workers {
				select {
				case result := <-worker.results:
					pool.resultQueue <- result
				default:
					// No result available from this worker
				}
			}
			time.Sleep(10 * time.Millisecond) // Brief pause
		}
	}
}

func (pool *ConcurrentWorkerPool) SubmitJob(job Job) {
	select {
	case pool.jobQueue <- job:
	case <-pool.ctx.Done():
	}
}

func (pool *ConcurrentWorkerPool) GetResults() <-chan JobResult {
	return pool.resultQueue
}

func (pool *ConcurrentWorkerPool) Shutdown() {
	pool.cancel()

	// Close job queue
	close(pool.jobQueue)

	// Wait for all workers to finish
	pool.wg.Wait()

	// Close result queue
	close(pool.resultQueue)
}

func mustMarshal(v interface{}) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func x() {
	// Create concurrent worker pool
	pool := NewConcurrentWorkerPool(8) // 8 concurrent Laravel workers
	defer pool.Shutdown()

	// Redis connection for job fetching
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6377",
	})

	// Job fetcher
	go func() {
		for {
			res, err := rdb.BRPop(context.Background(), 0, "laravel-database-queues:default").Result()
			if err != nil {
				log.Println("Redis error:", err)
				time.Sleep(time.Second)
				continue
			}

			var jobPayload JobPayload
			if err := json.Unmarshal([]byte(res[1]), &jobPayload); err != nil {
				log.Println("Invalid job payload:", err)
				continue
			}

			job := Job{Payload: &jobPayload}
			pool.SubmitJob(job)
		}
	}()

	// Results processor
	processed := 0
	failed := 0
	startTime := time.Now()

	for result := range pool.GetResults() {
		processed++
		if !result.Success {
			failed++
			fmt.Printf("Job %s failed after %v: %v\n", result.JobID, result.Duration, result.Error)
		} else {
			fmt.Printf("Job %s completed in %v\n", result.JobID, result.Duration)
		}

		if processed%100 == 0 {
			elapsed := time.Since(startTime)
			rate := float64(processed) / elapsed.Seconds()
			fmt.Printf("Processed: %d, Failed: %d, Rate: %.2f jobs/sec\n",
				processed, failed, rate)
		}
	}
}
