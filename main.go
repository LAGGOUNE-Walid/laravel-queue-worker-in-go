package main

// instead of php artisan queue:work , build and run this go file
import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type Job struct {
	Uuid          string  `json:"uuid"`
	DisplayName   string  `json:"displayName"`
	Job           string  `json:"job"`
	MaxTries      *int64  `json:"maxTries"`
	MaxExceptions *int64  `json:"maxExceptions"`
	FailOnTimeout bool    `json:"failOnTimeout"`
	Backoff       *int64  `json:"backoff"`
	Timeout       *int64  `json:"timeout"`
	RetryUntil    *int64  `json:"retryUntil"`
	Data          JobData `json:"data"`
	CreatedAt     int64   `json:"createdAt"`
	Id            string  `json:"id"`
	Attempts      int64   `json:"attempts"`
	Delay         *int64  `json:"delay"`
}

type JobData struct {
	CommandName string `json:"commandName"`
	Command     string `json:"command"`
}

type JobTiming struct {
	Job    Job
	SentAt time.Time
}

type JobResult struct {
	JobID      string
	Success    bool
	Error      error
	Output     string
	Duration   time.Duration
	DurationMs int64
}

type PHPWorker struct {
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	stdout      io.Reader
	stderr      io.Reader
	id          int
	jobs        chan Job
	results     chan JobResult
	ctx         context.Context
	cancel      context.CancelFunc
	pendingJobs map[string]time.Time // Track job send times
	jobMutex    sync.RWMutex         // Protect pendingJobs map
}

type ConcurrentWorkerPool struct {
	workers       []*PHPWorker
	jobQueue      chan Job
	resultQueue   chan JobResult
	workerCount   int
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	processedJobs int64
	failedJobs    int64
	startTime     time.Time
}

func (pool *ConcurrentWorkerPool) startLaravelWorker(workerID int) *PHPWorker {
	ctx, cancel := context.WithCancel(pool.ctx)
	worker := PHPWorker{
		id:          workerID,
		jobs:        make(chan Job, 10),
		results:     make(chan JobResult, 10),
		ctx:         ctx,
		cancel:      cancel,
		pendingJobs: make(map[string]time.Time),
	}

	worker.cmd = exec.CommandContext(ctx, "php", "laravel/artisan", "queue:run-job")

	stdin, err := worker.cmd.StdinPipe()
	if err != nil {
		panic(err)
	}
	worker.stdin = stdin

	stdout, err := worker.cmd.StdoutPipe()
	if err != nil {
		log.Fatal(err)
	}
	worker.stdout = stdout

	stderr, err := worker.cmd.StderrPipe()
	if err != nil {
		log.Fatal(err)
	}
	worker.stderr = stderr

	// start the PHP process
	if err := worker.cmd.Start(); err != nil {
		log.Fatalf("Failed to start PHP process for worker %d: %v", workerID, err)
	}

	// Job processing goroutine
	pool.wg.Add(1)
	go func(workerID int) {
		defer pool.wg.Done()
		defer worker.stdin.Close()

		fmt.Printf("Laravel worker %d starting\n", workerID)
		for {
			select {
			case <-ctx.Done():
				fmt.Printf("Laravel worker %d stopping\n", workerID)
				return
			case job := <-worker.jobs:
				fmt.Printf("Laravel worker %d processing job %s\n", workerID, job.Id)

				// Record the time we're about to send the job
				sentAt := time.Now()
				worker.jobMutex.Lock()
				worker.pendingJobs[job.Id] = sentAt
				worker.jobMutex.Unlock()

				input, err := json.Marshal(job)
				if err != nil {
					log.Printf("Worker %d: Failed to marshal job: %v", workerID, err)

					// Remove from pending jobs and calculate duration
					worker.jobMutex.Lock()
					delete(worker.pendingJobs, job.Id)
					worker.jobMutex.Unlock()

					duration := time.Since(sentAt)
					worker.results <- JobResult{
						JobID:      job.Id,
						Success:    false,
						Error:      err,
						Duration:   duration,
						DurationMs: duration.Milliseconds(),
					}
					continue
				}

				actualSendTime := time.Now()
				worker.jobMutex.Lock()
				worker.pendingJobs[job.Id] = actualSendTime
				worker.jobMutex.Unlock()

				_, err = worker.stdin.Write(append(input, '\n'))
				if err != nil {
					log.Printf("Worker %d: Failed to write to stdin: %v", workerID, err)

					worker.jobMutex.Lock()
					delete(worker.pendingJobs, job.Id)
					worker.jobMutex.Unlock()

					duration := time.Since(actualSendTime)
					worker.results <- JobResult{
						JobID:      job.Id,
						Success:    false,
						Error:      err,
						Duration:   duration,
						DurationMs: duration.Milliseconds(),
					}
					continue
				}

				log.Printf("Worker %d: Sent job %s to PHP process at %v", workerID, job.Id, actualSendTime)
			}
		}
	}(workerID)

	pool.wg.Add(1)
	go func(workerID int) {
		defer pool.wg.Done()
		scanner := bufio.NewScanner(stdout)

		for scanner.Scan() {
			line := scanner.Text()
			responseTime := time.Now()
			// fmt.Printf("Worker %d stdout: %s (received at %v)\n", workerID, line, responseTime)
			var jobID string
			var duration time.Duration
			var durationMs int64

			worker.jobMutex.Lock()
			if len(worker.pendingJobs) > 0 {
				var oldestTime time.Time = time.Now()
				for id, sentTime := range worker.pendingJobs {
					if sentTime.Before(oldestTime) {
						oldestTime = sentTime
						jobID = id
					}
				}
				if jobID != "" {
					duration = responseTime.Sub(worker.pendingJobs[jobID])
					durationMs = duration.Milliseconds()
					delete(worker.pendingJobs, jobID)
				}
			}
			worker.jobMutex.Unlock()

			// If we couldn't match to a specific job, create a generic result
			if jobID == "" {
				jobID = fmt.Sprintf("worker-%d-unknown", workerID)
			}

			result := JobResult{
				JobID:      jobID,
				Success:    true,
				Output:     line,
				Duration:   duration,
				DurationMs: durationMs,
			}

			select {
			case worker.results <- result:
			case <-ctx.Done():
				return
			}
		}

		if err := scanner.Err(); err != nil {
			log.Printf("Worker %d stdout scanner error: %v", workerID, err)
		}
	}(workerID)

	// Stderr reading goroutine
	pool.wg.Add(1)
	go func(workerID int) {
		defer pool.wg.Done()
		scanner := bufio.NewScanner(stderr)

		for scanner.Scan() {
			line := scanner.Text()
			fmt.Printf("Worker %d stderr: %s\n", workerID, line)
		}

		if err := scanner.Err(); err != nil {
			log.Printf("Worker %d stderr scanner error: %v", workerID, err)
		}
	}(workerID)

	// Forward worker results to pool results
	pool.wg.Add(1)
	go func(workerID int) {
		defer pool.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case result := <-worker.results:
				select {
				case pool.resultQueue <- result:
				case <-ctx.Done():
					return
				}
			}
		}
	}(workerID)

	return &worker
}

func (pool *ConcurrentWorkerPool) Shutdown() {
	pool.cancel()
	close(pool.jobQueue)

	// Wait for all goroutines to finish
	pool.wg.Wait()

	// Close worker processes
	for _, worker := range pool.workers {
		if worker.cmd.Process != nil {
			worker.cmd.Process.Kill()
		}
	}

	close(pool.resultQueue)
}

func NewConcurrentWorkerPool(workerCount int) *ConcurrentWorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	pool := ConcurrentWorkerPool{
		workers:     make([]*PHPWorker, 0, workerCount),
		jobQueue:    make(chan Job, workerCount*2),
		resultQueue: make(chan JobResult, workerCount*2),
		workerCount: workerCount,
		ctx:         ctx,
		cancel:      cancel,
		startTime:   time.Now(),
	}

	for i := 0; i < workerCount; i++ {
		worker := pool.startLaravelWorker(i)
		pool.workers = append(pool.workers, worker)
	}

	pool.wg.Add(1)
	go pool.distributeJobs()

	// Start result collector with timing info
	go pool.collectResults()

	fmt.Printf("Started concurrent worker pool with %d Laravel workers\n", workerCount)
	return &pool
}

func (pool *ConcurrentWorkerPool) submitJob(job Job) {
	select {
	case pool.jobQueue <- job:
	case <-pool.ctx.Done():
	}
}

func (pool *ConcurrentWorkerPool) distributeJobs() {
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
	for {
		select {
		case <-pool.ctx.Done():
			return
		case result := <-pool.resultQueue:
			atomic.AddInt64(&pool.processedJobs, 1)
			if !result.Success {

				atomic.AddInt64(&pool.failedJobs, 1)
			}

			fmt.Printf("Stats => Processed: %d, Failed: %d\n",
				atomic.LoadInt64(&pool.processedJobs),
				atomic.LoadInt64(&pool.failedJobs))
			processed := atomic.LoadInt64(&pool.processedJobs)
			if processed == 10000 {
				elapsed := time.Since(pool.startTime)
				fmt.Printf("\n=== Processed 10000 jobs in %v ===\n", elapsed)
			}
		}
	}
}

func main() {
	var wg sync.WaitGroup
	pool := NewConcurrentWorkerPool(4) // 4 concurrent Laravel workers
	defer pool.Shutdown()

	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6377",
	})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			res, err := rdb.BRPop(context.Background(), 0, "laravel-database-queues:default").Result()
			if err != nil {
				log.Println("Redis error:", err)
				time.Sleep(time.Second)
				continue
			}

			var job Job
			if err := json.Unmarshal([]byte(res[1]), &job); err != nil {
				log.Println("Invalid job payload:", err)
				continue
			}

			pool.submitJob(job)
		}
	}()

	wg.Wait()
}
