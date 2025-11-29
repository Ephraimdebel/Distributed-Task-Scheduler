package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Task represents a unit of work.
type Task struct {
	ID   int
	Data string
}

// Configuration
const (
	numWorkers   = 3    // number of worker goroutines
	maxRetries   = 3    // maximum number of retries for a task
	failProb     = 0.30 // simulated failure probability for a worker (30%)
	taskMinMs    = 500  // minimum simulated task time in milliseconds
	taskMaxMs    = 1500 // maximum simulated task time in milliseconds
)

func now() string {
	return time.Now().Format("15:04:05.000")
}

// worker processes tasks from its own channel.
// On failure it sends the task to failChan for reassignment.
// It continues running until its task channel is closed.
func worker(workerID int, ch <-chan Task, failChan chan<- Task, wg *sync.WaitGroup) {
	for task := range ch {
		fmt.Printf("%s | Assigned: Worker-%d <- Task-%d (%s)\n", now(), workerID, task.ID, task.Data)
		fmt.Printf("%s | Worker-%d starts Task-%d\n", now(), workerID, task.ID)

		// Simulate processing time
		sleepMs := rand.Intn(taskMaxMs-taskMinMs+1) + taskMinMs
		time.Sleep(time.Duration(sleepMs) * time.Millisecond)

		// Simulate random failure
		if rand.Float64() < failProb {
			fmt.Printf("%s | Worker-%d FAILED Task-%d (will be sent to fail queue)\n", now(), workerID, task.ID)
			// send the failed task for reassignment
			failChan <- task
			// note: do NOT call wg.Done() here because the task hasn't completed (will be retried or permanently failed)
			continue
		}

		// success
		fmt.Printf("%s | Worker-%d COMPLETED Task-%d\n", now(), workerID, task.ID)
		wg.Done() // mark this task as completed (successful)
	}
	// worker channel closed -> worker exits
	fmt.Printf("%s | Worker-%d exiting (channel closed)\n", now(), workerID)
}

func main() {
	rand.Seed(time.Now().UnixNano())

	// Example set of tasks
	tasks := []Task{
		{ID: 1, Data: "Process images"},
		{ID: 2, Data: "Generate report"},
		{ID: 3, Data: "Send emails"},
		{ID: 4, Data: "Compress logs"},
		{ID: 5, Data: "Update DB"},
		{ID: 6, Data: "Analytics job"},
		{ID: 7, Data: "Cache warming"},
		{ID: 8, Data: "Cleanup temp files"},
	}

	// Per-worker channels (round-robin distribution will send to these)
	workerChans := make([]chan Task, numWorkers)
	for i := 0; i < numWorkers; i++ {
		workerChans[i] = make(chan Task, len(tasks)) // buffered to reduce blocking
	}

	failChan := make(chan Task, len(tasks)) // channel for failed tasks

	var wg sync.WaitGroup
	// Start workers
	for i := 0; i < numWorkers; i++ {
		go worker(i+1, workerChans[i], failChan, &wg)
	}

	// retry tracking map and mutex
	retryMap := make(map[int]int)
	var retryMu sync.Mutex

	// Start a goroutine to handle failed tasks (reassignment / permanent failure)
	go func() {
		for failedTask := range failChan {
			retryMu.Lock()
			retryMap[failedTask.ID]++
			retries := retryMap[failedTask.ID]
			retryMu.Unlock()

			if retries > maxRetries {
				// Permanent failure: log and mark task as done (so WaitGroup can finish)
				fmt.Printf("%s | Task-%d reached max retries (%d). Marking as PERMANENT FAILURE.\n", now(), failedTask.ID, retries-1)
				// decrement wg because this task will not be retried further
				wg.Done()
				continue
			}

			// Reassign using round-robin: choose next worker based on retries count + random offset to distribute
			targetWorker := (failedTask.ID + retries - 1) % numWorkers // a deterministic spread; alternative strategies possible
			fmt.Printf("%s | Reassigning Task-%d (retry %d) -> Worker-%d\n", now(), failedTask.ID, retries, targetWorker+1)
			workerChans[targetWorker] <- failedTask
			// Note: wg was already incremented when task was originally dispatched, so we DON'T add again here.
		}
	}()

	// Dispatch tasks in ROUND-ROBIN order; ensure wg counts each task once.
	fmt.Printf("%s | Dispatching %d tasks across %d workers (round-robin)\n", now(), len(tasks), numWorkers)
	for i, t := range tasks {
		wg.Add(1) // each task will either complete successfully or be marked permanently failed
		target := i % numWorkers
		fmt.Printf("%s | Dispatch: Task-%d -> Worker-%d\n", now(), t.ID, target+1)
		workerChans[target] <- t
	}

	// Wait for all tasks to either succeed or be permanently failed
	wg.Wait()

	// All tasks done; close failChan and worker channels so goroutines can exit cleanly
	close(failChan)
	for _, ch := range workerChans {
		close(ch)
	}

	// small sleep to allow worker exit prints (optional)
	time.Sleep(200 * time.Millisecond)
	fmt.Printf("%s | All tasks finished (success or permanent failure). Exiting.\n", now())
}
