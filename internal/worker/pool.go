package worker

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mayur/scheduler/internal/dag"
)

type Result struct {
	TaskID string
	Err    error
}

// job is a task plus the results channel of the DAG dispatcher that submitted it.
type job struct {
	task    *dag.Task
	results chan<- Result
}

// Pool is one fixed set of workers shared by every DAG. Each worker has its own
// lock-free queue; an idle worker steals from any other queue, whichever DAG the
// work belongs to. Workers live for the whole process.
type Pool struct {
	queues []*Queue
	wake   chan struct{}
	next   atomic.Uint64 // round-robin cursor; many DAG dispatchers submit concurrently
}

func StartPool(workerCount int) *Pool {
	p := &Pool{
		queues: make([]*Queue, workerCount),
		wake:   make(chan struct{}, workerCount),
	}
	for i := range p.queues {
		p.queues[i] = NewQueue()
	}
	for i := range workerCount {
		go p.run(i)
	}
	return p
}

func (p *Pool) Size() int { return len(p.queues) }

// Submit pushes a task onto the next worker's queue and wakes one idle worker.
// Placement doesn't need to be smart: stealing fixes imbalance afterwards.
func (p *Pool) Submit(task *dag.Task, results chan<- Result) {
	i := (p.next.Add(1) - 1) % uint64(len(p.queues))
	p.queues[i].Enqueue(&job{task: task, results: results})
	select {
	case p.wake <- struct{}{}:
	default: // every worker already has a wake-up pending
	}
}

func (p *Pool) run(id int) {
	for {
		j := p.queues[id].Dequeue()
		if j == nil {
			j = p.steal(id)
		}
		if j == nil {
			<-p.wake // something was pushed: re-check own queue, then steal
			continue
		}
		executeTask(id+1, j.task, j.results)
	}
}

// steal scans the other queues starting at a random victim, so thieves don't pile onto one worker.
func (p *Pool) steal(id int) *job {
	n := len(p.queues)
	start := rand.IntN(n)
	for k := range n {
		victim := (start + k) % n
		if victim == id {
			continue
		}
		if j := p.queues[victim].Dequeue(); j != nil {
			fmt.Printf("Worker %d stole task %s from worker %d\n", id+1, j.task.ID, victim+1)
			return j
		}
	}
	return nil
}

func executeTask(workerID int, task *dag.Task, resultsChan chan<- Result) {
	var err error

	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("worker panic: %v", r)
			resultsChan <- Result{TaskID: task.ID, Err: err}
		}
	}()

	fmt.Printf("Worker %d starting task: %s\n", workerID, task.ID)

	if task.Command == "panic" {
		panic("simulated catastrophic crash")
	} else if task.Command == "fail" {
		err = fmt.Errorf("simulated standard error")
	} else {
		time.Sleep(simulatedDuration(task.Command))
		fmt.Printf("Worker %d finished task: %s\n", workerID, task.ID)
	}

	resultsChan <- Result{TaskID: task.ID, Err: err}
}

// simulatedDuration honours "sleep <duration>" commands (e.g. "sleep 2s"); anything else takes 500ms.
func simulatedDuration(command string) time.Duration {
	if d, err := time.ParseDuration(strings.TrimPrefix(command, "sleep ")); err == nil && strings.HasPrefix(command, "sleep ") {
		return d
	}
	return 500 * time.Millisecond
}
