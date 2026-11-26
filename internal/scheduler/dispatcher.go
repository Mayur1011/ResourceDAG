package scheduler

import (
	"container/heap"
	"fmt"
	"time"

	"github.com/mayur/scheduler/internal/dag"
	"github.com/mayur/scheduler/internal/resource"
	"github.com/mayur/scheduler/internal/wal"
	"github.com/mayur/scheduler/internal/worker"
)

// resourceRecheckInterval wakes an idle dispatcher whose ready tasks are blocked on
// resources held by other DAGs (it would otherwise only wake on its own results).
// ponytail: polling; a release broadcast from the resource manager would wake it exactly.
const resourceRecheckInterval = 50 * time.Millisecond

// Dispatcher is the single owner of one DAG's scheduling state (graph, heap, counters),
// so none of it needs locks. Tasks run on the worker pool shared by all DAGs.
type Dispatcher struct {
	graph               *dag.DAG
	pool                *worker.Pool
	resMgr              resource.Manager
	walLog              *wal.Logger
	policy              Policy
	processedCount      int
	starvationThreshold time.Duration
}

func NewDispatcher(graph *dag.DAG, pool *worker.Pool, resMgr resource.Manager, walLog *wal.Logger, policy Policy) *Dispatcher {
	return &Dispatcher{
		graph:               graph,
		pool:                pool,
		resMgr:              resMgr,
		walLog:              walLog,
		policy:              policy,
		starvationThreshold: 2 * time.Second, // After 2 seconds, trigger anti-starvation
	}
}

func (d *Dispatcher) Run() {
	// Keep this DAG's share of the queues short: a queued task already holds reserved resources.
	maxInFlight := 2 * d.pool.Size()
	// Buffered to maxInFlight so a shared worker never blocks on this dispatcher (e.g. during a WAL fsync).
	resultsChan := make(chan worker.Result, maxInFlight)
	ticker := time.NewTicker(resourceRecheckInterval)
	defer ticker.Stop()

	pq := make(PriorityQueue, 0)
	heap.Init(&pq)

	// Failures recovered from the WAL: re-skip their descendants (SKIPPED isn't logged).
	for id, task := range d.graph.Tasks {
		if task.State == dag.StateFailed {
			d.skipChildren(id)
		}
	}
	// Tasks finished before a crash count as processed; queue only unfinished ready ones.
	d.processedCount = 0
	for id, task := range d.graph.Tasks {
		switch task.State {
		case dag.StateCompleted, dag.StateFailed, dag.StateSkipped:
			d.processedCount++
		default:
			if d.graph.InDegree[id] == 0 {
				pq.Enqueue(task, d.policy)
			}
		}
	}

	totalTasks := len(d.graph.Tasks)
	inFlight := 0

	for d.processedCount < totalTasks {
		for inFlight < maxInFlight {
			task := d.pickCandidate(&pq)
			if task == nil {
				break
			}
			task.State = dag.StateRunning
			d.walLog.Append(task.ID, dag.StateRunning)
			d.pool.Submit(task, resultsChan)
			inFlight++
		}

		select {
		case result := <-resultsChan:
			inFlight--
			d.handleResult(result, &pq)
		case <-ticker.C:
			// re-check: another DAG may have released resources, or the head started starving
		}
	}

	fmt.Printf("[DAG %s] finished\n", d.graph.ID)
}

func (d *Dispatcher) handleResult(result worker.Result, pq *PriorityQueue) {
	task := d.graph.Tasks[result.TaskID]
	d.resMgr.Release(task.CPUCost, task.MemCost)
	d.processedCount++

	if result.Err != nil {
		task.State = dag.StateFailed
		d.walLog.Append(task.ID, dag.StateFailed)
		d.skipChildren(task.ID)
		return
	}

	task.State = dag.StateCompleted
	d.walLog.Append(task.ID, dag.StateCompleted) // durable before children are unlocked
	for _, childID := range d.graph.AdjacencyList[result.TaskID] {
		d.graph.InDegree[childID]--
		if d.graph.InDegree[childID] == 0 && d.graph.Tasks[childID].State != dag.StateSkipped {
			d.graph.Tasks[childID].State = dag.StateReady
			pq.Enqueue(d.graph.Tasks[childID], d.policy)
		}
	}
}

// pickCandidate removes and returns the highest-priority task whose resources it
// could reserve, or nil if none fits. A starving head blocks backfilling until it fits.
func (d *Dispatcher) pickCandidate(pq *PriorityQueue) *dag.Task {
	if pq.Len() == 0 {
		return nil
	}
	head := (*pq)[0].Task
	if time.Since(head.EnqueuedAt) > d.starvationThreshold {
		if d.resMgr.TryAcquire(head.CPUCost, head.MemCost) {
			return heap.Pop(pq).(*Item).Task
		}
		return nil
	}

	// Backfill: walk tasks in priority order until one fits, then put the rest back.
	var skipped []*Item
	defer func() {
		for _, item := range skipped {
			heap.Push(pq, item)
		}
	}()
	for pq.Len() > 0 {
		item := heap.Pop(pq).(*Item)
		if d.resMgr.TryAcquire(item.Task.CPUCost, item.Task.MemCost) {
			return item.Task
		}
		skipped = append(skipped, item)
	}
	return nil
}

func (d *Dispatcher) skipChildren(failedTaskID string) {
	var queue []string
	queue = append(queue, d.graph.AdjacencyList[failedTaskID]...)

	for len(queue) > 0 {
		currID := queue[0]
		queue = queue[1:]

		childTask := d.graph.Tasks[currID]

		if childTask.State != dag.StateSkipped {
			fmt.Printf("Skipping %s due to upstream failure.\n", currID)
			childTask.State = dag.StateSkipped
			d.processedCount++

			queue = append(queue, d.graph.AdjacencyList[currID]...)
		}
	}
}
