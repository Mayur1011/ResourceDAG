package worker

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mayur/scheduler/internal/dag"
)

// Many producers and many consumers hammer one queue at once: every task must
// come out exactly once. Run with -race.
func TestQueueConcurrentExactlyOnce(t *testing.T) {
	const producers, consumers, perProducer = 4, 4, 5000
	total := producers * perProducer

	q := NewQueue()
	tasks := make([]*job, total)
	for i := range tasks {
		tasks[i] = &job{task: &dag.Task{ID: strconv.Itoa(i)}}
	}

	var seen sync.Map
	var got atomic.Int64
	var wg sync.WaitGroup
	for p := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, task := range tasks[p*perProducer : (p+1)*perProducer] {
				q.Enqueue(task)
			}
		}()
	}
	for range consumers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for got.Load() < int64(total) {
				if j := q.Dequeue(); j != nil {
					if _, dup := seen.LoadOrStore(j.task.ID, true); dup {
						t.Errorf("task %s dequeued twice", j.task.ID)
					}
					got.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if got.Load() != int64(total) {
		t.Fatalf("dequeued %d tasks, want %d", got.Load(), total)
	}
	if q.Dequeue() != nil {
		t.Fatal("queue should be empty")
	}

	q.Enqueue(tasks[0])
	q.Enqueue(tasks[1])
	if q.Dequeue() != tasks[0] || q.Dequeue() != tasks[1] {
		t.Fatal("queue is not FIFO")
	}
}
