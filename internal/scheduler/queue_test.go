package scheduler

import (
	"container/heap"
	"testing"
	"time"

	"github.com/mayur/scheduler/internal/dag"
)

func TestCriticalPathAndAging(t *testing.T) {
	// Chain A -> B -> C plus an independent X.
	g, err := dag.ParseJSON([]byte(`{"id":"t","tasks":[
		{"id":"A","dependencies":[]},
		{"id":"B","dependencies":["A"]},
		{"id":"C","dependencies":["B"]},
		{"id":"X","dependencies":[]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]int{"A": 3, "B": 2, "C": 1, "X": 1} {
		if got := g.Tasks[id].CriticalPath; got != want {
			t.Errorf("critical path of %s = %d, want %d", id, got, want)
		}
	}

	first := func(xWaited time.Duration) string {
		now := time.Now()
		pq := PriorityQueue{}
		heap.Push(&pq, &Item{Task: g.Tasks["A"], Priority: agingKey(3, now)})
		heap.Push(&pq, &Item{Task: g.Tasks["X"], Priority: agingKey(1, now.Add(-xWaited))})
		return heap.Pop(&pq).(*Item).Task.ID
	}
	if got := first(time.Second); got != "A" {
		t.Errorf("X waited 1s (effective 2 < 3): got %s first, want A", got)
	}
	if got := first(5 * time.Second); got != "X" {
		t.Errorf("X waited 5s (effective 6 > 3): got %s first, want X", got)
	}
}
