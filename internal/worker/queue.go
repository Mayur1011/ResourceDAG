package worker

import "sync/atomic"

// Queue is a lock-free multi-producer/multi-consumer FIFO (Michael-Scott queue).
// Dispatchers enqueue, while the owning worker and thieves dequeue concurrently.
// Go's GC keeps a node alive while anyone holds a pointer to it, so there is no ABA
// or memory-reclamation problem.
type Queue struct {
	head atomic.Pointer[node] // dummy node; head.next is the first real item
	tail atomic.Pointer[node]
}

type node struct {
	job  *job
	next atomic.Pointer[node]
}

func NewQueue() *Queue {
	q := &Queue{}
	dummy := &node{}
	q.head.Store(dummy)
	q.tail.Store(dummy)
	return q
}

func (q *Queue) Enqueue(j *job) {
	n := &node{job: j}
	for {
		tail := q.tail.Load()
		next := tail.next.Load()
		if next != nil {
			q.tail.CompareAndSwap(tail, next) // tail is lagging: help move it forward
			continue
		}
		if tail.next.CompareAndSwap(nil, n) {
			q.tail.CompareAndSwap(tail, n) // fine if this fails: someone else helped
			return
		}
	}
}

// Dequeue returns nil when the queue is empty.
func (q *Queue) Dequeue() *job {
	for {
		head := q.head.Load()
		tail := q.tail.Load()
		next := head.next.Load()
		if next == nil {
			return nil
		}
		if head == tail {
			q.tail.CompareAndSwap(tail, next) // never let head pass tail
			continue
		}
		if q.head.CompareAndSwap(head, next) {
			return next.job // next becomes the new dummy
		}
	}
}
