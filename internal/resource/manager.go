package resource

type Manager interface {
	TryAcquire(cpu, mem int) bool // check and reserve atomically; never check then acquire separately
	Release(cpu, mem int)
	Available() (cpu int, mem int)
	Capacity() (cpu int, mem int)
}