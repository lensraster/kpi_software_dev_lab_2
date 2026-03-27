package pool

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

// Task описує одиницю роботи для виконання в конкретній черзі пулу.
type Task struct {
	ID         string
	Duration   time.Duration
	EnqueuedAt time.Time
}

// Metrics містить агреговані метрики, потрібні для аналізу роботи пулу.
type Metrics struct {
	CreatedWorkers   int       `json:"created_workers"`
	AverageWaitMS    float64   `json:"average_wait_ms"`
	AverageExecMS    float64   `json:"average_exec_ms"`
	QueueSizes       []int     `json:"queue_sizes"`
	AverageQueueSize []float64 `json:"average_queue_size"`
	RejectedTasks    int       `json:"rejected_tasks"`
	CompletedTasks   int       `json:"completed_tasks"`
}

// ThreadPool реалізує пул потоків (goroutine) для 3 черг з 2 воркерами на кожну.
// Вся критична секція синхронізується одним mutex + condition variable.
type ThreadPool struct {
	mu   sync.Mutex
	cond *sync.Cond

	queues [][]Task

	workersPerQueue int
	started         bool
	paused          bool
	stopping        bool
	stopNow         bool

	wg sync.WaitGroup

	rejectedTasks int
	completed     int
	totalWait     time.Duration
	totalExec     time.Duration
	totalDequeued int

	queueSamples []int64
	sampleCounts []int64

	rng   *rand.Rand
	rngMu sync.Mutex
}

// NewThreadPool створює екземпляр пулу з фіксованою конфігурацією для 28 варіанту.
func NewThreadPool() *ThreadPool {
	tp := &ThreadPool{
		queues:          make([][]Task, 3),
		workersPerQueue: 2,
		queueSamples:    make([]int64, 3),
		sampleCounts:    make([]int64, 3),
		rng:             rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	tp.cond = sync.NewCond(&tp.mu)
	return tp
}

// Initialize запускає всі робочі goroutine для кожної черги.
func (tp *ThreadPool) Initialize() error {
	tp.mu.Lock()
	defer tp.mu.Unlock()

	if tp.started {
		return errors.New("thread pool already initialized")
	}
	tp.started = true

	for queueIdx := range tp.queues {
		for i := 0; i < tp.workersPerQueue; i++ {
			tp.wg.Add(1)
			go tp.workerLoop(queueIdx)
		}
	}
	return nil
}

// Pause тимчасово призупиняє видачу нових задач воркерам.
func (tp *ThreadPool) Pause() {
	tp.mu.Lock()
	defer tp.mu.Unlock()
	tp.paused = true
}

// Resume відновлює роботу воркерів після паузи.
func (tp *ThreadPool) Resume() {
	tp.mu.Lock()
	defer tp.mu.Unlock()
	tp.paused = false
	tp.cond.Broadcast()
}

// StopGraceful зупиняє прийом нових задач і чекає завершення вже поставлених.
func (tp *ThreadPool) StopGraceful() {
	tp.mu.Lock()
	tp.stopping = true
	tp.cond.Broadcast()
	tp.mu.Unlock()
	tp.wg.Wait()
}

// StopNow миттєво завершує роботу пулу та викидає всі невиконані задачі.
func (tp *ThreadPool) StopNow() {
	tp.mu.Lock()
	tp.stopNow = true
	for queueIdx := range tp.queues {
		tp.rejectedTasks += len(tp.queues[queueIdx])
		tp.queues[queueIdx] = tp.queues[queueIdx][:0]
		tp.sampleQueueLocked(queueIdx)
	}
	tp.cond.Broadcast()
	tp.mu.Unlock()
	tp.wg.Wait()
}

// EnqueueWithRandomDuration додає задачу з випадковою тривалістю 8..14 секунд.
func (tp *ThreadPool) EnqueueWithRandomDuration(id string) error {
	duration := tp.randomDuration(8, 14)
	return tp.Enqueue(Task{
		ID:         id,
		Duration:   duration,
		EnqueuedAt: time.Now(),
	})
}

// Enqueue додає задачу в кінець найменш заповненої черги.
func (tp *ThreadPool) Enqueue(task Task) error {
	tp.mu.Lock()
	defer tp.mu.Unlock()

	if !tp.started {
		return errors.New("thread pool is not initialized")
	}
	if tp.stopping || tp.stopNow {
		tp.rejectedTasks++
		return errors.New("thread pool is stopping")
	}
	if task.EnqueuedAt.IsZero() {
		task.EnqueuedAt = time.Now()
	}

	targetQueue := tp.findLeastLoadedQueueLocked()
	tp.queues[targetQueue] = append(tp.queues[targetQueue], task)
	tp.sampleQueueLocked(targetQueue)
	tp.cond.Broadcast()
	return nil
}

// Metrics повертає поточні знімки показників для звітності.
func (tp *ThreadPool) Metrics() Metrics {
	tp.mu.Lock()
	defer tp.mu.Unlock()

	queueSizes := make([]int, len(tp.queues))
	avgQueue := make([]float64, len(tp.queues))
	for i := range tp.queues {
		queueSizes[i] = len(tp.queues[i])
		if tp.sampleCounts[i] > 0 {
			avgQueue[i] = float64(tp.queueSamples[i]) / float64(tp.sampleCounts[i])
		}
	}

	avgWait := 0.0
	avgExec := 0.0
	if tp.totalDequeued > 0 {
		avgWait = float64(tp.totalWait.Milliseconds()) / float64(tp.totalDequeued)
		avgExec = float64(tp.totalExec.Milliseconds()) / float64(tp.totalDequeued)
	}

	return Metrics{
		CreatedWorkers:   len(tp.queues) * tp.workersPerQueue,
		AverageWaitMS:    avgWait,
		AverageExecMS:    avgExec,
		QueueSizes:       queueSizes,
		AverageQueueSize: avgQueue,
		RejectedTasks:    tp.rejectedTasks,
		CompletedTasks:   tp.completed,
	}
}

// workerLoop — основний цикл воркера, який дістає задачі своєї черги та виконує їх.
func (tp *ThreadPool) workerLoop(queueIdx int) {
	defer tp.wg.Done()

	for {
		task, ok := tp.takeTaskLocked(queueIdx)
		if !ok {
			return
		}

		startedAt := time.Now()
		time.Sleep(task.Duration)
		exec := time.Since(startedAt)

		tp.mu.Lock()
		tp.completed++
		tp.totalExec += exec
		tp.mu.Unlock()
	}
}

// takeTaskLocked блокує воркер до появи задачі або до сигналу завершення.
func (tp *ThreadPool) takeTaskLocked(queueIdx int) (Task, bool) {
	tp.mu.Lock()
	defer tp.mu.Unlock()

	for {
		if tp.stopNow {
			return Task{}, false
		}
		if tp.stopping && len(tp.queues[queueIdx]) == 0 {
			return Task{}, false
		}
		if tp.paused || len(tp.queues[queueIdx]) == 0 {
			tp.cond.Wait()
			continue
		}

		task := tp.queues[queueIdx][0]
		tp.queues[queueIdx] = tp.queues[queueIdx][1:]
		tp.sampleQueueLocked(queueIdx)
		tp.totalDequeued++
		tp.totalWait += time.Since(task.EnqueuedAt)
		return task, true
	}
}

// findLeastLoadedQueueLocked знаходить чергу з мінімальною кількістю задач.
func (tp *ThreadPool) findLeastLoadedQueueLocked() int {
	minIdx := 0
	minLen := len(tp.queues[0])
	for i := 1; i < len(tp.queues); i++ {
		currLen := len(tp.queues[i])
		if currLen < minLen {
			minLen = currLen
			minIdx = i
		}
	}
	return minIdx
}

// sampleQueueLocked накопичує вибірки довжини черги для подальшого усереднення.
func (tp *ThreadPool) sampleQueueLocked(queueIdx int) {
	tp.queueSamples[queueIdx] += int64(len(tp.queues[queueIdx]))
	tp.sampleCounts[queueIdx]++
}

// randomDuration повертає випадкову тривалість у межах [minSec, maxSec].
func (tp *ThreadPool) randomDuration(minSec int, maxSec int) time.Duration {
	tp.rngMu.Lock()
	defer tp.rngMu.Unlock()
	sec := tp.rng.Intn(maxSec-minSec+1) + minSec
	return time.Duration(sec) * time.Second
}
