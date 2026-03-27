package pool

import (
	"testing"
	"time"
)

// TestEnqueueLeastLoadedQueue перевіряє, що задача додається в найменш заповнену чергу.
func TestEnqueueLeastLoadedQueue(t *testing.T) {
	tp := NewThreadPool()
	tp.started = true
	tp.queues[0] = append(tp.queues[0], Task{ID: "a"})
	tp.queues[0] = append(tp.queues[0], Task{ID: "b"})
	tp.queues[1] = append(tp.queues[1], Task{ID: "c"})

	err := tp.Enqueue(Task{ID: "new", Duration: 10 * time.Millisecond, EnqueuedAt: time.Now()})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if len(tp.queues[2]) != 1 {
		t.Fatalf("expected task in queue 2, got size: %d", len(tp.queues[2]))
	}
}

// TestPauseResume перевіряє, що пауза блокує обробку, а resume її відновлює.
func TestPauseResume(t *testing.T) {
	tp := NewThreadPool()
	if err := tp.Initialize(); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	tp.Pause()

	err := tp.Enqueue(Task{ID: "task-pause", Duration: 50 * time.Millisecond, EnqueuedAt: time.Now()})
	if err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	time.Sleep(80 * time.Millisecond)
	before := tp.Metrics().CompletedTasks
	if before != 0 {
		t.Fatalf("task should not complete while paused, completed=%d", before)
	}

	tp.Resume()
	time.Sleep(100 * time.Millisecond)
	after := tp.Metrics().CompletedTasks
	if after == 0 {
		t.Fatalf("task should complete after resume")
	}

	tp.StopNow()
}

// TestStopGraceful перевіряє коректне graceful-завершення з допрацюванням задач.
func TestStopGraceful(t *testing.T) {
	tp := NewThreadPool()
	if err := tp.Initialize(); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	_ = tp.Enqueue(Task{ID: "g1", Duration: 30 * time.Millisecond, EnqueuedAt: time.Now()})
	_ = tp.Enqueue(Task{ID: "g2", Duration: 30 * time.Millisecond, EnqueuedAt: time.Now()})

	tp.StopGraceful()
	m := tp.Metrics()
	if m.CompletedTasks < 2 {
		t.Fatalf("expected both tasks completed, got %d", m.CompletedTasks)
	}
}

// TestStopNowRejectsNewTasks перевіряє миттєву зупинку та заборону нових enqueue.
func TestStopNowRejectsNewTasks(t *testing.T) {
	tp := NewThreadPool()
	if err := tp.Initialize(); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	tp.StopNow()
	err := tp.Enqueue(Task{ID: "after-stop", Duration: 10 * time.Millisecond, EnqueuedAt: time.Now()})
	if err == nil {
		t.Fatalf("expected enqueue error after immediate stop")
	}
}
