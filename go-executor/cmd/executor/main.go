package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"kpi_software_dev_lab_2/go-executor/internal/pool"
)

// enqueueRequest описує payload для додавання задачі через HTTP API.
type enqueueRequest struct {
	ID              string `json:"id"`
	DurationSeconds *int   `json:"duration_seconds,omitempty"`
}

func main() {
	// Ініціалізуємо пул, який повністю відповідає параметрам 28 варіанту.
	threadPool := pool.NewThreadPool()
	if err := threadPool.Initialize(); err != nil {
		log.Fatalf("не вдалося ініціалізувати пул: %v", err)
	}

	// Реєструємо HTTP-ендпоінти для додавання задач та управління життєвим циклом.
	mux := http.NewServeMux()
	mux.HandleFunc("/enqueue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req enqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if req.ID == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}

		var err error
		if req.DurationSeconds == nil {
			err = threadPool.EnqueueWithRandomDuration(req.ID)
		} else {
			d := *req.DurationSeconds
			if d < 8 || d > 14 {
				http.Error(w, "duration_seconds must be in range 8..14", http.StatusBadRequest)
				return
			}
			err = threadPool.Enqueue(pool.Task{
				ID:         req.ID,
				Duration:   time.Duration(d) * time.Second,
				EnqueuedAt: time.Now(),
			})
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	})

	mux.HandleFunc("/pause", func(w http.ResponseWriter, r *http.Request) {
		if !isPost(r) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		threadPool.Pause()
		_, _ = w.Write([]byte(`{"status":"paused"}`))
	})

	mux.HandleFunc("/resume", func(w http.ResponseWriter, r *http.Request) {
		if !isPost(r) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		threadPool.Resume()
		_, _ = w.Write([]byte(`{"status":"running"}`))
	})

	mux.HandleFunc("/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if !isPost(r) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		mode := r.URL.Query().Get("mode")
		if mode == "immediate" {
			threadPool.StopNow()
			_, _ = w.Write([]byte(`{"status":"stopped_immediate"}`))
			return
		}
		if mode == "graceful" || mode == "" {
			threadPool.StopGraceful()
			_, _ = w.Write([]byte(`{"status":"stopped_graceful"}`))
			return
		}
		http.Error(w, errors.New("mode must be graceful or immediate").Error(), http.StatusBadRequest)
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(threadPool.Metrics())
	})

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Println("Executor is running at http://localhost:8080")
	log.Fatal(server.ListenAndServe())
}

// isPost допоміжно перевіряє HTTP-метод.
func isPost(r *http.Request) bool {
	return r.Method == http.MethodPost
}
