package sis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const validBody = `{"customer_id":"c1","items":[{"sku":"A","quantity":2,"price_cents":500}]}`

type env struct {
	srv   *httptest.Server
	store *Store
	pool  *Pool
}

func newEnv(t *testing.T, cfg PoolConfig, p Processor) *env {
	t.Helper()
	store := NewStore()
	pool := NewPool(cfg, store, p)
	srv := httptest.NewServer(NewServer(store, pool).Handler())
	t.Cleanup(func() {
		srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = pool.Shutdown(ctx)
	})
	return &env{srv: srv, store: store, pool: pool}
}

func (e *env) post(t *testing.T, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(e.srv.URL+"/tasks", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func (e *env) get(t *testing.T, id string) (*http.Response, Task) {
	t.Helper()
	resp, err := http.Get(e.srv.URL + "/tasks/" + id)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var task Task
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
			t.Fatal(err)
		}
	}
	return resp, task
}

func decode[T any](t *testing.T, resp *http.Response) T {
	t.Helper()
	var v T
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func shutdown(t *testing.T, p *Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func blocking(started chan<- struct{}, release <-chan struct{}) Processor {
	return func(ctx context.Context, o Order) (Result, error) {
		started <- struct{}{}
		select {
		case <-release:
			return Calculate(o), nil
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	}
}

func TestCreateTaskSuccess(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 2, QueueSize: 4}, NewProcessor(0))
	resp := e.post(t, validBody)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type = %q", ct)
	}
	body := decode[map[string]string](t, resp)
	if !strings.HasPrefix(body["id"], "task-") || body["status"] != string(StatusQueued) {
		t.Fatalf("unexpected body %v", body)
	}
	if loc := resp.Header.Get("Location"); loc != "/tasks/"+body["id"] {
		t.Fatalf("location = %q", loc)
	}
}

func TestCreateTaskInvalidInput(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	tests := []struct {
		name string
		body string
		want int
	}{
		{"malformed json", `{"customer_id":`, http.StatusBadRequest},
		{"empty body", ``, http.StatusBadRequest},
		{"wrong type", `{"customer_id":5}`, http.StatusBadRequest},
		{"unknown field", `{"customer_id":"c","items":[],"x":1}`, http.StatusBadRequest},
		{"trailing data", validBody + `{}`, http.StatusBadRequest},
		{"no items", `{"customer_id":"c","items":[]}`, http.StatusUnprocessableEntity},
		{"bad quantity", `{"customer_id":"c","items":[{"sku":"A","quantity":0,"price_cents":5}]}`, http.StatusUnprocessableEntity},
		{"missing customer", `{"items":[{"sku":"A","quantity":1,"price_cents":5}]}`, http.StatusUnprocessableEntity},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := e.post(t, tt.body)
			if resp.StatusCode != tt.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.want)
			}
			if body := decode[map[string]string](t, resp); body["error"] == "" {
				t.Fatalf("missing error message: %v", body)
			}
		})
	}
	if e.store.Len() != 0 {
		t.Fatalf("invalid requests left %d tasks in store", e.store.Len())
	}
}

func TestCreateTaskBodyTooLarge(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	big := `{"customer_id":"` + strings.Repeat("x", maxBodyBytes) + `"}`
	if resp := e.post(t, big); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	resp, err := http.Get(e.srv.URL + "/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestGetExistingTask(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	id := decode[map[string]string](t, e.post(t, validBody))["id"]
	shutdown(t, e.pool)
	resp, task := e.get(t, id)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	want := Result{ItemCount: 2, SubtotalCents: 1000, TaxCents: 120, TotalCents: 1120}
	if task.ID != id || task.Status != StatusCompleted || task.Result == nil || *task.Result != want {
		t.Fatalf("unexpected task %+v", task)
	}
}

func TestGetNonexistentTask(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	resp, _ := e.get(t, "task-missing")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestAsyncProcessingThroughPool(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, blocking(started, release))

	resp := e.post(t, validBody)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	id := decode[map[string]string](t, resp)["id"]

	<-started
	_, task := e.get(t, id)
	if task.Status != StatusProcessing || task.Result != nil {
		t.Fatalf("expected processing without result, got %+v", task)
	}

	close(release)
	shutdown(t, e.pool)
	_, task = e.get(t, id)
	if task.Status != StatusCompleted || task.Result == nil || task.Result.TotalCents != 1120 {
		t.Fatalf("expected completed result, got %+v", task)
	}
}

func TestConcurrentRequests(t *testing.T) {
	const n = 50
	e := newEnv(t, PoolConfig{Workers: 4, QueueSize: n}, NewProcessor(0))

	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := e.post(t, validBody)
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("status = %d", resp.StatusCode)
				return
			}
			ids[i] = decode[map[string]string](t, resp)["id"]
		}()
	}
	wg.Wait()

	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" || seen[id] {
			t.Fatalf("missing or duplicate id %q", id)
		}
		seen[id] = true
	}

	shutdown(t, e.pool)
	for _, id := range ids {
		if _, task := e.get(t, id); task.Status != StatusCompleted {
			t.Fatalf("task %s status = %s", id, task.Status)
		}
	}
}

func TestQueueFull(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, blocking(started, release))

	first := decode[map[string]string](t, e.post(t, validBody))["id"]
	<-started
	second := e.post(t, validBody)
	if second.StatusCode != http.StatusAccepted {
		t.Fatalf("second status = %d", second.StatusCode)
	}
	third := e.post(t, validBody)
	if third.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("third status = %d, want 503", third.StatusCode)
	}
	if third.Header.Get("Retry-After") == "" {
		t.Fatal("missing Retry-After header")
	}
	if e.store.Len() != 2 {
		t.Fatalf("store has %d tasks, want 2 (rejected task must not be stored)", e.store.Len())
	}

	close(release)
	shutdown(t, e.pool)
	if _, task := e.get(t, first); task.Status != StatusCompleted {
		t.Fatalf("first task status = %s", task.Status)
	}
}

func TestSubmitWithCanceledContext(t *testing.T) {
	store := NewStore()
	pool := NewPool(PoolConfig{Workers: 1, QueueSize: 1}, store, NewProcessor(0))
	task := store.Create(validOrder())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pool.Submit(ctx, task.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	shutdown(t, pool)
	if got, _ := store.Get(task.ID); got.Status != StatusQueued {
		t.Fatalf("task must not be processed, status = %s", got.Status)
	}
}

func TestRequestContextDoesNotCancelAcceptedTask(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	store := NewStore()
	pool := NewPool(PoolConfig{Workers: 1, QueueSize: 1}, store, blocking(started, release))
	handler := NewServer(store, pool).Handler()

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", bytes.NewBufferString(validBody)).WithContext(ctx)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}

	<-started
	cancel()
	close(release)
	shutdown(t, pool)

	task, _ := store.Get(body["id"])
	if task.Status != StatusCompleted {
		t.Fatalf("status = %s, want completed after request context canceled", task.Status)
	}
}

func TestTaskTimeout(t *testing.T) {
	store := NewStore()
	pool := NewPool(PoolConfig{Workers: 1, QueueSize: 1, TaskTimeout: 20 * time.Millisecond}, store, NewProcessor(time.Hour))
	task := store.Create(validOrder())
	if err := pool.Submit(context.Background(), task.ID); err != nil {
		t.Fatal(err)
	}
	shutdown(t, pool)
	got, _ := store.Get(task.ID)
	if got.Status != StatusTimedOut || got.Result != nil || got.Error == "" {
		t.Fatalf("unexpected task %+v", got)
	}
}

func TestShutdownDeadlineCancelsInFlightTasks(t *testing.T) {
	started := make(chan struct{}, 1)
	store := NewStore()
	slow := func(ctx context.Context, o Order) (Result, error) {
		started <- struct{}{}
		return NewProcessor(time.Hour)(ctx, o)
	}
	pool := NewPool(PoolConfig{Workers: 1, QueueSize: 2}, store, slow)
	running := store.Create(validOrder())
	waiting := store.Create(validOrder())
	for _, id := range []string{running.ID, waiting.ID} {
		if err := pool.Submit(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := pool.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
	for _, id := range []string{running.ID, waiting.ID} {
		got, _ := store.Get(id)
		if got.Status != StatusCanceled || got.Result != nil {
			t.Fatalf("task %s: unexpected %+v", id, got)
		}
	}
}

func TestGracefulShutdownFinishesAcceptedTasks(t *testing.T) {
	store := NewStore()
	pool := NewPool(PoolConfig{Workers: 3, QueueSize: 10}, store, NewProcessor(5*time.Millisecond))
	var ids []string
	for range 10 {
		task := store.Create(validOrder())
		if err := pool.Submit(context.Background(), task.ID); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
	}
	shutdown(t, pool)
	for _, id := range ids {
		if got, _ := store.Get(id); got.Status != StatusCompleted {
			t.Fatalf("task %s status = %s", id, got.Status)
		}
	}
	shutdown(t, pool)
}

func TestSubmitRejectedAfterShutdownBegins(t *testing.T) {
	e := newEnv(t, PoolConfig{Workers: 1, QueueSize: 1}, NewProcessor(0))
	e.pool.Close()

	if err := e.pool.Submit(context.Background(), "x"); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v, want ErrClosed", err)
	}
	resp := e.post(t, validBody)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if e.store.Len() != 0 {
		t.Fatalf("rejected task left in store")
	}
}

func TestConcurrentSubmitAndShutdown(t *testing.T) {
	store := NewStore()
	pool := NewPool(PoolConfig{Workers: 2, QueueSize: 8}, store, NewProcessor(0))
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task := store.Create(validOrder())
			if err := pool.Submit(context.Background(), task.ID); err != nil &&
				!errors.Is(err, ErrClosed) && !errors.Is(err, ErrQueueFull) {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	shutdown(t, pool)
	wg.Wait()
}

func TestRunGracefulShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, ln, Config{Workers: 2, QueueSize: 4, ProcessDelay: 10 * time.Millisecond, ShutdownTimeout: 5 * time.Second})
	}()

	resp, err := http.Post("http://"+addr+"/tasks", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	stop()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if conn, err := net.Dial("tcp", addr); err == nil {
		conn.Close()
		t.Fatal("server still accepting connections after shutdown")
	}
}

func TestRunShutdownTimeoutIsReported(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, ln, Config{Workers: 1, QueueSize: 1, ProcessDelay: time.Hour, ShutdownTimeout: 50 * time.Millisecond})
	}()

	resp, err := http.Post("http://"+addr+"/tasks", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	stop()
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
}
