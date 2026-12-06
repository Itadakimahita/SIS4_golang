package sis

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrQueueFull = errors.New("task queue is full")
	ErrClosed    = errors.New("worker pool is shut down")
)

type PoolConfig struct {
	Workers     int
	QueueSize   int
	TaskTimeout time.Duration
}

type Pool struct {
	store   *Store
	process Processor
	timeout time.Duration
	queue   chan string
	base    context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	mu      sync.RWMutex
	closed  bool
}

func NewPool(cfg PoolConfig, store *Store, process Processor) *Pool {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.QueueSize < 1 {
		cfg.QueueSize = 1
	}
	base, cancel := context.WithCancel(context.Background())
	p := &Pool{
		store:   store,
		process: process,
		timeout: cfg.TaskTimeout,
		queue:   make(chan string, cfg.QueueSize),
		base:    base,
		cancel:  cancel,
	}
	p.wg.Add(cfg.Workers)
	for range cfg.Workers {
		go p.worker()
	}
	return p
}

func (p *Pool) Submit(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	select {
	case p.queue <- id:
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
}

func (p *Pool) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		p.cancel()
		return nil
	case <-ctx.Done():
		p.cancel()
		<-done
		return fmt.Errorf("worker pool shutdown interrupted: %w", ctx.Err())
	}
}

func (p *Pool) Shutdown(ctx context.Context) error {
	p.Close()
	return p.Wait(ctx)
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		p.handle(id)
	}
}

func (p *Pool) handle(id string) {
	order, ok := p.store.start(id)
	if !ok {
		return
	}
	ctx := p.base
	if p.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(p.base, p.timeout)
		defer cancel()
	}
	result, err := p.process(ctx, order)
	switch {
	case err == nil:
		p.store.complete(id, result)
	case errors.Is(err, context.DeadlineExceeded):
		p.store.fail(id, StatusTimedOut, "processing timed out")
	case errors.Is(err, context.Canceled):
		p.store.fail(id, StatusCanceled, "processing canceled")
	default:
		p.store.fail(id, StatusFailed, err.Error())
	}
}
