package sis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func validOrder() Order {
	return Order{CustomerID: "c1", Items: []Item{{SKU: "A", Quantity: 2, PriceCents: 500}}}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Order)
		wantErr string
	}{
		{"valid", func(*Order) {}, ""},
		{"missing customer", func(o *Order) { o.CustomerID = "  " }, "customer_id is required"},
		{"no items", func(o *Order) { o.Items = nil }, "items must not be empty"},
		{"bad quantity", func(o *Order) { o.Items[0].Quantity = 0 }, "quantity"},
		{"bad price", func(o *Order) { o.Items[0].PriceCents = -1 }, "price_cents"},
		{"bad sku", func(o *Order) { o.Items[0].SKU = "" }, "sku"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := validOrder()
			tt.mutate(&o)
			err := o.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidOrder) || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want ErrInvalidOrder containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestCalculate(t *testing.T) {
	small := Calculate(validOrder())
	wantSmall := Result{ItemCount: 2, SubtotalCents: 1000, TaxCents: 120, TotalCents: 1120}
	if small != wantSmall {
		t.Fatalf("got %+v, want %+v", small, wantSmall)
	}
	big := Calculate(Order{CustomerID: "c", Items: []Item{{SKU: "B", Quantity: 10, PriceCents: 2000}}})
	wantBig := Result{ItemCount: 10, SubtotalCents: 20000, DiscountCents: 2000, TaxCents: 2160, TotalCents: 20160}
	if big != wantBig {
		t.Fatalf("got %+v, want %+v", big, wantBig)
	}
}

func TestProcessorHonorsContext(t *testing.T) {
	p := NewProcessor(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p(ctx, validOrder()); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if _, err := p(ctx, validOrder()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
}

func TestStoreLifecycle(t *testing.T) {
	s := NewStore()
	task := s.Create(validOrder())
	if task.Status != StatusQueued {
		t.Fatalf("status = %s", task.Status)
	}
	if _, ok := s.start(task.ID); !ok {
		t.Fatal("start failed")
	}
	if _, ok := s.start(task.ID); ok {
		t.Fatal("task started twice")
	}
	s.complete(task.ID, Result{TotalCents: 1})
	got, _ := s.Get(task.ID)
	if got.Status != StatusCompleted || got.Result == nil || got.Result.TotalCents != 1 {
		t.Fatalf("unexpected task %+v", got)
	}
	s.Delete(task.ID)
	if _, ok := s.Get(task.ID); ok || s.Len() != 0 {
		t.Fatal("task not deleted")
	}
}
