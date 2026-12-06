package sis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	maxItems      = 100
	maxQuantity   = 1000
	maxPriceCents = 1_000_000_000
	maxFieldLen   = 64
	discountFloor = 10_000
	discountPct   = 10
	taxPct        = 12
)

var ErrInvalidOrder = errors.New("invalid order")

type Item struct {
	SKU        string `json:"sku"`
	Quantity   int    `json:"quantity"`
	PriceCents int64  `json:"price_cents"`
}

type Order struct {
	CustomerID string `json:"customer_id"`
	Items      []Item `json:"items"`
}

type Result struct {
	ItemCount     int   `json:"item_count"`
	SubtotalCents int64 `json:"subtotal_cents"`
	DiscountCents int64 `json:"discount_cents"`
	TaxCents      int64 `json:"tax_cents"`
	TotalCents    int64 `json:"total_cents"`
}

type Processor func(ctx context.Context, order Order) (Result, error)

func (o Order) Validate() error {
	var problems []string
	customer := strings.TrimSpace(o.CustomerID)
	if customer == "" {
		problems = append(problems, "customer_id is required")
	} else if len(customer) > maxFieldLen {
		problems = append(problems, "customer_id is too long")
	}
	if len(o.Items) == 0 {
		problems = append(problems, "items must not be empty")
	}
	if len(o.Items) > maxItems {
		problems = append(problems, fmt.Sprintf("items must not exceed %d", maxItems))
	}
	for i, item := range o.Items {
		sku := strings.TrimSpace(item.SKU)
		if sku == "" || len(sku) > maxFieldLen {
			problems = append(problems, fmt.Sprintf("items[%d].sku must be 1-%d characters", i, maxFieldLen))
		}
		if item.Quantity < 1 || item.Quantity > maxQuantity {
			problems = append(problems, fmt.Sprintf("items[%d].quantity must be 1-%d", i, maxQuantity))
		}
		if item.PriceCents < 1 || item.PriceCents > maxPriceCents {
			problems = append(problems, fmt.Sprintf("items[%d].price_cents must be 1-%d", i, maxPriceCents))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: %s", ErrInvalidOrder, strings.Join(problems, "; "))
	}
	return nil
}

func Calculate(o Order) Result {
	var subtotal int64
	count := 0
	for _, item := range o.Items {
		subtotal += item.PriceCents * int64(item.Quantity)
		count += item.Quantity
	}
	var discount int64
	if subtotal >= discountFloor {
		discount = subtotal * discountPct / 100
	}
	tax := (subtotal - discount) * taxPct / 100
	return Result{
		ItemCount:     count,
		SubtotalCents: subtotal,
		DiscountCents: discount,
		TaxCents:      tax,
		TotalCents:    subtotal - discount + tax,
	}
}

func NewProcessor(delay time.Duration) Processor {
	return func(ctx context.Context, o Order) (Result, error) {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-timer.C:
			return Calculate(o), nil
		}
	}
}
