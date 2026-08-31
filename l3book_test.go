package main

import (
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal {
	v, err := decimal.NewFromString(s)
	if err != nil {
		panic(err)
	}
	return v
}

func TestUpdateQueueFIFO(t *testing.T) {
	t.Run("new price level creates a single order", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		if got := ob.bids["100.00"].sum(); !got.Equal(d("5")) {
			t.Fatalf("sum = %s, want 5", got)
		}
		if n := len(ob.bids["100.00"].orders); n != 1 {
			t.Fatalf("orders = %d, want 1", n)
		}
	})

	t.Run("quantity increase appends to the back of the queue", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.updateQueue(ob.bids, "100.00", d("8"))
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("8")) {
			t.Fatalf("sum = %s, want 8", q.sum())
		}
		if len(q.orders) != 2 {
			t.Fatalf("orders = %d, want 2 (original plus the new 3)", len(q.orders))
		}
		if !q.orders[len(q.orders)-1].Equal(d("3")) {
			t.Fatalf("appended order = %s, want 3", q.orders[len(q.orders)-1])
		}
	})

	t.Run("quantity decrease consumes from the front", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.updateQueue(ob.bids, "100.00", d("9")) // queue: [5, 4]
		ob.updateQueue(ob.bids, "100.00", d("6")) // consume 3 from the front
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("6")) {
			t.Fatalf("sum = %s, want 6", q.sum())
		}
		if !q.orders[0].Equal(d("2")) {
			t.Fatalf("front order = %s, want 2 (5 partially filled)", q.orders[0])
		}
	})

	t.Run("decrease past the front order removes it entirely", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.updateQueue(ob.bids, "100.00", d("9")) // queue: [5, 4]
		ob.updateQueue(ob.bids, "100.00", d("3")) // 5 fully gone, 4 partially
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("3")) {
			t.Fatalf("sum = %s, want 3", q.sum())
		}
		if len(q.orders) != 1 {
			t.Fatalf("orders = %d, want 1", len(q.orders))
		}
	})

	t.Run("zero quantity deletes the level via applyDelta", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.applyDelta(DepthUpdate{
			FinalID: 1,
			Bids:    []PriceLevel{{Price: "100.00", Qty: decimal.Zero}},
		})
		if _, ok := ob.bids["100.00"]; ok {
			t.Fatal("level still present after a zero-quantity update")
		}
	})
}
