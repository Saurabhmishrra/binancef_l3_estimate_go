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

// assertOrders checks both the length and the exact per-order values of got,
// in order. Comparing sum alone can't distinguish a correct cascade from a
// wrong one that happens to land on the same total.
func assertOrders(t *testing.T, got []decimal.Decimal, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("orders = %v, want %v", got, want)
	}
	for i, w := range want {
		if !got[i].Equal(d(w)) {
			t.Fatalf("orders = %v, want %v", got, want)
		}
	}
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

	t.Run("multi-order cascade consumes largest orders in sequence", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.updateQueue(ob.bids, "100.00", d("9"))  // queue: [5, 4]
		ob.updateQueue(ob.bids, "100.00", d("11")) // queue: [5, 4, 2]
		// decrease to 3 -> diff 8. No order equals 8, so cascade from the
		// largest: remove 5 entirely (remaining 8-5=3), then 4 is greater
		// than the remaining 3, so it is only partially reduced to 1. The
		// smallest order (2) is never reached and stays untouched.
		ob.updateQueue(ob.bids, "100.00", d("3"))
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("3")) {
			t.Fatalf("sum = %s, want 3", q.sum())
		}
		assertOrders(t, q.orders, "1", "2")
	})

	t.Run("cascade landing exactly on a two-order boundary leaves the rest untouched", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("6"))
		ob.updateQueue(ob.bids, "100.00", d("11")) // queue: [6, 5]
		ob.updateQueue(ob.bids, "100.00", d("14")) // queue: [6, 5, 3]
		// decrease to 3 -> diff 11, which is exactly 6+5 (the two largest
		// orders). The cascade removes both in full (remaining hits exactly
		// zero, so the loop stops) and never touches the third order (3).
		ob.updateQueue(ob.bids, "100.00", d("3"))
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("3")) {
			t.Fatalf("sum = %s, want 3", q.sum())
		}
		assertOrders(t, q.orders, "3")
	})

	t.Run("exact match short-circuits without cascading", func(t *testing.T) {
		ob := NewL3OrderBook(VenueBinancePerp, "ETHUSDT")
		ob.updateQueue(ob.bids, "100.00", d("5"))
		ob.updateQueue(ob.bids, "100.00", d("9"))  // queue: [5, 4]
		ob.updateQueue(ob.bids, "100.00", d("11")) // queue: [5, 4, 2]
		// decrease to 7 -> diff 4, which exactly matches the middle order.
		// The exact-match scan must remove that order (5, 2) and return
		// before ever consulting largestOrderIndex. If the cascade ran
		// instead, it would reduce the largest order (5) by 4 down to 1,
		// giving [1, 4, 2] - same sum (7), different slice - so checking
		// the slice (not just the sum) is what catches a wrong strategy.
		ob.updateQueue(ob.bids, "100.00", d("7"))
		q := ob.bids["100.00"]
		if !q.sum().Equal(d("7")) {
			t.Fatalf("sum = %s, want 7", q.sum())
		}
		assertOrders(t, q.orders, "5", "2")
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
