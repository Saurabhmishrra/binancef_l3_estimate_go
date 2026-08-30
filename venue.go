package main

import (
	"context"

	"github.com/shopspring/decimal"
)

// VenueID identifies a market data source. Spot and perpetuals on the same
// exchange are distinct venues: they have different tick sizes, different
// sequencing rules, and different books.
type VenueID string

const (
	VenueBinancePerp VenueID = "binance-perp"
	VenueBinanceSpot VenueID = "binance-spot"
)

// PriceLevel is one aggregated price level. Price stays a string because the
// engine keys queues on the exact string the exchange sent; converting to a
// float and back would merge levels that the exchange considers distinct.
type PriceLevel struct {
	Price string
	Qty   decimal.Decimal
}

// Snapshot is a full book state with the sequence id it was taken at.
type Snapshot struct {
	LastUpdateID int64
	Bids         []PriceLevel
	Asks         []PriceLevel
}

// DepthUpdate is one incremental diff. Field names are venue-neutral; the
// Binance wire names are U, u and pu respectively.
type DepthUpdate struct {
	FirstID int64 // Binance U
	FinalID int64 // Binance u
	PrevID  int64 // Binance pu; 0 on venues that do not send it
	Bids    []PriceLevel
	Asks    []PriceLevel
}

// Status is a venue's lifecycle state, surfaced to the UI.
type Status string

const (
	StatusConnecting Status = "connecting"
	StatusSyncing    Status = "syncing"
	StatusLive       Status = "live"
	StatusResyncing  Status = "resyncing"
	StatusStale      Status = "stale"
	StatusError      Status = "error"
)

// Sink receives everything a venue produces. Hub implements it.
type Sink interface {
	// OnSnapshot replaces the book wholesale and opens a new sync generation.
	OnSnapshot(Snapshot)
	// OnDepthUpdate delivers an in-order, already-validated delta.
	OnDepthUpdate(DepthUpdate)
	// OnStatus reports a lifecycle transition. err may be nil.
	OnStatus(Status, error)
}

// Venue is one market data source.
type Venue interface {
	ID() VenueID
	Label() string
	ExchangeInfo(ctx context.Context, symbol string) (*PrecisionInfo, error)
	// Run owns the venue's entire lifecycle: connect, snapshot, sync, stream,
	// detect desync, resync. It returns only when ctx is cancelled or the venue
	// has failed unrecoverably.
	Run(ctx context.Context, symbol string, sink Sink) error
}
