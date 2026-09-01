package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/shopspring/decimal"
)

// seqVerdict is the outcome of validating one DepthUpdate against the book's
// current sequence id. Sequencing is not on the Venue interface because only
// diff-based venues have the concept.
type seqVerdict int

const (
	seqApply   seqVerdict = iota // in order, apply it
	seqDiscard                   // predates the snapshot, drop silently
	seqGap                       // gap detected, book unusable, resync
)

// acceptPerp implements Binance USD-M futures diff-depth sequencing.
//
// From the Binance docs:
//   - Drop any event where u is < lastUpdateId in the snapshot.
//   - The first processed event should have U <= lastUpdateid AND u >= lastUpdateid.
//   - Thereafter each new event's pu should equal the previous event's u.
//
// Note the first-event condition has NO +1. Spot uses lastUpdateId+1; futures
// does not. Using spot's form here rejects the correct first event and gap-loops
// forever at startup.
func acceptPerp(lastID int64, first bool, upd DepthUpdate) seqVerdict {
	if upd.FinalID < lastID {
		return seqDiscard
	}
	if first {
		if upd.FirstID <= lastID && lastID <= upd.FinalID {
			return seqApply
		}
		return seqGap
	}
	if upd.PrevID == lastID {
		return seqApply
	}
	return seqGap
}

// acceptSpot implements Binance spot diff-depth sequencing. Spot sends no pu.
//
// From the Binance docs:
//   - Discard any event where u is <= lastUpdateid of the snapshot.
//   - If U is greater than the local book's id + 1, events were missed.
//   - Normally U of the next event equals u+1 of the previous event.
//
// The rule is uniform, so there is no first-event special case and `first` is
// unused. It is kept so acceptSpot and acceptPerp share a signature and can be
// stored as a field on binanceVenue.
func acceptSpot(lastID int64, first bool, upd DepthUpdate) seqVerdict {
	_ = first
	if upd.FinalID <= lastID {
		return seqDiscard
	}
	if upd.FirstID > lastID+1 {
		return seqGap
	}
	return seqApply
}

// binanceDepthMsg is the diff-depth payload. Both spot and futures use this
// shape; futures additionally sets pu.
//
// Every field is exported. The pre-existing binanceWSUpdate in main.go
// declares `u` in lowercase, which makes it unexported so encoding/json can
// never populate it and the final update id is always zero — that is the
// defect this type exists to fix. main.go's copy is untouched here; it is
// removed in a later task.
type binanceDepthMsg struct {
	FirstID int64      `json:"U"`
	FinalID int64      `json:"u"`
	PrevID  int64      `json:"pu"` // futures only; absent on spot, decodes to 0
	Bids    [][]string `json:"b"`
	Asks    [][]string `json:"a"`
}

type binanceDepthSnapshot struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"`
	Asks         [][]string `json:"asks"`
}

// parseLevels converts Binance's [["price","qty"], ...] into []PriceLevel.
// Malformed entries are skipped rather than failing the whole message.
func parseLevels(raw [][]string) []PriceLevel {
	out := make([]PriceLevel, 0, len(raw))
	for _, e := range raw {
		if len(e) < 2 {
			continue
		}
		qty, err := decimal.NewFromString(e[1])
		if err != nil {
			continue
		}
		out = append(out, PriceLevel{Price: e[0], Qty: qty})
	}
	return out
}

func (m *binanceDepthMsg) toUpdate() DepthUpdate {
	return DepthUpdate{
		FirstID: m.FirstID,
		FinalID: m.FinalID,
		PrevID:  m.PrevID,
		Bids:    parseLevels(m.Bids),
		Asks:    parseLevels(m.Asks),
	}
}

// binanceVenue implements Venue for both Binance USD-M futures and Binance
// spot. The two hosts differ only in URLs, sequencing rule, and whether a
// fetched snapshot must be checked against the pre-snapshot buffer.
type binanceVenue struct {
	id       VenueID
	label    string
	wsURL    string // %s is the lower-cased symbol
	depthURL string // %s is the upper-cased symbol
	infoURL  string
	// needSnapshotAfterBuffer is true for spot, which must discard a snapshot
	// whose lastUpdateId predates the first buffered event's U.
	needSnapshotAfterBuffer bool
	accept                  func(lastID int64, first bool, upd DepthUpdate) seqVerdict
}

func NewBinancePerp() Venue {
	return &binanceVenue{
		id:       VenueBinancePerp,
		label:    "Binance Perp",
		wsURL:    "wss://fstream.binance.com/ws/%s@depth@100ms",
		depthURL: "https://fapi.binance.com/fapi/v1/depth?symbol=%s&limit=1000",
		infoURL:  "https://fapi.binance.com/fapi/v1/exchangeInfo",
		accept:   acceptPerp,
	}
}

func NewBinanceSpot() Venue {
	return &binanceVenue{
		id:                      VenueBinanceSpot,
		label:                   "Binance Spot",
		wsURL:                   "wss://stream.binance.com:9443/ws/%s@depth@100ms",
		depthURL:                "https://api.binance.com/api/v3/depth?symbol=%s&limit=1000",
		infoURL:                 "https://api.binance.com/api/v3/exchangeInfo",
		needSnapshotAfterBuffer: true,
		accept:                  acceptSpot,
	}
}

func (v *binanceVenue) ID() VenueID   { return v.id }
func (v *binanceVenue) Label() string { return v.label }

// ExchangeInfo fetches exchange metadata over REST and reduces it to the
// precision the engine needs.
//
// Every non-error return path must yield a non-nil *PrecisionInfo:
// PrecisionManager.Get (precision.go) calls this as its fetch closure and
// dereferences the result unconditionally whenever the error is nil, so a
// (nil, nil) return here would panic the caller. Every `return nil, ...`
// below pairs with a non-nil error, and the only nil-error return
// (`return out, nil`) always constructs out first.
func (v *binanceVenue) ExchangeInfo(ctx context.Context, symbol string) (*PrecisionInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.infoURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("exchangeInfo: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("exchangeInfo: status %d", resp.StatusCode)
	}

	var info ExchangeInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, fmt.Errorf("exchangeInfo decode: %w", err)
	}

	want := strings.ToUpper(symbol)
	for _, s := range info.Symbols {
		if s.Symbol != want {
			continue
		}
		out := &PrecisionInfo{
			Symbol:         want,
			PricePrecision: 2,
			QtyPrecision:   2,
			TickSize:       "0.01",
			StepSize:       "0.01",
		}
		for _, f := range s.Filters {
			switch f.FilterType {
			case "PRICE_FILTER":
				if f.TickSize != "" {
					out.TickSize = f.TickSize
					out.PricePrecision = calculatePrecision(f.TickSize)
				}
			case "LOT_SIZE":
				if f.StepSize != "" {
					out.StepSize = f.StepSize
					out.QtyPrecision = calculatePrecision(f.StepSize)
				}
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("symbol %s not listed on %s", want, v.id)
}

// Run owns the reconnect loop: sync once, and on any failure back off with
// jitter and try again. It only returns when ctx is cancelled.
func (v *binanceVenue) Run(ctx context.Context, symbol string, sink Sink) error {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err := v.syncOnce(ctx, symbol, sink)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		sink.OnStatus(StatusResyncing, err)
		log.Printf("%s: %v — reconnecting in %s", v.id, err, backoff)

		// Exponential backoff with jitter, capped at 30s. Binance drops every
		// 24h regardless, so this path runs in normal operation.
		jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff + jitter):
		}
		if backoff < 30*time.Second {
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
}

// syncOnce runs one full connect-sync-stream cycle. It returns on any
// condition that requires starting over: a gap, a read error, or a closed
// socket.
//
// Goroutine lifetime: this function starts two background goroutines (the
// socket closer and the pinger), both tied to the local `done` channel in
// addition to ctx.Done(). `done` is closed by defer on every return path —
// success is impossible here since every path is an error return, but "every
// return" includes all of them uniformly — so both goroutines are guaranteed
// to observe an exit signal and terminate as soon as this call returns, not
// only when the whole ctx is cancelled. Run calls syncOnce in a loop and a
// fresh syncOnce call makes a fresh `done`, so nothing carries over between
// cycles. Without `done`, each of the two goroutines would leak until ctx is
// cancelled, and since syncOnce returns on every sequence gap, every read
// error and Binance's routine 24h disconnect — far more often than ctx is
// ever cancelled on a long-running process — that leak would be unbounded.
func (v *binanceVenue) syncOnce(ctx context.Context, symbol string, sink Sink) error {
	sink.OnStatus(StatusConnecting, nil)

	wsURL := fmt.Sprintf(v.wsURL, strings.ToLower(symbol))
	dialCtx, cancelDial := context.WithTimeout(ctx, 10*time.Second)
	defer cancelDial()
	conn, _, err := websocket.DefaultDialer.DialContext(dialCtx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial %s: %w", wsURL, err)
	}
	defer conn.Close()

	// done gives every goroutine started below a per-cycle exit signal. It is
	// closed by defer, so it fires on every return from this function.
	done := make(chan struct{})
	defer close(done)

	// Close the socket when the context ends so the blocking read below
	// unblocks. Also exits via done, so it cannot outlive this sync cycle.
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()

	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(70 * time.Second))
	})
	if err := conn.SetReadDeadline(time.Now().Add(70 * time.Second)); err != nil {
		return err
	}
	pinger := time.NewTicker(30 * time.Second)
	defer pinger.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-pinger.C:
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
			}
		}
	}()

	sink.OnStatus(StatusSyncing, nil)

	// Buffer events while the REST snapshot is in flight.
	var buffered []DepthUpdate
	readOne := func() (DepthUpdate, error) {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return DepthUpdate{}, err
		}
		var msg binanceDepthMsg
		if err := json.Unmarshal(raw, &msg); err != nil {
			return DepthUpdate{}, fmt.Errorf("decode depth: %w", err)
		}
		return msg.toUpdate(), nil
	}

	first, err := readOne()
	if err != nil {
		return err
	}
	buffered = append(buffered, first)

	snap, err := v.fetchSnapshot(ctx, symbol)
	if err != nil {
		return err
	}

	// Spot only: a snapshot older than the first buffered event is unusable.
	if v.needSnapshotAfterBuffer && snap.LastUpdateID < buffered[0].FirstID {
		return fmt.Errorf("snapshot %d predates first buffered event U=%d",
			snap.LastUpdateID, buffered[0].FirstID)
	}

	sink.OnSnapshot(*snap)
	lastID := snap.LastUpdateID
	isFirst := true

	applyOne := func(upd DepthUpdate) error {
		switch v.accept(lastID, isFirst, upd) {
		case seqDiscard:
			return nil
		case seqGap:
			return fmt.Errorf("sequence gap: lastID=%d U=%d u=%d pu=%d",
				lastID, upd.FirstID, upd.FinalID, upd.PrevID)
		}
		sink.OnDepthUpdate(upd)
		lastID = upd.FinalID
		isFirst = false
		return nil
	}

	for _, upd := range buffered {
		if err := applyOne(upd); err != nil {
			return err
		}
	}

	sink.OnStatus(StatusLive, nil)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		upd, err := readOne()
		if err != nil {
			return err
		}
		if err := applyOne(upd); err != nil {
			return err
		}
	}
}

func (v *binanceVenue) fetchSnapshot(ctx context.Context, symbol string) (*Snapshot, error) {
	url := fmt.Sprintf(v.depthURL, strings.ToUpper(symbol))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("depth snapshot: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("depth snapshot: status %d", resp.StatusCode)
	}

	var raw binanceDepthSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, fmt.Errorf("depth snapshot decode: %w", err)
	}
	if raw.LastUpdateID == 0 {
		return nil, fmt.Errorf("depth snapshot: lastUpdateId is zero")
	}
	return &Snapshot{
		LastUpdateID: raw.LastUpdateID,
		Bids:         parseLevels(raw.Bids),
		Asks:         parseLevels(raw.Asks),
	}, nil
}
