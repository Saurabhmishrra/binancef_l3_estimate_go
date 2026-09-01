package main

import (
	"encoding/json"
	"testing"

	"github.com/shopspring/decimal"
)

func TestAcceptPerp(t *testing.T) {
	tests := []struct {
		name   string
		lastID int64
		first  bool
		upd    DepthUpdate
		want   seqVerdict
	}{
		// Pre-snapshot events. Futures drops u < lastUpdateId (strictly less).
		{"stale event before snapshot", 100, true, DepthUpdate{FirstID: 90, FinalID: 99}, seqDiscard},

		// First event must STRADDLE the snapshot id: U <= lastID AND u >= lastID.
		// Note: no +1. That form is spot-only.
		{"first straddles snapshot", 100, true, DepthUpdate{FirstID: 95, FinalID: 105}, seqApply},
		{"first starts exactly at snapshot", 100, true, DepthUpdate{FirstID: 100, FinalID: 105}, seqApply},
		{"first ends exactly at snapshot", 100, true, DepthUpdate{FirstID: 95, FinalID: 100}, seqApply},
		{"first entirely after snapshot is a gap", 100, true, DepthUpdate{FirstID: 101, FinalID: 110}, seqGap},

		// Steady state keys off pu.
		{"continuation pu matches", 105, false, DepthUpdate{FirstID: 106, FinalID: 110, PrevID: 105}, seqApply},
		{"continuation pu ahead is a gap", 105, false, DepthUpdate{FirstID: 108, FinalID: 112, PrevID: 107}, seqGap},
		{"continuation pu behind is a gap", 105, false, DepthUpdate{FirstID: 106, FinalID: 110, PrevID: 103}, seqGap},
		{"replayed event discarded before pu check", 105, false, DepthUpdate{FirstID: 100, FinalID: 104, PrevID: 99}, seqDiscard},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := acceptPerp(tt.lastID, tt.first, tt.upd); got != tt.want {
				t.Errorf("acceptPerp(%d, %v, %+v) = %v, want %v", tt.lastID, tt.first, tt.upd, got, tt.want)
			}
		})
	}
}

func TestAcceptSpot(t *testing.T) {
	// Spot's rule is uniform: no first-event special case. The `first` argument
	// is ignored, which these cases assert by passing both values.
	tests := []struct {
		name   string
		lastID int64
		first  bool
		upd    DepthUpdate
		want   seqVerdict
	}{
		// Spot drops u <= lastUpdateId (less than OR EQUAL, unlike futures).
		{"stale event before snapshot", 100, true, DepthUpdate{FirstID: 90, FinalID: 99}, seqDiscard},
		{"event ending exactly at snapshot is stale", 100, true, DepthUpdate{FirstID: 95, FinalID: 100}, seqDiscard},

		{"first straddles snapshot", 100, true, DepthUpdate{FirstID: 95, FinalID: 105}, seqApply},
		{"first starts exactly at lastID+1", 100, true, DepthUpdate{FirstID: 101, FinalID: 105}, seqApply},
		{"first starts past lastID+1 is a gap", 100, true, DepthUpdate{FirstID: 102, FinalID: 110}, seqGap},

		{"continuation contiguous", 105, false, DepthUpdate{FirstID: 106, FinalID: 110}, seqApply},
		{"continuation with a hole is a gap", 105, false, DepthUpdate{FirstID: 108, FinalID: 112}, seqGap},
		{"first flag is ignored", 105, true, DepthUpdate{FirstID: 106, FinalID: 110}, seqApply},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := acceptSpot(tt.lastID, tt.first, tt.upd); got != tt.want {
				t.Errorf("acceptSpot(%d, %v, %+v) = %v, want %v", tt.lastID, tt.first, tt.upd, got, tt.want)
			}
		})
	}
}

// TestNewBinanceVenueWiring guards NewBinancePerp/NewBinanceSpot's wiring:
// which host each venue points at, which accept function it binds, and
// whether it needs the spot-only post-buffer snapshot staleness check.
//
// TestAcceptPerp and TestAcceptSpot above cover acceptPerp/acceptSpot in
// isolation, but neither touches which constructor binds which one. Swapping
// `accept: acceptPerp` and `accept: acceptSpot` between NewBinancePerp and
// NewBinanceSpot would still pass every other test in this file — it would
// only surface live, as a perp book that gap-loops forever at startup
// because it was validated against spot's lastID+1 straddle instead of
// perp's no-+1 straddle. This test calls through the constructors (not the
// bare functions) so a swap fails here.
func TestNewBinanceVenueWiring(t *testing.T) {
	// acceptPerp and acceptSpot disagree on this one input. At lastID=100,
	// an event starting at FirstID=101 sits exactly at lastID+1: spot's rule
	// allows U <= lastID+1, so this straddles and applies; perp's rule has
	// no +1 and requires U <= lastID, so the identical input is a gap.
	const lastID = int64(100)
	distinguishing := DepthUpdate{FirstID: 101, FinalID: 105}

	tests := []struct {
		name                     string
		venue                    Venue
		wantID                   VenueID
		wantWSURL                string
		wantDepthURL             string
		wantInfoURL              string
		wantNeedSnapshotAfterBuf bool
		wantAcceptVerdict        seqVerdict
	}{
		{
			name:                     "perp",
			venue:                    NewBinancePerp(),
			wantID:                   VenueBinancePerp,
			wantWSURL:                "wss://fstream.binance.com/ws/%s@depth@100ms",
			wantDepthURL:             "https://fapi.binance.com/fapi/v1/depth?symbol=%s&limit=1000",
			wantInfoURL:              "https://fapi.binance.com/fapi/v1/exchangeInfo",
			wantNeedSnapshotAfterBuf: false,
			wantAcceptVerdict:        seqGap,
		},
		{
			name:                     "spot",
			venue:                    NewBinanceSpot(),
			wantID:                   VenueBinanceSpot,
			wantWSURL:                "wss://stream.binance.com:9443/ws/%s@depth@100ms",
			wantDepthURL:             "https://api.binance.com/api/v3/depth?symbol=%s&limit=1000",
			wantInfoURL:              "https://api.binance.com/api/v3/exchangeInfo",
			wantNeedSnapshotAfterBuf: true,
			wantAcceptVerdict:        seqApply,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bv, ok := tt.venue.(*binanceVenue)
			if !ok {
				t.Fatalf("venue is %T, want *binanceVenue", tt.venue)
			}
			if bv.id != tt.wantID {
				t.Errorf("id = %v, want %v", bv.id, tt.wantID)
			}
			// Exact-string checks rather than strings.Contains: "fapi" and
			// "fstream" (perp) each contain spot's host ("api"/"stream") as
			// a trailing substring, so a Contains check on spot's expected
			// host would still pass even if spot were wired to perp's URL.
			if bv.wsURL != tt.wantWSURL {
				t.Errorf("wsURL = %q, want %q", bv.wsURL, tt.wantWSURL)
			}
			if bv.depthURL != tt.wantDepthURL {
				t.Errorf("depthURL = %q, want %q", bv.depthURL, tt.wantDepthURL)
			}
			if bv.infoURL != tt.wantInfoURL {
				t.Errorf("infoURL = %q, want %q", bv.infoURL, tt.wantInfoURL)
			}
			if bv.needSnapshotAfterBuffer != tt.wantNeedSnapshotAfterBuf {
				t.Errorf("needSnapshotAfterBuffer = %v, want %v", bv.needSnapshotAfterBuffer, tt.wantNeedSnapshotAfterBuf)
			}
			if bv.accept == nil {
				t.Fatalf("accept is nil")
			}
			if got := bv.accept(lastID, true, distinguishing); got != tt.wantAcceptVerdict {
				t.Errorf("accept(%d, true, %+v) = %v, want %v (fails if acceptPerp/acceptSpot are swapped between constructors)",
					lastID, distinguishing, got, tt.wantAcceptVerdict)
			}
		})
	}
}

// TestParseLevels confirms malformed entries are skipped rather than failing
// the whole message, and that well-formed entries decode to the right price
// (kept as the exact wire string) and quantity (decimal).
func TestParseLevels(t *testing.T) {
	raw := [][]string{
		{"100.50", "1.5"},          // good
		{"only-one-field"},         // too short, skipped
		{"100.60", "not-a-number"}, // bad qty, skipped
		{"100.70", "2.25"},         // good
		{},                         // empty, skipped
	}

	got := parseLevels(raw)
	if len(got) != 2 {
		t.Fatalf("parseLevels() returned %d levels, want 2: %+v", len(got), got)
	}
	if got[0].Price != "100.50" || !got[0].Qty.Equal(decimal.RequireFromString("1.5")) {
		t.Errorf("level 0 = %+v, want price 100.50 qty 1.5", got[0])
	}
	if got[1].Price != "100.70" || !got[1].Qty.Equal(decimal.RequireFromString("2.25")) {
		t.Errorf("level 1 = %+v, want price 100.70 qty 2.25", got[1])
	}
}

// TestBinanceDepthMsgToUpdate is a regression test for the defect this type
// exists to fix: main.go's pre-existing binanceWSUpdate declared its `u`
// field lowercase (unexported), so encoding/json silently left it at zero.
// binanceDepthMsg exports every field; this asserts U/u/pu actually populate
// FirstID/FinalID/PrevID via a real json.Unmarshal round trip, and that
// toUpdate carries them through along with the parsed levels.
func TestBinanceDepthMsgToUpdate(t *testing.T) {
	raw := []byte(`{"U":100,"u":110,"pu":99,"b":[["10.5","2.0"]],"a":[["10.6","3.0"]]}`)
	var msg binanceDepthMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if msg.FirstID != 100 || msg.FinalID != 110 || msg.PrevID != 99 {
		t.Fatalf("msg = %+v, want FirstID=100 FinalID=110 PrevID=99", msg)
	}

	upd := msg.toUpdate()
	if upd.FirstID != 100 || upd.FinalID != 110 || upd.PrevID != 99 {
		t.Errorf("toUpdate() ids = %+v, want FirstID=100 FinalID=110 PrevID=99", upd)
	}
	if len(upd.Bids) != 1 || upd.Bids[0].Price != "10.5" || !upd.Bids[0].Qty.Equal(decimal.RequireFromString("2.0")) {
		t.Errorf("toUpdate() bids = %+v, want one level 10.5/2.0", upd.Bids)
	}
	if len(upd.Asks) != 1 || upd.Asks[0].Price != "10.6" || !upd.Asks[0].Qty.Equal(decimal.RequireFromString("3.0")) {
		t.Errorf("toUpdate() asks = %+v, want one level 10.6/3.0", upd.Asks)
	}
}

// TestBinanceDepthMsgSpotOmitsPrevID confirms the spot payload shape, which
// never sends pu, decodes PrevID to the zero value instead of failing to
// unmarshal.
func TestBinanceDepthMsgSpotOmitsPrevID(t *testing.T) {
	raw := []byte(`{"U":200,"u":205,"b":[],"a":[]}`)
	var msg binanceDepthMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if msg.PrevID != 0 {
		t.Errorf("PrevID = %d, want 0 for a payload with no pu field", msg.PrevID)
	}
}
