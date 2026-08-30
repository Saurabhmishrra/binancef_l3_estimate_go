package main

import "testing"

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
