package main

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
