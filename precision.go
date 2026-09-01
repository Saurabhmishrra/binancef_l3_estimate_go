package main

import (
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ExchangeInfo represents Binance exchange info response
type ExchangeInfo struct {
	Symbols []SymbolInfo `json:"symbols"`
}

// SymbolInfo represents information about a trading symbol
type SymbolInfo struct {
	Symbol  string   `json:"symbol"`
	Filters []Filter `json:"filters"`
}

// Filter represents a symbol filter (price, lot size, etc.)
type Filter struct {
	FilterType string `json:"filterType"`
	TickSize   string `json:"tickSize,omitempty"`
	StepSize   string `json:"stepSize,omitempty"`
}

// PrecisionInfo holds precision data for a symbol
type PrecisionInfo struct {
	Symbol        string `json:"symbol"`
	PricePrecision int   `json:"price_precision"`
	QtyPrecision   int   `json:"qty_precision"`
	TickSize       string `json:"tick_size"`
	StepSize       string `json:"step_size"`
	LastUpdated    int64  `json:"last_updated"`
}

// precisionKey caches precision per venue: BTCUSDT ticks at 0.01 on spot and
// 0.10 on perps, so the symbol alone is not a unique key.
type precisionKey struct {
	venue  VenueID
	symbol string
}

// PrecisionManager manages precision information for (venue, symbol) pairs.
type PrecisionManager struct {
	precisions map[precisionKey]*PrecisionInfo
	mu         sync.RWMutex
	client     *http.Client
}

// NewPrecisionManager creates a new precision manager
func NewPrecisionManager() *PrecisionManager {
	return &PrecisionManager{
		precisions: make(map[precisionKey]*PrecisionInfo),
		client:     &http.Client{Timeout: 10 * time.Second},
	}
}

// calculatePrecision calculates decimal places from a step size string
func calculatePrecision(stepSize string) int {
	if stepSize == "" {
		return 2 // Default precision
	}

	stepFloat, err := strconv.ParseFloat(stepSize, 64)
	if err != nil || stepFloat <= 0 {
		return 2 // Default precision
	}

	if stepFloat >= 1.0 {
		return 0
	}

	// Calculate precision from step size
	precision := int(math.Ceil(-math.Log10(stepFloat)))
	if precision < 0 {
		precision = 0
	}
	if precision > 10 { // Reasonable upper limit
		precision = 10
	}

	return precision
}

// Get returns cached precision for (venue, symbol), fetching via the supplied
// closure on a miss or after the 1 hour TTL. On fetch failure it logs and
// returns conservative defaults rather than failing the caller.
func (pm *PrecisionManager) Get(venue VenueID, symbol string, fetch func() (*PrecisionInfo, error)) *PrecisionInfo {
	key := precisionKey{venue: venue, symbol: strings.ToUpper(symbol)}

	pm.mu.RLock()
	if info, ok := pm.precisions[key]; ok && time.Now().Unix()-info.LastUpdated < 3600 {
		pm.mu.RUnlock()
		return info
	}
	pm.mu.RUnlock()

	info, err := fetch()
	if err != nil {
		log.Printf("precision: %s %s fetch failed: %v, using defaults", venue, key.symbol, err)
		return &PrecisionInfo{
			Symbol:         key.symbol,
			PricePrecision: 2,
			QtyPrecision:   2,
			TickSize:       "0.01",
			StepSize:       "0.01",
			LastUpdated:    time.Now().Unix(),
		}
	}

	info.LastUpdated = time.Now().Unix()
	pm.mu.Lock()
	pm.precisions[key] = info
	pm.mu.Unlock()
	return info
}

// Invalidate drops one cached entry so the next Get refetches.
func (pm *PrecisionManager) Invalidate(venue VenueID, symbol string) {
	pm.mu.Lock()
	delete(pm.precisions, precisionKey{venue: venue, symbol: strings.ToUpper(symbol)})
	pm.mu.Unlock()
}

// ClearCache clears the precision cache
func (pm *PrecisionManager) ClearCache() {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.precisions = make(map[precisionKey]*PrecisionInfo)
}

// Global precision manager instance
var precisionManager *PrecisionManager

// InitializePrecisionManager initializes the global precision manager
func InitializePrecisionManager() {
	precisionManager = NewPrecisionManager()
}
