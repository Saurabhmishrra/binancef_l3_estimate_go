package main

import (
	"log"
	"sort"
	"sync"
	"time"

	"github.com/shopspring/decimal"
)

// L3 Order Queue Structure
type OrderQueue struct {
	orders []decimal.Decimal // Individual orders in FIFO sequence
	mu     sync.RWMutex
}

func (oq *OrderQueue) sum() decimal.Decimal {
	total := decimal.Zero
	for _, order := range oq.orders {
		total = total.Add(order)
	}
	return total
}


func (oq *OrderQueue) largestOrderIndex() int {
	if len(oq.orders) == 0 {
		return -1
	}
	maxIdx := 0
	maxOrder := oq.orders[0]
	for i := 1; i < len(oq.orders); i++ {
		if oq.orders[i].GreaterThan(maxOrder) {
			maxOrder = oq.orders[i]
			maxIdx = i
		}
	}
	return maxIdx
}

// L3 Order Book Engine
type L3OrderBook struct {
	venue           VenueID
	bids            map[string]*OrderQueue        // price -> order queue (legacy)
	asks            map[string]*OrderQueue        // price -> order queue (legacy)
	enhancedBids    map[string]*EnhancedOrderQueue // price -> enhanced order queue
	enhancedAsks    map[string]*EnhancedOrderQueue // price -> enhanced order queue
	symbol          string
	lastID          int64
	mu              sync.RWMutex
	kmeansMode      bool           // Whether to enable K-means clustering
	numClusters     int            // Number of clusters for K-means
	precision       *PrecisionInfo // Symbol precision information
	useEnhancedMode bool           // Whether to use enhanced queue management
	lastOptimization int64         // Last queue optimization timestamp
}

func NewL3OrderBook(venue VenueID, symbol string) *L3OrderBook {
	if precisionManager == nil {
		InitializePrecisionManager()
	}
	return &L3OrderBook{
		venue:            venue,
		bids:             make(map[string]*OrderQueue),
		asks:             make(map[string]*OrderQueue),
		enhancedBids:     make(map[string]*EnhancedOrderQueue),
		enhancedAsks:     make(map[string]*EnhancedOrderQueue),
		symbol:           symbol,
		kmeansMode:       false,
		numClusters:      10,
		useEnhancedMode:  true,
		lastOptimization: time.Now().UnixMilli(),
	}
}

// loadSnapshotLegacy is legacy scaffolding for main.go's still-Binance-only
// sync path. Task 7 deletes this method together with binanceRESTResp and
// its one caller in main.go, once the venue-neutral path below takes over.
func (ob *L3OrderBook) loadSnapshotLegacy(resp *binanceRESTResp) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	// Clear existing queues
	ob.bids = make(map[string]*OrderQueue)
	ob.asks = make(map[string]*OrderQueue)
	ob.enhancedBids = make(map[string]*EnhancedOrderQueue)
	ob.enhancedAsks = make(map[string]*EnhancedOrderQueue)

	// Initialize bid queues
	for _, bid := range resp.Bids {
		if len(bid) < 2 {
			continue
		}
		price := bid[0]
		qty, err := decimal.NewFromString(bid[1])
		if err != nil || qty.IsZero() {
			continue
		}

		// Legacy queue
		ob.bids[price] = &OrderQueue{
			orders: []decimal.Decimal{qty}, // Start with single order
		}

		// Enhanced queue
		if ob.useEnhancedMode {
			enhancedQueue := NewEnhancedOrderQueue(price)
			enhancedQueue.AddOrder(qty)
			ob.enhancedBids[price] = enhancedQueue
		}
	}

	// Initialize ask queues
	for _, ask := range resp.Asks {
		if len(ask) < 2 {
			continue
		}
		price := ask[0]
		qty, err := decimal.NewFromString(ask[1])
		if err != nil || qty.IsZero() {
			continue
		}

		// Legacy queue
		ob.asks[price] = &OrderQueue{
			orders: []decimal.Decimal{qty}, // Start with single order
		}

		// Enhanced queue
		if ob.useEnhancedMode {
			enhancedQueue := NewEnhancedOrderQueue(price)
			enhancedQueue.AddOrder(qty)
			ob.enhancedAsks[price] = enhancedQueue
		}
	}

	ob.lastID = resp.LastUpdateID
	log.Printf("L3 Order Book initialized with %d bid levels, %d ask levels",
		len(ob.bids), len(ob.asks))
}

// loadSnapshot applies a full L2 snapshot to initialize L3 queues.
func (ob *L3OrderBook) loadSnapshot(snap Snapshot) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	ob.bids = make(map[string]*OrderQueue)
	ob.asks = make(map[string]*OrderQueue)
	ob.enhancedBids = make(map[string]*EnhancedOrderQueue)
	ob.enhancedAsks = make(map[string]*EnhancedOrderQueue)

	for _, lvl := range snap.Bids {
		if lvl.Qty.IsZero() {
			continue
		}
		ob.bids[lvl.Price] = &OrderQueue{orders: []decimal.Decimal{lvl.Qty}}
		if ob.useEnhancedMode {
			// NewEnhancedOrderQueue takes the PRICE LEVEL string, not a
			// quantity; the quantity goes in via AddOrder. This mirrors the
			// current loader exactly — see queue_management.go:31.
			eq := NewEnhancedOrderQueue(lvl.Price)
			eq.AddOrder(lvl.Qty)
			ob.enhancedBids[lvl.Price] = eq
		}
	}
	for _, lvl := range snap.Asks {
		if lvl.Qty.IsZero() {
			continue
		}
		ob.asks[lvl.Price] = &OrderQueue{orders: []decimal.Decimal{lvl.Qty}}
		if ob.useEnhancedMode {
			eq := NewEnhancedOrderQueue(lvl.Price)
			eq.AddOrder(lvl.Qty)
			ob.enhancedAsks[lvl.Price] = eq
		}
	}

	ob.lastID = snap.LastUpdateID
}

// applyDeltaLegacy is legacy scaffolding for main.go's still-Binance-only
// sync path. Task 7 deletes this method together with binanceWSUpdate and
// its one caller in main.go, once the venue-neutral path below takes over.
func (ob *L3OrderBook) applyDeltaLegacy(update *binanceWSUpdate) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	// Process bid updates
	for _, bid := range update.B {
		if len(bid) < 2 {
			continue
		}
		price := bid[0]
		newQty, err := decimal.NewFromString(bid[1])
		if err != nil {
			continue
		}

		if newQty.IsZero() {
			// Remove entire price level
			delete(ob.bids, price)
			if ob.useEnhancedMode {
				delete(ob.enhancedBids, price)
			}
		} else {
			ob.updateQueue(ob.bids, price, newQty)
			if ob.useEnhancedMode {
				ob.updateEnhancedQueue(ob.enhancedBids, price, newQty)
			}
		}
	}

	// Process ask updates
	for _, ask := range update.A {
		if len(ask) < 2 {
			continue
		}
		price := ask[0]
		newQty, err := decimal.NewFromString(ask[1])
		if err != nil {
			continue
		}

		if newQty.IsZero() {
			// Remove entire price level
			delete(ob.asks, price)
			if ob.useEnhancedMode {
				delete(ob.enhancedAsks, price)
			}
		} else {
			ob.updateQueue(ob.asks, price, newQty)
			if ob.useEnhancedMode {
				ob.updateEnhancedQueue(ob.enhancedAsks, price, newQty)
			}
		}
	}
}

// applyDelta applies one incremental L2 diff to the L3 queues.
func (ob *L3OrderBook) applyDelta(upd DepthUpdate) {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	for _, lvl := range upd.Bids {
		if lvl.Qty.IsZero() {
			delete(ob.bids, lvl.Price)
			if ob.useEnhancedMode {
				delete(ob.enhancedBids, lvl.Price)
			}
			continue
		}
		ob.updateQueue(ob.bids, lvl.Price, lvl.Qty)
		if ob.useEnhancedMode {
			ob.updateEnhancedQueue(ob.enhancedBids, lvl.Price, lvl.Qty)
		}
	}
	for _, lvl := range upd.Asks {
		if lvl.Qty.IsZero() {
			delete(ob.asks, lvl.Price)
			if ob.useEnhancedMode {
				delete(ob.enhancedAsks, lvl.Price)
			}
			continue
		}
		ob.updateQueue(ob.asks, lvl.Price, lvl.Qty)
		if ob.useEnhancedMode {
			ob.updateEnhancedQueue(ob.enhancedAsks, lvl.Price, lvl.Qty)
		}
	}

	ob.lastID = upd.FinalID
}

// Core L3 Queue Reconstruction Algorithm (based on Rust implementation)
func (ob *L3OrderBook) updateQueue(side map[string]*OrderQueue, price string, newQty decimal.Decimal) {
	queue, exists := side[price]

	if !exists {
		// New price level - create initial queue
		side[price] = &OrderQueue{
			orders: []decimal.Decimal{newQty},
		}
		return
	}

	queue.mu.Lock()
	defer queue.mu.Unlock()

	oldSum := queue.sum()

	if newQty.GreaterThan(oldSum) {
		// Quantity increased - new order added to back of queue (FIFO)
		diff := newQty.Sub(oldSum)
		queue.orders = append(queue.orders, diff)

	} else if newQty.LessThan(oldSum) {
		// Quantity decreased - remove from largest order first
		diff := oldSum.Sub(newQty)

		// Find exact match for cancellation (Rust logic)
		removed := false
		for i := len(queue.orders) - 1; i >= 0; i-- {
			if queue.orders[i].Equal(diff) {
				// Remove exact matching order
				queue.orders = append(queue.orders[:i], queue.orders[i+1:]...)
				removed = true
				break
			}
		}

		if !removed {
			// No exact match - consume from the largest orders until diff is exhausted.
			// A single pass is not enough: when diff exceeds the largest resting order,
			// the remainder must cascade into the next largest, or the level's queue sum
			// drifts above the L2 depth the exchange reported and never recovers.
			remaining := diff
			for remaining.IsPositive() {
				largestIdx := queue.largestOrderIndex()
				if largestIdx < 0 {
					break // queue emptied; cannot happen while newQty > 0, defensive only
				}
				if queue.orders[largestIdx].GreaterThan(remaining) {
					queue.orders[largestIdx] = queue.orders[largestIdx].Sub(remaining)
					break
				}
				remaining = remaining.Sub(queue.orders[largestIdx])
				queue.orders = append(queue.orders[:largestIdx], queue.orders[largestIdx+1:]...)
			}
		}
	}
	// If quantities are equal, no change needed
}

// updateEnhancedQueue updates enhanced queue with improved algorithms
func (ob *L3OrderBook) updateEnhancedQueue(side map[string]*EnhancedOrderQueue, price string, newQty decimal.Decimal) {
	queue, exists := side[price]

	if !exists {
		// New price level - create initial queue
		newQueue := NewEnhancedOrderQueue(price)
		newQueue.AddOrder(newQty)
		side[price] = newQueue
		return
	}

	oldSum := queue.GetTotalQty()

	if newQty.GreaterThan(oldSum) {
		// Quantity increased - new order added
		diff := newQty.Sub(oldSum)
		queue.AddOrder(diff)
	} else if newQty.LessThan(oldSum) {
		// Quantity decreased - remove using enhanced algorithm
		diff := oldSum.Sub(newQty)
		queue.RemoveQty(diff)
	}
	// If quantities are equal, no change needed

	// Periodic optimization
	if time.Now().UnixMilli()-ob.lastOptimization > 30000 { // Every 30 seconds
		ob.optimizeAllQueues()
	}
}

// optimizeAllQueues performs maintenance on all enhanced queues
func (ob *L3OrderBook) optimizeAllQueues() {
	// Update ages for all orders
	for _, queue := range ob.enhancedBids {
		queue.UpdateAge()
		queue.OptimizeQueue()
	}
	for _, queue := range ob.enhancedAsks {
		queue.UpdateAge()
		queue.OptimizeQueue()
	}
	
	ob.lastOptimization = time.Now().UnixMilli()
	log.Printf("Optimized %d bid queues and %d ask queues", len(ob.enhancedBids), len(ob.enhancedAsks))
}

// Enhanced L3 snapshot with queue details
type L3Level struct {
	Price           decimal.Decimal      `json:"price"`
	TotalSize       decimal.Decimal      `json:"total_size"`
	OrderCount      int                  `json:"order_count"`
	Orders          []decimal.Decimal    `json:"orders,omitempty"`          // Individual orders for top levels
	ClusteredOrders []*ClusteredOrder    `json:"clustered_orders,omitempty"` // Orders with cluster information
	MaxOrder        decimal.Decimal      `json:"max_order"`
	AvgOrder        decimal.Decimal      `json:"avg_order"`
	Colors          []string             `json:"colors,omitempty"`           // Color information for visualization
	QueueMetrics    *QueueMetrics        `json:"queue_metrics,omitempty"`    // Enhanced queue metrics
	OrderDetails    []*OrderInfo         `json:"order_details,omitempty"`    // Detailed order information
}

type L3Snapshot struct {
	Bids        []L3Level      `json:"bids"`
	Asks        []L3Level      `json:"asks"`
	Timestamp   int64          `json:"timestamp"`
	Symbol      string         `json:"symbol"`
	KmeansMode  bool           `json:"kmeans_mode"`  // Whether clustering is enabled
	NumClusters int            `json:"num_clusters"` // Number of clusters used
	Precision   *PrecisionInfo `json:"precision"`    // Symbol precision information
}

func (ob *L3OrderBook) getL3Snapshot(topLevels int) L3Snapshot {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	// Get sorted bid prices (high to low)
	bidPrices := make([]string, 0, len(ob.bids))
	for price := range ob.bids {
		bidPrices = append(bidPrices, price)
	}
	sort.Slice(bidPrices, func(i, j int) bool {
		pi, _ := decimal.NewFromString(bidPrices[i])
		pj, _ := decimal.NewFromString(bidPrices[j])
		return pi.GreaterThan(pj)
	})

	// Get sorted ask prices (low to high)
	askPrices := make([]string, 0, len(ob.asks))
	for price := range ob.asks {
		askPrices = append(askPrices, price)
	}
	sort.Slice(askPrices, func(i, j int) bool {
		pi, _ := decimal.NewFromString(askPrices[i])
		pj, _ := decimal.NewFromString(askPrices[j])
		return pi.LessThan(pj)
	})

	// Perform clustering if enabled
	var clusteredBids, clusteredAsks map[string][]*ClusteredOrder
	if ob.kmeansMode {
		clusteredBids = ClusterOrderBook(ob.bids, ob.numClusters, true)
		clusteredAsks = ClusterOrderBook(ob.asks, ob.numClusters, false)
	}

	// Calculate max orders for special highlighting across all levels
	maxBidOrder := decimal.Zero
	secondMaxBidOrder := decimal.Zero
	maxAskOrder := decimal.Zero
	secondMaxAskOrder := decimal.Zero

	// Find max bid orders
	var allBidOrders []decimal.Decimal
	for _, queue := range ob.bids {
		queue.mu.RLock()
		for _, order := range queue.orders {
			if order.GreaterThan(decimal.Zero) {
				allBidOrders = append(allBidOrders, order)
			}
		}
		queue.mu.RUnlock()
	}
	if len(allBidOrders) > 0 {
		// Sort to find max and second max
		for _, order := range allBidOrders {
			if order.GreaterThan(maxBidOrder) {
				secondMaxBidOrder = maxBidOrder
				maxBidOrder = order
			} else if order.GreaterThan(secondMaxBidOrder) && !order.Equal(maxBidOrder) {
				secondMaxBidOrder = order
			}
		}
	}

	// Find max ask orders
	var allAskOrders []decimal.Decimal
	for _, queue := range ob.asks {
		queue.mu.RLock()
		for _, order := range queue.orders {
			if order.GreaterThan(decimal.Zero) {
				allAskOrders = append(allAskOrders, order)
			}
		}
		queue.mu.RUnlock()
	}
	if len(allAskOrders) > 0 {
		// Sort to find max and second max
		for _, order := range allAskOrders {
			if order.GreaterThan(maxAskOrder) {
				secondMaxAskOrder = maxAskOrder
				maxAskOrder = order
			} else if order.GreaterThan(secondMaxAskOrder) && !order.Equal(maxAskOrder) {
				secondMaxAskOrder = order
			}
		}
	}

	// Build L3 bid levels
	bids := make([]L3Level, 0, min(topLevels, len(bidPrices)))
	for i := 0; i < min(topLevels, len(bidPrices)); i++ {
		price := bidPrices[i]
		queue := ob.bids[price]
		queue.mu.RLock()

		priceDecimal, _ := decimal.NewFromString(price)
		totalSize := queue.sum()
		orderCount := len(queue.orders)

		var maxOrder, avgOrder decimal.Decimal
		if orderCount > 0 {
			maxOrder = queue.orders[0]
			for _, order := range queue.orders {
				if order.GreaterThan(maxOrder) {
					maxOrder = order
				}
			}
			avgOrder = totalSize.Div(decimal.NewFromInt(int64(orderCount)))
		}

		level := L3Level{
			Price:      priceDecimal,
			TotalSize:  totalSize,
			OrderCount: orderCount,
			MaxOrder:   maxOrder,
			AvgOrder:   avgOrder,
		}

		// Include individual orders and clustering for all visible levels
		if i < topLevels {
			level.Orders = make([]decimal.Decimal, len(queue.orders))
			copy(level.Orders, queue.orders)

			// Include enhanced queue information if available
			if ob.useEnhancedMode {
				if enhancedQueue, exists := ob.enhancedBids[price]; exists {
					metrics := enhancedQueue.GetMetrics()
					level.QueueMetrics = &metrics
					level.OrderDetails = enhancedQueue.GetOrders()
				}
			}

			// Generate colors based on mode
			if ob.kmeansMode {
				// Add clustered orders if clustering is enabled
				if clusteredOrders, exists := clusteredBids[price]; exists {
					level.ClusteredOrders = clusteredOrders
					level.Colors = GenerateClusteredOrderColors(clusteredOrders, true, maxBidOrder, secondMaxBidOrder)
				}
			} else {
				// Generate age-based colors for normal mode
				level.Colors = GenerateOrderColors(queue.orders, true, maxBidOrder, secondMaxBidOrder)
			}
		}

		bids = append(bids, level)
		queue.mu.RUnlock()
	}

	// Build L3 ask levels
	asks := make([]L3Level, 0, min(topLevels, len(askPrices)))
	for i := 0; i < min(topLevels, len(askPrices)); i++ {
		price := askPrices[i]
		queue := ob.asks[price]
		queue.mu.RLock()

		priceDecimal, _ := decimal.NewFromString(price)
		totalSize := queue.sum()
		orderCount := len(queue.orders)

		var maxOrder, avgOrder decimal.Decimal
		if orderCount > 0 {
			maxOrder = queue.orders[0]
			for _, order := range queue.orders {
				if order.GreaterThan(maxOrder) {
					maxOrder = order
				}
			}
			avgOrder = totalSize.Div(decimal.NewFromInt(int64(orderCount)))
		}

		level := L3Level{
			Price:      priceDecimal,
			TotalSize:  totalSize,
			OrderCount: orderCount,
			MaxOrder:   maxOrder,
			AvgOrder:   avgOrder,
		}

		// Include individual orders and clustering for all visible levels
		if i < topLevels {
			level.Orders = make([]decimal.Decimal, len(queue.orders))
			copy(level.Orders, queue.orders)

			// Include enhanced queue information if available
			if ob.useEnhancedMode {
				if enhancedQueue, exists := ob.enhancedAsks[price]; exists {
					metrics := enhancedQueue.GetMetrics()
					level.QueueMetrics = &metrics
					level.OrderDetails = enhancedQueue.GetOrders()
				}
			}

			// Generate colors based on mode
			if ob.kmeansMode {
				// Add clustered orders if clustering is enabled
				if clusteredOrders, exists := clusteredAsks[price]; exists {
					level.ClusteredOrders = clusteredOrders
					level.Colors = GenerateClusteredOrderColors(clusteredOrders, false, maxAskOrder, secondMaxAskOrder)
				}
			} else {
				// Generate age-based colors for normal mode
				level.Colors = GenerateOrderColors(queue.orders, false, maxAskOrder, secondMaxAskOrder)
			}
		}

		asks = append(asks, level)
		queue.mu.RUnlock()
	}

	return L3Snapshot{
		Bids:        bids,
		Asks:        asks,
		Timestamp:   time.Now().UnixMilli(),
		Symbol:      ob.symbol,
		KmeansMode:  ob.kmeansMode,
		NumClusters: ob.numClusters,
		Precision:   ob.precision,
	}
}

// SetKmeansMode enables or disables K-means clustering
func (ob *L3OrderBook) SetKmeansMode(enabled bool) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	ob.kmeansMode = enabled
}

// SetNumClusters sets the number of clusters for K-means
func (ob *L3OrderBook) SetNumClusters(clusters int) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	if clusters > 0 && clusters <= 20 { // Reasonable limits
		ob.numClusters = clusters
	}
}

// GetClusteringInfo returns current clustering configuration
func (ob *L3OrderBook) GetClusteringInfo() (bool, int) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.kmeansMode, ob.numClusters
}

// SetPrecision installs freshly fetched precision info. The hub calls this;
// the book does not fetch for itself, because fetching needs the venue's
// endpoint and the book does not hold a Venue.
func (ob *L3OrderBook) SetPrecision(info *PrecisionInfo) {
	ob.mu.Lock()
	defer ob.mu.Unlock()
	ob.precision = info
}

// aggregateL2 sums each price level's queue back into plain L2 depth. Whatever
// the queue inference does internally, this must always reproduce the L2 the
// exchange sent. Task 3 asserts exactly that.
func (ob *L3OrderBook) aggregateL2() (bids, asks map[string]decimal.Decimal) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	bids = make(map[string]decimal.Decimal, len(ob.bids))
	for price, q := range ob.bids {
		bids[price] = q.sum()
	}
	asks = make(map[string]decimal.Decimal, len(ob.asks))
	for price, q := range ob.asks {
		asks[price] = q.sum()
	}
	return bids, asks
}
