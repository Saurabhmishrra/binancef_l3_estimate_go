package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Rest of the implementation (WebSocket, HTTP handlers) remains the same
type binanceWSUpdate struct {
	U int64      `json:"U"`
	u int64      `json:"u"`
	B [][]string `json:"b"`
	A [][]string `json:"a"`
}

type binanceRESTResp struct {
	LastUpdateID int64      `json:"lastUpdateId"`
	Bids         [][]string `json:"bids"`
	Asks         [][]string `json:"asks"`
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Global state for symbol switching
type AppState struct {
	book         *L3OrderBook
	currentSymbol string
	binanceCancel chan bool
	mu           sync.RWMutex
}

var appState *AppState

func main() {
	symbol := "ethusdt" // Default to ETHUSDT
	if len(os.Args) > 1 {
		symbol = strings.ToLower(os.Args[1])
	}

	appState = &AppState{
		book:          NewL3OrderBook(VenueBinancePerp, symbol),
		currentSymbol: symbol,
		binanceCancel: make(chan bool, 1),
	}

	go runBinanceSync(symbol, appState.book, appState.binanceCancel)

	http.Handle("/", http.FileServer(http.Dir("static")))
	http.HandleFunc("/ws", wsHandler())

	log.Printf("L3 Order Book Server running on http://localhost:8080")
	log.Printf("Symbol: %s", strings.ToUpper(symbol))
	log.Fatal(http.ListenAndServe(":8080", nil))
}

type WSMessage struct {
	Type        string `json:"type"`
	Symbol      string `json:"symbol,omitempty"`
	KmeansMode  *bool  `json:"kmeans_mode,omitempty"`
	NumClusters *int   `json:"num_clusters,omitempty"`
}

func wsHandler() http.HandlerFunc {
	var upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Println("upgrade err:", err)
			return
		}
		defer conn.Close()

		// gorilla permits only one concurrent writer per connection. The ticker
		// loop below and the reader goroutine both send, so funnel every write
		// through this mutex — unsynchronized writes panic the handler.
		var writeMu sync.Mutex
		send := func(v any) error {
			writeMu.Lock()
			defer writeMu.Unlock()
			return conn.WriteJSON(v)
		}

		ticker := time.NewTicker(50 * time.Millisecond) // 20 FPS for L3 data
		defer ticker.Stop()

		// Handle incoming messages for symbol switching
		go func() {
			for {
				var msg WSMessage
				if err := conn.ReadJSON(&msg); err != nil {
					log.Println("WebSocket read error:", err)
					return
				}

				switch msg.Type {
				case "switch_symbol":
					if msg.Symbol != "" {
						newSymbol := strings.ToLower(msg.Symbol)
						log.Printf("Switching to symbol: %s", strings.ToUpper(newSymbol))
						
						// Switch symbol
						if err := switchSymbol(newSymbol); err != nil {
							errorMsg := map[string]any{
								"type":    "error",
								"message": err.Error(),
							}
							send(errorMsg)
						} else {
							// Notify successful switch
							switchMsg := map[string]any{
								"type":   "symbol_switched",
								"symbol": strings.ToUpper(newSymbol),
							}
							send(switchMsg)
						}
					}

				case "toggle_kmeans":
					appState.mu.Lock()
					if msg.KmeansMode != nil {
						appState.book.SetKmeansMode(*msg.KmeansMode)
						log.Printf("K-means mode set to: %t", *msg.KmeansMode)
					}
					if msg.NumClusters != nil {
						appState.book.SetNumClusters(*msg.NumClusters)
						log.Printf("Number of clusters set to: %d", *msg.NumClusters)
					}
					
					enabled, clusters := appState.book.GetClusteringInfo()
					appState.mu.Unlock()
					
					// Send confirmation
					responseMsg := map[string]any{
						"type":         "kmeans_updated",
						"kmeans_mode":  enabled,
						"num_clusters": clusters,
					}
					send(responseMsg)

				case "get_clustering_info":
					appState.mu.RLock()
					enabled, clusters := appState.book.GetClusteringInfo()
					appState.mu.RUnlock()
					
					responseMsg := map[string]any{
						"type":         "clustering_info",
						"kmeans_mode":  enabled,
						"num_clusters": clusters,
					}
					send(responseMsg)

				case "refresh_precision":
					// Precision is fetched per venue by the hub from Task 7 onward. There is
					// no single book to refresh here any more.
					errorMsg := map[string]any{
						"type":    "error",
						"message": "precision refresh is unavailable during the venue migration",
					}
					send(errorMsg)

				case "get_precision_info":
					appState.mu.RLock()
					precision := appState.book.precision
					appState.mu.RUnlock()
					
					responseMsg := map[string]any{
						"type":      "precision_info",
						"precision": precision,
					}
					send(responseMsg)
				}
			}
		}()

		for {
			select {
			case <-ticker.C:
				appState.mu.RLock()
				snapshot := appState.book.getL3Snapshot(100)
				appState.mu.RUnlock()
				
				message := map[string]any{
					"type": "l3_update",
					"data": snapshot,
				}

				if err := send(message); err != nil {
					return
				}
			}
		}
	}
}

func switchSymbol(newSymbol string) error {
	appState.mu.Lock()
	defer appState.mu.Unlock()

	if appState.currentSymbol == newSymbol {
		return nil // Already on this symbol
	}

	// Cancel current Binance connection. Closing broadcasts to every waiter;
	// a single send would be consumed by whichever goroutine got there first.
	close(appState.binanceCancel)

	// Create new book and start new connection
	appState.book = NewL3OrderBook(VenueBinancePerp, newSymbol)
	appState.currentSymbol = newSymbol
	appState.binanceCancel = make(chan bool, 1)

	go runBinanceSync(newSymbol, appState.book, appState.binanceCancel)

	return nil
}

// errCancelled unwinds connectAndSync on a symbol switch, so the caller can
// tell a deliberate teardown from a connection failure worth retrying.
var errCancelled = errors.New("binance sync cancelled")

// A @100ms stream should never go quiet this long, and Binance pings every few
// minutes besides. Silence past this means the link is dead.
const readTimeout = 60 * time.Second

func runBinanceSync(symbol string, book *L3OrderBook, cancel chan bool) {
	for {
		select {
		case <-cancel:
			log.Printf("Cancelling Binance sync for %s", strings.ToUpper(symbol))
			return
		default:
		}

		err := connectAndSync(symbol, book, cancel)
		if errors.Is(err, errCancelled) {
			log.Printf("Cancelling Binance sync for %s", strings.ToUpper(symbol))
			return
		}
		if err != nil {
			log.Printf("Connection failed for %s: %v, reconnecting in 5s...", strings.ToUpper(symbol), err)
		}

		select {
		case <-cancel:
			log.Printf("Cancelling Binance sync for %s", strings.ToUpper(symbol))
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func connectAndSync(symbol string, book *L3OrderBook, cancel chan bool) error {
	wsURL := fmt.Sprintf("wss://fstream.binance.com/ws/%s@depth@100ms", symbol)

	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		return fmt.Errorf("cannot dial Binance WS: %w", err)
	}
	defer ws.Close()

	log.Println("Connected Binance WS:", wsURL)

	// ReadMessage blocks, so cancellation closes the socket to unblock it.
	watchdogDone := make(chan struct{})
	defer close(watchdogDone)
	go func() {
		select {
		case <-cancel:
			ws.Close()
		case <-watchdogDone:
		}
	}()

	// Fetch initial snapshot
	snapURL := fmt.Sprintf("https://fapi.binance.com/fapi/v1/depth?symbol=%s&limit=1000",
		strings.ToUpper(symbol))

	var snapResp binanceRESTResp
	for {
		select {
		case <-cancel:
			return errCancelled
		default:
			resp, err := http.Get(snapURL)
			if err == nil && resp.StatusCode == 200 {
				err2 := json.NewDecoder(resp.Body).Decode(&snapResp)
				resp.Body.Close()
				if err2 == nil && snapResp.LastUpdateID != 0 {
					goto snapshotLoaded
				}
			}
			if resp != nil {
				resp.Body.Close()
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

snapshotLoaded:
	book.loadSnapshotLegacy(&snapResp)
	log.Printf("L3 Order Book snapshot loaded: %d", snapResp.LastUpdateID)

	ws.SetReadDeadline(time.Now().Add(readTimeout))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(readTimeout))
	})
	ws.SetPingHandler(func(data string) error {
		ws.SetReadDeadline(time.Now().Add(readTimeout))
		return ws.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(10*time.Second))
	})

	// Process real-time updates
	for {
		_, msg, err := ws.ReadMessage()
		if err != nil {
			// gorilla marks the connection failed after ANY read error, a deadline
			// timeout included, and every later read returns that same error. Polling
			// on here spins until its 1000-read panic guard trips, so always unwind
			// and let runBinanceSync redial.
			select {
			case <-cancel:
				return errCancelled
			default:
			}
			return fmt.Errorf("websocket read: %w", err)
		}
		ws.SetReadDeadline(time.Now().Add(readTimeout))

		var update binanceWSUpdate
		if err := json.Unmarshal(msg, &update); err != nil {
			log.Printf("Failed to unmarshal update: %v", err)
			continue
		}

		book.applyDeltaLegacy(&update)
	}
}
