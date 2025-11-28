package node

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/patmakesapps/patchain/internal/core"
	"github.com/patmakesapps/patchain/internal/storage"
)

// Simple key prefixes for LevelDB.
const (
	keyHead          = "chain:head" // stores current head height as uint64
	keyPrefixBlock   = "block:"     // block:<height> => encoded block
	keyPrefixAccount = "account:"   // account:<address> => encoded account
)

// Dev mining interval – how often we append a new block in dev mode.
const devMiningInterval = 10 * time.Second

// Dev tx generator interval – how often we create a sample tx.
const devTxInterval = 15 * time.Second

// Some hard-coded dev addresses so we can see balances move.
const (
	devFaucetAddr core.Address = "pat:faucet"
	devAliceAddr  core.Address = "pat:alice"
	devBobAddr    core.Address = "pat:bob"
)

// Config holds node configuration options.
type Config struct {
	DataDir    string // where LevelDB and other files live
	NodeName   string
	ListenAddr string // P2P listen address (future)
	HTTPAddr   string // HTTP API address (future)
}

// Node represents a running PatChain node.
type Node struct {
	cfg     Config
	kvStore storage.KV

	ctx    context.Context
	cancel context.CancelFunc

	// In-memory transaction pool (very naive).
	txPoolMu sync.Mutex
	txPool   []core.Transaction
}

// NewNode constructs a new Node instance with the given configuration.
func NewNode(cfg Config) (*Node, error) {
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("DataDir is required")
	}

	// Ensure the data directory exists.
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create data dir: %w", err)
	}

	dbPath := filepath.Join(cfg.DataDir, "state.db")
	kv, err := storage.OpenLevelDB(dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open LevelDB: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	n := &Node{
		cfg:     cfg,
		kvStore: kv,
		ctx:     ctx,
		cancel:  cancel,
		txPool:  make([]core.Transaction, 0),
	}

	// Ensure we have a genesis block if this is a fresh database.
	if err := n.ensureGenesis(); err != nil {
		_ = kv.Close()
		return nil, fmt.Errorf("failed to ensure genesis block: %w", err)
	}

	return n, nil
}

// Start launches the node's main routines.
func (n *Node) Start() error {
	head, err := n.getHeadHeight()
	if err != nil {
		log.Printf("[node] could not read head height (this should not happen often): %v", err)
	} else {
		log.Printf("[node] chain head at height %d", head)
	}

	log.Printf("[node] starting PatChain node '%s' with data dir: %s", n.cfg.NodeName, n.cfg.DataDir)

	// Background event loop (simple heartbeat for now).
	go n.runEventLoop()

	// Dev miner: periodically appends new blocks to the chain.
	go n.runDevMiner()

	// Dev tx generator: periodically adds sample txs to the pool so balances move.
	go n.runDevTxGenerator()

	// HTTP API: expose head / account / dev tx endpoints.
	go n.runHTTP()

	return nil
}

// runEventLoop is a simple placeholder background loop.
func (n *Node) runEventLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			log.Println("[node] shutting down event loop")
			return
		case <-ticker.C:
			log.Println("[node] heartbeat: node is alive")
		}
	}
}

// runDevMiner is a very simple "developer miner" that just keeps appending
// blocks every devMiningInterval. It pulls txs from the local tx pool and
// applies them to account state.
func (n *Node) runDevMiner() {
	ticker := time.NewTicker(devMiningInterval)
	defer ticker.Stop()

	log.Printf("[miner] dev miner started (interval: %s)", devMiningInterval)

	for {
		select {
		case <-n.ctx.Done():
			log.Println("[miner] dev miner stopping (context cancelled)")
			return

		case <-ticker.C:
			if err := n.mineDevBlock(); err != nil {
				log.Printf("[miner] failed to mine dev block: %v", err)
			}
		}
	}
}

// runDevTxGenerator is a small dev-only loop that periodically creates a
// transaction from a "faucet" to Alice or Bob so we can see balances change.
func (n *Node) runDevTxGenerator() {
	ticker := time.NewTicker(devTxInterval)
	defer ticker.Stop()

	log.Printf("[txgen] dev tx generator started (interval: %s)", devTxInterval)

	// Alternate between Alice and Bob.
	sendToAlice := true

	for {
		select {
		case <-n.ctx.Done():
			log.Println("[txgen] dev tx generator stopping (context cancelled)")
			return

		case <-ticker.C:
			to := devBobAddr
			if sendToAlice {
				to = devAliceAddr
			}
			sendToAlice = !sendToAlice

			// Ensure faucet has a big balance.
			faucetAcc, err := n.loadAccount(devFaucetAddr)
			if err != nil {
				log.Printf("[txgen] failed to load faucet account: %v", err)
				continue
			}
			if faucetAcc.Balance == 0 {
				faucetAcc.Balance = 1_000_000_000
				if err := n.storeAccount(faucetAcc); err != nil {
					log.Printf("[txgen] failed to store faucet account: %v", err)
					continue
				}
				log.Printf("[txgen] initialized faucet balance to %d", faucetAcc.Balance)
			}

			// Build a simple tx: faucet -> Alice/Bob, fixed amount.
			amount := uint64(100)
			if faucetAcc.Balance < amount {
				log.Printf("[txgen] faucet balance too low (%d), skipping tx", faucetAcc.Balance)
				continue
			}

			tx := core.Transaction{
				ID:        uuid.New(),
				From:      devFaucetAddr,
				To:        to,
				Amount:    amount,
				Nonce:     faucetAcc.Nonce + 1,
				Timestamp: time.Now().UTC(),
			}

			n.AddTx(tx)
			log.Printf("[txgen] queued dev tx %s -> %s amount=%d nonce=%d",
				tx.From, tx.To, tx.Amount, tx.Nonce)
		}
	}
}

// AddTx adds a transaction to the local tx pool (very naive, no validation here).
func (n *Node) AddTx(tx core.Transaction) {
	n.txPoolMu.Lock()
	defer n.txPoolMu.Unlock()
	n.txPool = append(n.txPool, tx)
}

// drainTxPool retrieves up to max transactions from the pool and removes them.
func (n *Node) drainTxPool(max int) []core.Transaction {
	n.txPoolMu.Lock()
	defer n.txPoolMu.Unlock()

	if len(n.txPool) == 0 {
		return nil
	}

	if max <= 0 || max >= len(n.txPool) {
		txs := n.txPool
		n.txPool = nil
		return txs
	}

	txs := n.txPool[:max]
	n.txPool = n.txPool[max:]
	return txs
}

// mineDevBlock creates a new block that extends the current head and stores it.
// It pulls txs from the pool and applies them to account state.
func (n *Node) mineDevBlock() error {
	// Read current head.
	headHeight, err := n.getHeadHeight()
	if err != nil {
		return fmt.Errorf("could not read head height: %w", err)
	}

	// Load the head block so we can reference its hash.
	headBlock, err := n.loadBlock(headHeight)
	if err != nil {
		return fmt.Errorf("could not load head block (height %d): %w", headHeight, err)
	}

	// Pull some txs from the pool for this block.
	txs := n.drainTxPool(1000)

	// Build new block header.
	header := core.BlockHeader{
		Height:        headHeight + 1,
		PrevBlockHash: headBlock.Hash,
		Timestamp:     time.Now().UTC(),
	}

	b := &core.Block{
		Header:       header,
		Transactions: txs,
	}

	// Compute hash.
	b.Hash = core.HashBlock(b)

	// Apply txs to account state before persisting block.
	if err := n.applyBlockTxs(txs); err != nil {
		return fmt.Errorf("failed to apply block txs: %w", err)
	}

	// Store the new block and update head.
	if err := n.storeBlock(b); err != nil {
		return fmt.Errorf("failed to store new block at height %d: %w", b.Header.Height, err)
	}
	if err := n.setHeadHeight(b.Header.Height); err != nil {
		return fmt.Errorf("failed to update head height to %d: %w", b.Header.Height, err)
	}

	log.Printf("[miner] mined new dev block at height %d (txs=%d)", b.Header.Height, len(txs))
	return nil
}

// applyBlockTxs applies a list of transactions to the account state (very naive).
func (n *Node) applyBlockTxs(txs []core.Transaction) error {
	for _, tx := range txs {
		// Load accounts.
		fromAcc, err := n.loadAccount(tx.From)
		if err != nil {
			return fmt.Errorf("failed to load sender account %s: %w", tx.From, err)
		}
		toAcc, err := n.loadAccount(tx.To)
		if err != nil {
			return fmt.Errorf("failed to load receiver account %s: %w", tx.To, err)
		}

		// Basic nonce check (very naive).
		expectedNonce := fromAcc.Nonce + 1
		if tx.Nonce != expectedNonce {
			log.Printf("[state] tx nonce mismatch for %s: got %d, expected %d (skipping tx)",
				tx.From, tx.Nonce, expectedNonce)
			continue
		}

		// Basic balance check.
		if fromAcc.Balance < tx.Amount {
			log.Printf("[state] insufficient balance for %s: have %d, need %d (skipping tx)",
				tx.From, fromAcc.Balance, tx.Amount)
			continue
		}

		// Apply transfer.
		fromAcc.Balance -= tx.Amount
		fromAcc.Nonce++
		toAcc.Balance += tx.Amount

		// Persist accounts.
		if err := n.storeAccount(fromAcc); err != nil {
			return fmt.Errorf("failed to store sender account %s: %w", tx.From, err)
		}
		if err := n.storeAccount(toAcc); err != nil {
			return fmt.Errorf("failed to store receiver account %s: %w", tx.To, err)
		}

		log.Printf("[state] applied tx %s -> %s amount=%d newFromBal=%d newToBal=%d",
			tx.From, tx.To, tx.Amount, fromAcc.Balance, toAcc.Balance)
	}

	return nil
}

// runHTTP starts a simple HTTP server exposing a minimal API.
func (n *Node) runHTTP() {
	mux := http.NewServeMux()

	// GET /head  -> {"height": <uint64>}
	mux.HandleFunc("/head", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		h, err := n.getHeadHeight()
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to read head: %v", err), http.StatusInternalServerError)
			return
		}

		resp := map[string]any{"height": h}
		writeJSON(w, http.StatusOK, resp)
	})

	// GET /account/{addr} -> {"address": "...", "balance": ..., "nonce": ...}
	mux.HandleFunc("/account/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// crude path parsing: /account/<address>
		path := strings.TrimPrefix(r.URL.Path, "/account/")
		if path == "" {
			http.Error(w, "missing address", http.StatusBadRequest)
			return
		}

		addr := core.Address(path)
		acc, err := n.loadAccount(addr)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to load account: %v", err), http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusOK, acc)
	})

	// POST /tx/dev  -> enqueue a simple dev tx (no signature) from JSON body.
	type devTxRequest struct {
		From   string `json:"from"`
		To     string `json:"to"`
		Amount uint64 `json:"amount"`
	}

	mux.HandleFunc("/tx/dev", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req devTxRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON body", http.StatusBadRequest)
			return
		}
		if req.From == "" || req.To == "" || req.Amount == 0 {
			http.Error(w, "from, to, and amount are required", http.StatusBadRequest)
			return
		}

		fromAddr := core.Address(req.From)
		toAddr := core.Address(req.To)

		fromAcc, err := n.loadAccount(fromAddr)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to load sender account: %v", err), http.StatusInternalServerError)
			return
		}

		// Build tx (no signature yet).
		tx := core.Transaction{
			ID:        uuid.New(),
			From:      fromAddr,
			To:        toAddr,
			Amount:    req.Amount,
			Nonce:     fromAcc.Nonce + 1,
			Timestamp: time.Now().UTC(),
		}

		n.AddTx(tx)

		resp := map[string]any{
			"status": "queued",
			"txId":   tx.ID.String(),
		}
		writeJSON(w, http.StatusAccepted, resp)
	})

	server := &http.Server{
		Addr:    n.cfg.HTTPAddr,
		Handler: mux,
	}

	// Graceful shutdown when node context is cancelled.
	go func() {
		<-n.ctx.Done()
		log.Println("[http] shutting down HTTP server...")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			log.Printf("[http] error during HTTP shutdown: %v", err)
		}
	}()

	log.Printf("[http] listening on %s", n.cfg.HTTPAddr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("[http] server error: %v", err)
	}
}

// writeJSON is a tiny helper for JSON responses.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("[http] failed to write JSON response: %v", err)
	}
}

// Stop gracefully shuts down the node and closes resources.
func (n *Node) Stop() error {
	log.Println("[node] stopping node...")
	n.cancel()

	if err := n.kvStore.Close(); err != nil {
		return fmt.Errorf("failed to close kvStore: %w", err)
	}

	log.Println("[node] node stopped cleanly")
	return nil
}

// RunBlocking is a helper to start the node and block until a SIGINT/SIGTERM.
func (n *Node) RunBlocking() error {
	if err := n.Start(); err != nil {
		return err
	}

	// Listen for OS signals to gracefully shut down.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	log.Printf("[node] received signal: %s", sig.String())

	return n.Stop()
}

// ───────────────────────────────────────────────────────────────
// Chain management helpers
// ───────────────────────────────────────────────────────────────

// ensureGenesis checks if a head exists; if not, it creates and stores the
// genesis block at height 0 and sets the head to 0.
func (n *Node) ensureGenesis() error {
	_, err := n.kvStore.Get([]byte(keyHead))
	if err == nil {
		// Head exists, so we assume chain already initialized.
		log.Println("[node] existing chain found (head key present)")
		return nil
	}

	log.Println("[node] no existing chain found; creating genesis block")

	genesis := core.NewGenesisBlock()
	if err := n.storeBlock(genesis); err != nil {
		return fmt.Errorf("failed to store genesis block: %w", err)
	}
	if err := n.setHeadHeight(genesis.Header.Height); err != nil {
		return fmt.Errorf("failed to set head height for genesis: %w", err)
	}

	log.Printf("[node] genesis block created at height %d", genesis.Header.Height)
	return nil
}

// storeBlock encodes and stores a block keyed by its height.
func (n *Node) storeBlock(b *core.Block) error {
	data, err := core.EncodeBlock(b)
	if err != nil {
		return fmt.Errorf("failed to encode block: %w", err)
	}
	key := blockKey(b.Header.Height)
	if err := n.kvStore.Put(key, data); err != nil {
		return fmt.Errorf("failed to store block at height %d: %w", b.Header.Height, err)
	}
	return nil
}

// loadBlock retrieves and decodes a block by its height.
func (n *Node) loadBlock(height uint64) (*core.Block, error) {
	key := blockKey(height)
	data, err := n.kvStore.Get(key)
	if err != nil {
		return nil, fmt.Errorf("failed to get block at height %d: %w", height, err)
	}
	b, err := core.DecodeBlock(data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode block at height %d: %w", height, err)
	}
	return b, nil
}

// setHeadHeight stores the current head height in LevelDB.
func (n *Node) setHeadHeight(h uint64) error {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, h)
	return n.kvStore.Put([]byte(keyHead), buf)
}

// getHeadHeight reads the current head height from LevelDB.
func (n *Node) getHeadHeight() (uint64, error) {
	data, err := n.kvStore.Get([]byte(keyHead))
	if err != nil {
		return 0, err
	}
	if len(data) != 8 {
		return 0, fmt.Errorf("invalid head height data length: %d", len(data))
	}
	return binary.BigEndian.Uint64(data), nil
}

// blockKey builds the LevelDB key for a given block height.
func blockKey(height uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, height)
	return append([]byte(keyPrefixBlock), buf...)
}

// accountKey builds the LevelDB key for a given account address.
func accountKey(addr core.Address) []byte {
	return append([]byte(keyPrefixAccount), []byte(addr)...)
}

// loadAccount loads an account from LevelDB. If it doesn't exist, returns
// a zeroed account with the given address.
func (n *Node) loadAccount(addr core.Address) (*core.Account, error) {
	key := accountKey(addr)
	data, err := n.kvStore.Get(key)
	if err != nil {
		// Treat "not found" (or any error for now) as a zeroed account (dev-friendly).
		return &core.Account{
			Address: addr,
			Balance: 0,
			Nonce:   0,
		}, nil
	}
	acc, err := core.DecodeAccount(data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode account %s: %w", addr, err)
	}
	return acc, nil
}

// storeAccount persists an account to LevelDB.
func (n *Node) storeAccount(acc *core.Account) error {
	data, err := core.EncodeAccount(acc)
	if err != nil {
		return fmt.Errorf("failed to encode account %s: %w", acc.Address, err)
	}
	key := accountKey(acc.Address)
	if err := n.kvStore.Put(key, data); err != nil {
		return fmt.Errorf("failed to store account %s: %w", acc.Address, err)
	}
	return nil
}
