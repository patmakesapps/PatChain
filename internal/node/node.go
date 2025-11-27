package node

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/patmakesapps/patchain/internal/core"
	"github.com/patmakesapps/patchain/internal/storage"
)

// Simple key prefixes for LevelDB.
const (
	keyHead        = "chain:head" // stores current head height as uint64
	keyPrefixBlock = "block:"     // block:<height> => encoded block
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

	// For now, we only simulate some background work and wait for shutdown.
	// Later, we will:
	//   - start P2P server
	//   - start block proposer / validator
	//   - start HTTP API
	go n.runEventLoop()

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
