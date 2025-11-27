package node

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/patmakesapps/patchain/internal/storage"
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

	return &Node{
		cfg:     cfg,
		kvStore: kv,
		ctx:     ctx,
		cancel:  cancel,
	}, nil
}

// Start launches the node's main routines.
func (n *Node) Start() error {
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
