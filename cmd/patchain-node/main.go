package main

import (
	"flag"
	"log"
	"os"
	"path/filepath"

	"github.com/patmakesapps/patchain/internal/node"
)

func main() {
	// Simple flags for now. We can later replace this with Cobra for nicer CLI UX.
	var (
		dataDir    string
		nodeName   string
		httpAddr   string
		listenAddr string
	)

	flag.StringVar(&dataDir, "datadir", "./data", "Directory to store blockchain data")
	flag.StringVar(&nodeName, "name", "patchain-node-1", "Logical name of this node")
	flag.StringVar(&httpAddr, "http", ":8545", "HTTP API listen address (reserved for future)")
	flag.StringVar(&listenAddr, "listen", ":30303", "P2P listen address (reserved for future)")
	flag.Parse()

	// Normalize dataDir
	absDataDir, err := filepath.Abs(dataDir)
	if err != nil {
		log.Fatalf("failed to resolve data dir: %v", err)
	}

	if err := os.MkdirAll(absDataDir, 0o755); err != nil {
		log.Fatalf("failed to create data dir: %v", err)
	}

	cfg := node.Config{
		DataDir:    absDataDir,
		NodeName:   nodeName,
		ListenAddr: listenAddr,
		HTTPAddr:   httpAddr,
	}

	n, err := node.NewNode(cfg)
	if err != nil {
		log.Fatalf("failed to create node: %v", err)
	}

	if err := n.RunBlocking(); err != nil {
		log.Fatalf("node terminated with error: %v", err)
	}
}
