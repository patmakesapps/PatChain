package core

import (
	"time"

	"github.com/google/uuid"
)

// Address is a simple alias for now (later we can make it a hash of a public key).
type Address string

// Transaction represents a simple value transfer between two accounts.
//
// For v1, no smart contracts, no gas. Just:
//   - From
//   - To
//   - Amount
//   - Nonce (to prevent replay)
//   - Timestamp
//   - Signature placeholder (later: real crypto)
type Transaction struct {
	ID        uuid.UUID `json:"id"`
	From      Address   `json:"from"`
	To        Address   `json:"to"`
	Amount    uint64    `json:"amount"`
	Nonce     uint64    `json:"nonce"`
	Timestamp time.Time `json:"timestamp"`

	// TODO: add real signatures later
	Signature []byte `json:"signature,omitempty"`
}

// BlockHeader contains all the metadata used for hashing & validation.
type BlockHeader struct {
	Height        uint64    `json:"height"`
	PrevBlockHash []byte    `json:"prevBlockHash"`
	Timestamp     time.Time `json:"timestamp"`

	// TODO: add merkle root, proposer address, etc.
}

// Block is a basic block with a header & a list of transactions.
type Block struct {
	Hash         []byte        `json:"hash"`
	Header       BlockHeader   `json:"header"`
	Transactions []Transaction `json:"transactions"`
}

// Account represents the current state of an address.
type Account struct {
	Address Address `json:"address"`
	Balance uint64  `json:"balance"`
	Nonce   uint64  `json:"nonce"`
}
