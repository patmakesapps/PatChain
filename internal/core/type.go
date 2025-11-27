package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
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

func init() {
	// Register types for gob so encoding/decoding works consistently.
	gob.Register(Transaction{})
	gob.Register(Block{})
	gob.Register(BlockHeader{})
	gob.Register(Account{})
}

// NewGenesisBlock creates the first block in the chain.
// Height = 0, no previous hash, and empty tx list for now.
func NewGenesisBlock() *Block {
	header := BlockHeader{
		Height:        0,
		PrevBlockHash: nil,
		Timestamp:     time.Now().UTC(),
	}

	b := &Block{
		Header:       header,
		Transactions: nil,
	}

	b.Hash = HashBlock(b)
	return b
}

// HashBlock computes a SHA-256 hash of the block header + minimal tx info.
// This is not a PoW hash, just a unique fingerprint for v1.
func HashBlock(b *Block) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)

	// Encode header and basic tx info to derive the hash.
	_ = enc.Encode(b.Header)
	_ = enc.Encode(len(b.Transactions))

	for _, tx := range b.Transactions {
		_ = enc.Encode(tx.ID)
		_ = enc.Encode(tx.From)
		_ = enc.Encode(tx.To)
		_ = enc.Encode(tx.Amount)
		_ = enc.Encode(tx.Nonce)
		_ = enc.Encode(tx.Timestamp)
	}

	sum := sha256.Sum256(buf.Bytes())
	return sum[:]
}

// EncodeBlock serializes a block to bytes for storage in LevelDB.
func EncodeBlock(b *Block) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(b); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeBlock deserializes a block from bytes read from LevelDB.
func DecodeBlock(data []byte) (*Block, error) {
	var b Block
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&b); err != nil {
		return nil, err
	}
	return &b, nil
}

// EncodeAccount serializes an account to bytes for storage in LevelDB.
func EncodeAccount(a *Account) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(a); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeAccount deserializes an account from bytes read from LevelDB.
func DecodeAccount(data []byte) (*Account, error) {
	var a Account
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&a); err != nil {
		return nil, err
	}
	return &a, nil
}
