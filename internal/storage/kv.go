package storage

import (
	"errors"
	"path/filepath"

	"github.com/syndtr/goleveldb/leveldb"
)

// KV is a simple key-value store interface that our node will use.
type KV interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
	Close() error
}

// LevelDBStore is a LevelDB-backed implementation of KV.
type LevelDBStore struct {
	db *leveldb.DB
}

// OpenLevelDB opens (or creates) a LevelDB database at the given path.
func OpenLevelDB(path string) (*LevelDBStore, error) {
	dbPath := filepath.Clean(path)
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		return nil, err
	}
	return &LevelDBStore{db: db}, nil
}

func (s *LevelDBStore) Get(key []byte) ([]byte, error) {
	val, err := s.db.Get(key, nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return nil, err
	}
	return val, err
}

func (s *LevelDBStore) Put(key, value []byte) error {
	return s.db.Put(key, value, nil)
}

func (s *LevelDBStore) Delete(key []byte) error {
	return s.db.Delete(key, nil)
}

func (s *LevelDBStore) Close() error {
	return s.db.Close()
}
