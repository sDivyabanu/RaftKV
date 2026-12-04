// Package storage persists Raft state and application data in bbolt.
//
// Layout (one bbolt file per node):
//
//	meta : "term" -> uint64, "voted_for" -> string, "last_applied" -> uint64
//	log  : big-endian uint64 index -> JSON raft.LogEntry
//	kv   : key -> value (committed application state)
//
// Every write is a bbolt read-write transaction, which is fsynced before
// Update returns, so a nil error means the data is durable.
package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"

	"raftkv/internal/raft"
)

var (
	bucketMeta = []byte("meta")
	bucketLog  = []byte("log")
	bucketKV   = []byte("kv")

	keyTerm        = []byte("term")
	keyVotedFor    = []byte("voted_for")
	keyLastApplied = []byte("last_applied")
)

// Bolt is the bbolt-backed store for one node. It is safe for concurrent use.
type Bolt struct {
	db *bolt.DB
}

// Open opens (creating if needed) the database in dir.
func Open(dir string) (*Bolt, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create data dir: %w", err)
	}
	path := filepath.Join(dir, "raftkv.db")
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", path, err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketMeta, bucketLog, bucketKV} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: init buckets: %w", err)
	}
	return &Bolt{db: db}, nil
}

// Close closes the database.
func (b *Bolt) Close() error { return b.db.Close() }

func u64(v uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, v)
	return buf
}

func readU64(v []byte) (uint64, error) {
	if v == nil {
		return 0, nil
	}
	if len(v) != 8 {
		return 0, errors.New("storage: corrupt uint64 value")
	}
	return binary.BigEndian.Uint64(v), nil
}

// LoadHardState implements raft.Storage.
func (b *Bolt) LoadHardState() (raft.HardState, error) {
	var hs raft.HardState
	err := b.db.View(func(tx *bolt.Tx) error {
		m := tx.Bucket(bucketMeta)
		t, err := readU64(m.Get(keyTerm))
		if err != nil {
			return err
		}
		hs.CurrentTerm = t
		hs.VotedFor = string(m.Get(keyVotedFor))
		return nil
	})
	return hs, err
}

// SaveHardState implements raft.Storage.
func (b *Bolt) SaveHardState(hs raft.HardState) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		m := tx.Bucket(bucketMeta)
		if err := m.Put(keyTerm, u64(hs.CurrentTerm)); err != nil {
			return err
		}
		return m.Put(keyVotedFor, []byte(hs.VotedFor))
	})
}

// LoadLog implements raft.Storage.
func (b *Bolt) LoadLog() ([]raft.LogEntry, error) {
	var out []raft.LogEntry
	err := b.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketLog).ForEach(func(k, v []byte) error {
			var e raft.LogEntry
			if err := json.Unmarshal(v, &e); err != nil {
				return fmt.Errorf("storage: decode log entry: %w", err)
			}
			if idx, _ := readU64(k); idx != e.Index {
				return fmt.Errorf("storage: log key %d holds entry %d", idx, e.Index)
			}
			out = append(out, e)
			return nil
		})
	})
	return out, err
}

// TruncateAndAppend implements raft.Storage. Truncation and append happen in
// one transaction, so a crash leaves either the old or the new log.
func (b *Bolt) TruncateAndAppend(from uint64, entries []raft.LogEntry) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		lb := tx.Bucket(bucketLog)
		if from > 0 {
			c := lb.Cursor()
			var keys [][]byte
			for k, _ := c.Seek(u64(from)); k != nil; k, _ = c.Next() {
				keys = append(keys, append([]byte(nil), k...))
			}
			for _, k := range keys {
				if err := lb.Delete(k); err != nil {
					return err
				}
			}
		}
		for _, e := range entries {
			v, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err := lb.Put(u64(e.Index), v); err != nil {
				return err
			}
		}
		return nil
	})
}

// KVOp is one mutation of the application key space.
type KVOp struct {
	Delete bool
	Key    string
	Value  string
}

// ApplyKV writes ops and the new last-applied index in a single
// transaction, so application state and lastApplied never diverge.
func (b *Bolt) ApplyKV(ops []KVOp, lastApplied uint64) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		kv := tx.Bucket(bucketKV)
		for _, op := range ops {
			var err error
			if op.Delete {
				err = kv.Delete([]byte(op.Key))
			} else {
				err = kv.Put([]byte(op.Key), []byte(op.Value))
			}
			if err != nil {
				return err
			}
		}
		return tx.Bucket(bucketMeta).Put(keyLastApplied, u64(lastApplied))
	})
}

// LoadKV returns the persisted application state and last applied index.
func (b *Bolt) LoadKV() (map[string]string, uint64, error) {
	data := make(map[string]string)
	var applied uint64
	err := b.db.View(func(tx *bolt.Tx) error {
		var err error
		if applied, err = readU64(tx.Bucket(bucketMeta).Get(keyLastApplied)); err != nil {
			return err
		}
		return tx.Bucket(bucketKV).ForEach(func(k, v []byte) error {
			data[string(k)] = string(v)
			return nil
		})
	})
	return data, applied, err
}
