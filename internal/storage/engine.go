package storage

import (
	"errors"
	"sort"
	"sync"
)

var (
	ErrKeyNotFound = errors.New("key not found")
)

// KVPair represents a key-value tuple.
type KVPair struct {
	Key   string
	Value string
}

// Engine defines the interface for our storage engine.
type Engine interface {
	Put(key, value string) error
	Get(key string) (string, error)
	Delete(key string) error
	RangeScan(start, end string) ([]KVPair, error)
	GetState() map[string]string
	SetState(state map[string]string) error
}

// MemEngine is a thread-safe in-memory storage engine.
type MemEngine struct {
	mu sync.RWMutex
	db map[string]string
}

// NewMemEngine creates a new MemEngine instance.
func NewMemEngine() *MemEngine {
	return &MemEngine{
		db: make(map[string]string),
	}
}

// Put inserts or updates a key-value pair.
func (me *MemEngine) Put(key, value string) error {
	me.mu.Lock()
	defer me.mu.Unlock()
	me.db[key] = value
	return nil
}

// Get retrieves a value by key. Returns ErrKeyNotFound if the key does not exist.
func (me *MemEngine) Get(key string) (string, error) {
	me.mu.RLock()
	defer me.mu.RUnlock()
	val, ok := me.db[key]
	if !ok {
		return "", ErrKeyNotFound
	}
	return val, nil
}

// Delete removes a key-value pair. Returns ErrKeyNotFound if key does not exist.
func (me *MemEngine) Delete(key string) error {
	me.mu.Lock()
	defer me.mu.Unlock()
	if _, ok := me.db[key]; !ok {
		return ErrKeyNotFound
	}
	delete(me.db, key)
	return nil
}

// RangeScan performs a lexicographical range scan between [start, end).
// If end is empty, it scans from start to the end of the key space.
func (me *MemEngine) RangeScan(start, end string) ([]KVPair, error) {
	me.mu.RLock()
	defer me.mu.RUnlock()

	var pairs []KVPair
	for k, v := range me.db {
		if k >= start && (end == "" || k < end) {
			pairs = append(pairs, KVPair{Key: k, Value: v})
		}
	}

	// Sort lexicographically by key
	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].Key < pairs[j].Key
	})

	return pairs, nil
}

// GetState returns a copy of the entire in-memory key-value state.
// This is useful for building snapshots.
func (me *MemEngine) GetState() map[string]string {
	me.mu.RLock()
	defer me.mu.RUnlock()

	copyState := make(map[string]string, len(me.db))
	for k, v := range me.db {
		copyState[k] = v
	}
	return copyState
}

// SetState replaces the in-memory state with a new state map.
// This is useful for restoring from snapshots.
func (me *MemEngine) SetState(state map[string]string) error {
	me.mu.Lock()
	defer me.mu.Unlock()

	me.db = make(map[string]string, len(state))
	for k, v := range state {
		me.db[k] = v
	}
	return nil
}
