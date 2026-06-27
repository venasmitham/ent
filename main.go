package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
)

// Cache interface defines the operations for our entity cache.
type Cache interface {
	Get(ctx context.Context, key string) (any, bool)
	Set(ctx context.Context, key string, val any)
	Delete(ctx context.Context, key string)
}

// MemoryCache is an in-memory implementation of Cache.	ype MemoryCache struct {
	mu   sync.RWMutex
	data map[string]any
}

func NewMemoryCache() *MemoryCache {
	return &MemoryCache{data: make(map[string]any)}
}

func (c *MemoryCache) Get(ctx context.Context, key string) (any, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	val, ok := c.data[key]
	return val, ok
}

func (c *MemoryCache) Set(ctx context.Context, key string, val any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = val
}

func (c *MemoryCache) Delete(ctx context.Context, key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.data, key)
}

// TxCache wraps a transaction and tracks mutated keys to evict them on rollback.
type TxCache struct {
	cache       Cache
	mutatedKeys []string
	mu          sync.Mutex
}

func NewTxCache(cache Cache) *TxCache {
	return &TxCache{cache: cache}
}

func (tc *TxCache) RecordMutation(key string) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.mutatedKeys = append(tc.mutatedKeys, key)
}

func (tc *TxCache) Rollback(ctx context.Context) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	for _, key := range tc.mutatedKeys {
		tc.cache.Delete(ctx, key)
	}
	tc.mutatedKeys = nil
}

// Mock DB and Client to simulate Ent behavior
type User struct {
	ID   int
	Name string
}
	ype Client struct {
	db    map[int]*User
	cache Cache
	mu    sync.RWMutex
}

func NewClient(cache Cache) *Client {
	return &Client{
		db:    make(map[int]*User),
		cache: cache,
	}
}

type Tx struct {
	client *Client
	txCache *TxCache
	ctx    context.Context
	rolledBack bool
	committed  bool
}

func (c *Client) Tx(ctx context.Context) (*Tx, error) {
	return &Tx{
		client:  c,
		txCache: NewTxCache(c.cache),
		ctx:     ctx,
	}, nil
}

func (c *Client) Get(ctx context.Context, id int) (*User, error) {
	key := fmt.Sprintf("user:%d", id)
	if val, ok := c.cache.Get(ctx, key); ok {
		return val.(*User), nil
	}

	c.mu.RLock()
	user, ok := c.db[id]
	c.mu.RUnlock()
	if !ok {
		return nil, errors.New("user not found")
	}

	// Cache the retrieved user
	c.cache.Set(ctx, key, user)
	return user, nil
}

func (tx *Tx) Get(ctx context.Context, id int) (*User, error) {
	key := fmt.Sprintf("user:%d", id)
	if val, ok := tx.client.cache.Get(ctx, key); ok {
		return val.(*User), nil
	}

	tx.client.mu.RLock()
	user, ok := tx.client.db[id]
	tx.client.mu.RUnlock()
	if !ok {
		return nil, errors.New("user not found")
	}

	return user, nil
}

func (tx *Tx) UpdateName(ctx context.Context, id int, name string) error {
	key := fmt.Sprintf("user:%d", id)
	
	// Simulate updating the database state within transaction
	tx.client.mu.Lock()
	user, ok := tx.client.db[id]
	if ok {
		user.Name = name
	}
	tx.client.mu.Unlock()

	if !ok {
		return errors.New("user not found")
	}

	// Update the cache with the new uncommitted state
	tx.client.cache.Set(ctx, key, &User{ID: id, Name: name})
	// Track the mutation for rollback invalidation
	tx.txCache.RecordMutation(key)

	return nil
}

func (tx *Tx) Commit() error {
	if tx.rolledBack || tx.committed {
		return errors.New("tx already completed")
	}
	tx.committed = true
	return nil
}

func (tx *Tx) Rollback() error {
	if tx.rolledBack || tx.committed {
		return errors.New("tx already completed")
	}
	tx.rolledBack = true
	tx.txCache.Rollback(tx.ctx)
	return nil
}

func main() {
	ctx := context.Background()
	cache := NewMemoryCache()
	client := NewClient(cache)

	// Seed a record
	userID := 1
	client.db[userID] = &User{ID: userID, Name: "Alice"}

	// Start a transaction
	tx, err := client.Tx(ctx)
	if err != nil {
		panic(err)
	}

	// Update the record within the transaction
	err = tx.UpdateName(ctx, userID, "Bob")
	if err != nil {
		panic(err)
	}

	// Force a rollback
	err = tx.Rollback()
	if err != nil {
		panic(err)
	}

	// Query the record again using the standard client
	user, err := client.Get(ctx, userID)
	if err != nil {
		panic(err)
	}

	fmt.Printf("User Name: %s\n", user.Name)
	if user.Name == "Alice" {
		fmt.Println("Success: Cache correctly invalidated on rollback!")
	} else {
		fmt.Println("Failure: Cache contains dirty uncommitted changes!")
	}
}
