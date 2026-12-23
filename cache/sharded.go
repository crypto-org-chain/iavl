package cache

import (
	"hash/maphash"
	"sync"
)

type shard struct {
	mtx sync.RWMutex
	lru *lruCache
	// Keeps readers of neighboring shards off the same cache line.
	_ [128]byte
}

type shardedCache struct {
	seed   maphash.Seed
	shards []shard
	// A Get hit within this many positions of a shard's front is not promoted, so it needs only the read lock.
	recentWindow int
}

var _ Cache = (*shardedCache)(nil)

// A cache below shardCount*minShardSize keeps one shard, since a shard still empty when the cache fills never caches a node.
const shardCount, minShardSize = 16, 64

// NewSharded returns a Cache that is safe for concurrent use and holds up to maxElementCount nodes in total. A large
// cache is split into independently locked shards, so eviction is LRU only within a shard. A hit on one of a shard's
// newest entries takes only a read lock, so it does not promote the entry.
func NewSharded(maxElementCount int) Cache {
	if maxElementCount < shardCount*minShardSize {
		return newSharded(maxElementCount, 1)
	}
	return newSharded(maxElementCount, shardCount)
}

func newSharded(maxElementCount, shards int) *shardedCache {
	c := &shardedCache{
		seed:         maphash.MakeSeed(),
		shards:       make([]shard, shards),
		recentWindow: maxElementCount / shards / 4,
	}
	free := newFreeSlots(maxElementCount)
	for i := range c.shards {
		c.shards[i].lru = newLRU(free)
	}
	return c
}

func (c *shardedCache) shardFor(key []byte) *shard {
	return &c.shards[maphash.Bytes(c.seed, key)%uint64(len(c.shards))]
}

func (c *shardedCache) Add(node Node) Node {
	key := node.GetKey()
	s := c.shardFor(key)
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.lru.add(string(key), node)
}

func (c *shardedCache) Get(key []byte) Node {
	s := c.shardFor(key)
	s.mtx.RLock()
	node, position := s.lru.peek(key)
	s.mtx.RUnlock()
	if node == nil || position < c.recentWindow {
		return node
	}
	s.mtx.Lock()
	s.lru.Get(key)
	s.mtx.Unlock()
	return node
}

func (c *shardedCache) Has(key []byte) bool {
	s := c.shardFor(key)
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.lru.Has(key)
}

func (c *shardedCache) Remove(key []byte) Node {
	s := c.shardFor(key)
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.lru.Remove(key)
}

func (c *shardedCache) Len() int {
	n := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mtx.RLock()
		n += s.lru.Len()
		s.mtx.RUnlock()
	}
	return n
}
