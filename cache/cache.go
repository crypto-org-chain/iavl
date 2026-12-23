package cache

import "sync/atomic"

// Node represents a node eligible for caching.
type Node interface {
	GetKey() []byte
}

// Cache is an in-memory structure to persist nodes for quick access.
// Please see lruCache for more details about why we need a custom
// cache implementation.
// Implementations are safe for concurrent use only where their constructor says so.
type Cache interface {
	// Adds node to cache. Returns the node left out, if any: the one it replaced
	// or evicted, or node itself when the cache has no room for it.
	// CONTRACT: node can never be nil. Otherwise, cache panics.
	Add(node Node) Node

	// Returns Node for the key, if exists. nil otherwise.
	Get(key []byte) Node

	// Has returns true if node with key exists in cache, false otherwise.
	Has(key []byte) bool

	// Remove removes node with key from cache. The removed node is returned.
	// if not in cache, return nil.
	Remove(key []byte) Node

	// Len returns the cache length.
	Len() int
}

// lruCache is an LRU cache implementation.
// The motivation for using a custom cache implementation is to
// allow for a custom max policy.
//
// Currently, the cache maximum is implemented in terms of the
// number of nodes which is not intuitive to configure.
// Instead, we are planning to add a byte maximum.
// The alternative implementations do not allow for
// customization and the ability to estimate the byte
// size of the cache.
type lruCache struct {
	dict       map[string]*entry
	free       *freeSlots
	head, tail *entry
	// seq counts pushes to the front, so seq-e.seq bounds entry e's position.
	seq int
}

// freeSlots is the unused capacity all shards of a cache draw from; for an unsharded cache the atomic is uncontended.
type freeSlots struct{ n atomic.Int64 }

func newFreeSlots(n int) *freeSlots {
	f := &freeSlots{}
	f.n.Store(int64(n))
	return f
}

// take only reads once the cache is full, so steady-state Adds on different shards do not contend.
func (f *freeSlots) take() bool {
	for n := f.n.Load(); n > 0; n = f.n.Load() {
		if f.n.CompareAndSwap(n, n-1) {
			return true
		}
	}
	return false
}

func (f *freeSlots) give() { f.n.Add(1) }

// entry keeps its map key so eviction needs no call to Node.GetKey, which allocates for tree nodes.
type entry struct {
	key        string
	node       Node
	prev, next *entry
	seq        int
}

var _ Cache = (*lruCache)(nil)

// New returns an LRU cache that is not safe for concurrent use.
func New(maxElementCount int) Cache {
	return newLRU(newFreeSlots(maxElementCount))
}

func newLRU(free *freeSlots) *lruCache {
	return &lruCache{dict: make(map[string]*entry), free: free}
}

func (c *lruCache) Add(node Node) Node {
	return c.add(string(node.GetKey()), node)
}

func (c *lruCache) add(key string, node Node) Node {
	if e, exists := c.dict[key]; exists {
		c.moveToFront(e)
		old := e.node
		e.node = node
		return old
	}

	if c.free.take() {
		e := &entry{key: key, node: node}
		c.dict[key] = e
		c.pushFront(e)
		return nil
	}

	if c.tail == nil {
		return node
	}

	// Full: reuse the evicted entry so a steady-state Add does not allocate.
	e := c.tail
	old := e.node
	delete(c.dict, e.key)
	e.key, e.node = key, node
	c.dict[key] = e
	c.moveToFront(e)
	return old
}

func (c *lruCache) Get(key []byte) Node {
	if e, hit := c.dict[string(key)]; hit {
		c.moveToFront(e)
		return e.node
	}
	return nil
}

// peek returns the node without promoting it, and an upper bound on its position from the front.
func (c *lruCache) peek(key []byte) (node Node, position int) {
	e, hit := c.dict[string(key)]
	if !hit {
		return nil, 0
	}
	return e.node, c.seq - e.seq
}

func (c *lruCache) Has(key []byte) bool {
	_, exists := c.dict[string(key)]
	return exists
}

func (c *lruCache) Len() int {
	return len(c.dict)
}

func (c *lruCache) Remove(key []byte) Node {
	e, exists := c.dict[string(key)]
	if !exists {
		return nil
	}
	delete(c.dict, e.key)
	c.unlink(e)
	c.free.give()
	return e.node
}

func (c *lruCache) pushFront(e *entry) {
	e.prev, e.next = nil, c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
	c.seq++
	e.seq = c.seq
	if c.tail == nil {
		c.tail = e
	}
}

func (c *lruCache) unlink(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (c *lruCache) moveToFront(e *entry) {
	if c.head == e {
		return
	}
	c.unlink(e)
	c.pushFront(e)
}
