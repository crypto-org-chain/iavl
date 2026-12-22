package cache

// Node represents a node eligible for caching.
type Node interface {
	GetKey() []byte
}

// Cache is an in-memory structure to persist nodes for quick access.
// Please see lruCache for more details about why we need a custom
// cache implementation.
type Cache interface {
	// Adds node to cache. If full and had to remove the oldest element,
	// returns the oldest, otherwise nil.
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
	dict            map[string]*entry
	maxElementCount int
	head, tail      *entry
}

// entry keeps its map key so eviction needs no call to Node.GetKey, which allocates for tree nodes.
type entry struct {
	key        string
	node       Node
	prev, next *entry
}

var _ Cache = (*lruCache)(nil)

func New(maxElementCount int) Cache {
	return &lruCache{
		dict:            make(map[string]*entry),
		maxElementCount: maxElementCount,
	}
}

func (c *lruCache) Add(node Node) Node {
	key := string(node.GetKey())
	if e, exists := c.dict[key]; exists {
		c.moveToFront(e)
		old := e.node
		e.node = node
		return old
	}

	if c.maxElementCount <= 0 {
		return node
	}

	if len(c.dict) < c.maxElementCount {
		e := &entry{key: key, node: node}
		c.dict[key] = e
		c.pushFront(e)
		return nil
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
	return e.node
}

func (c *lruCache) pushFront(e *entry) {
	e.prev, e.next = nil, c.head
	if c.head != nil {
		c.head.prev = e
	}
	c.head = e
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
