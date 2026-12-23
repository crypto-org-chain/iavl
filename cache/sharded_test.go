package cache_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/cosmos/iavl/cache"
)

type ShardedCacheSuite struct{ suite.Suite }

func TestShardedCacheSuite(t *testing.T) {
	suite.Run(t, new(ShardedCacheSuite))
}

func numberedNode(i int) cache.Node {
	return &testNode{key: []byte(fmt.Sprintf("%s%d", testKey, i))}
}

func (s *ShardedCacheSuite) TestCapacity() {
	testCases := []struct {
		name       string
		capacity   int
		shardCount int
		added      int
		removed    int
		expLen     int
	}{
		{"nothing is evicted before the whole cache is full", 1024, 16, 1024, 0, 1024},
		{"adds past capacity evict", 1024, 16, 5000, 0, 1024},
		{"removals free their slots", 1024, 16, 5000, 5000, 1024},
		{"zero capacity caches nothing", 0, 16, 100, 0, 0},
		{"negative capacity caches nothing", -1, 16, 100, 0, 0},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			c := cache.NewShardedWithShards(tc.capacity, tc.shardCount)
			for i := 0; i < tc.added; i++ {
				c.Add(numberedNode(i))
			}
			if tc.removed > 0 {
				for i := 0; i < tc.removed; i++ {
					c.Remove(numberedNode(i).GetKey())
				}
				s.Require().Zero(c.Len())
				for i := 0; i < tc.added; i++ {
					c.Add(numberedNode(i))
				}
			}
			s.Require().Equal(tc.expLen, c.Len())
		})
	}
}

func (s *ShardedCacheSuite) TestShardsOnlyLargeCaches() {
	testCases := []struct {
		name        string
		capacity    int
		expExactLRU bool
	}{
		{"small cache evicts in exact LRU order", 1023, true},
		{"large cache evicts per shard, so not in exact LRU order", 1024, false},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			c := cache.NewSharded(tc.capacity)
			for i := 0; i < 2*tc.capacity; i++ {
				c.Add(numberedNode(i))
			}
			s.Require().Equal(tc.capacity, c.Len())
			newest := 0
			for i := tc.capacity; i < 2*tc.capacity; i++ {
				if c.Has(numberedNode(i).GetKey()) {
					newest++
				}
			}
			s.Require().Equal(tc.expExactLRU, newest == tc.capacity)
		})
	}
}

func (s *ShardedCacheSuite) TestAddReturnsNodeLeftOut() {
	c := cache.NewShardedWithShards(1, 16)
	s.Require().Nil(c.Add(numberedNode(0)))
	uncached := 0
	for i := 1; i < 100; i++ {
		n := numberedNode(i)
		left := c.Add(n)
		s.Require().NotNil(left)
		s.Require().False(c.Has(left.GetKey()))
		s.Require().Equal(1, c.Len())
		if left == n {
			uncached++
		}
	}
	s.Require().Positive(uncached, "a shard with no entries must hand back the node it cannot cache")
}

func (s *ShardedCacheSuite) TestGetPromotion() {
	const capacity = 8
	testCases := []struct {
		name      string
		malleate  func(c cache.Cache)
		added     int
		survivor  int
		expCached bool
	}{
		{
			name:      "hit on the oldest entry is promoted past later evictions",
			malleate:  func(c cache.Cache) { s.Require().NotNil(c.Get(numberedNode(0).GetKey())) },
			added:     capacity / 2,
			survivor:  0,
			expCached: true,
		},
		{
			name:      "oldest entry without a hit is evicted",
			malleate:  func(cache.Cache) {},
			added:     capacity / 2,
			survivor:  0,
			expCached: false,
		},
		{
			name:      "miss returns nil and changes nothing",
			malleate:  func(c cache.Cache) { s.Require().Nil(c.Get(numberedNode(capacity).GetKey())) },
			added:     capacity / 2,
			survivor:  1,
			expCached: false,
		},
		{
			// A promoted second-newest entry would outlive the newest one.
			name:      "hit in the newest quarter is not promoted",
			malleate:  func(c cache.Cache) { s.Require().NotNil(c.Get(numberedNode(capacity - 2).GetKey())) },
			added:     capacity - 1,
			survivor:  capacity - 2,
			expCached: false,
		},
	}
	for _, tc := range testCases {
		s.Run(tc.name, func() {
			c := cache.NewShardedWithShards(capacity, 1)
			for i := 0; i < capacity; i++ {
				c.Add(numberedNode(i))
			}
			tc.malleate(c)
			for i := capacity; i < capacity+tc.added; i++ {
				c.Add(numberedNode(i))
			}
			s.Require().Equal(tc.expCached, c.Has(numberedNode(tc.survivor).GetKey()))
			s.Require().Equal(capacity, c.Len())
		})
	}
}

func (s *ShardedCacheSuite) TestGetPromotionWindowIsPerShard() {
	// The oldest nodes sit about 60 deep in their shard, so a window of capacity/4 (256) would wrongly skip their promotion.
	const capacity, oldest, added = 1024, 64, 128
	c := cache.NewSharded(capacity)
	for i := 0; i < capacity; i++ {
		c.Add(numberedNode(i))
	}
	for i := 0; i < oldest; i++ {
		s.Require().NotNil(c.Get(numberedNode(i).GetKey()))
	}
	for i := capacity; i < capacity+added; i++ {
		c.Add(numberedNode(i))
	}
	for i := 0; i < oldest; i++ {
		s.Require().True(c.Has(numberedNode(i).GetKey()), "node %d was hit, so it must outlive its shard's older entries", i)
	}
}

type shiftingKeyNode struct{ calls int }

func (n *shiftingKeyNode) GetKey() []byte {
	n.calls++
	return []byte(fmt.Sprintf("%s%d", testKey, n.calls))
}

func (s *ShardedCacheSuite) TestAddKeysByFirstGetKey() {
	c := cache.NewShardedWithShards(64, 16)
	n := &shiftingKeyNode{}
	c.Add(n)
	s.Require().True(c.Has([]byte(testKey + "1")))
}

func (s *ShardedCacheSuite) TestConcurrentAccess() {
	// An odd key count makes every kind of operation reach every key.
	const workers, ops, keys = 8, 2000, 257
	c := cache.NewShardedWithShards(keys/2, 4)
	var removed atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				n := numberedNode((w*ops + i) % keys)
				switch i % 4 {
				case 0:
					c.Add(n)
				case 1:
					if got := c.Get(n.GetKey()); got != nil {
						s.Equal(n.GetKey(), got.GetKey())
					}
				case 2:
					c.Has(n.GetKey())
				case 3:
					if c.Remove(n.GetKey()) != nil {
						removed.Add(1)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	s.Require().Positive(removed.Load())
	// Adding every key fills the cache exactly, unless racing Adds and Removes leaked a slot.
	for i := 0; i < keys; i++ {
		c.Add(numberedNode(i))
	}
	s.Require().Equal(keys/2, c.Len())
}
