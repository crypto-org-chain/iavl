package iavl

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dbm "github.com/cosmos/iavl/db"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type PruneTestSuite struct {
	suite.Suite
	tree *MutableTree
}

func TestPruneTestSuite(t *testing.T) {
	suite.Run(t, new(PruneTestSuite))
}

func (s *PruneTestSuite) newTree(db dbm.DB, cacheSize int, options ...Option) {
	s.tree = NewMutableTree(db, cacheSize, true, NewNopLogger(), options...)
	_, err := s.tree.Load()
	s.Require().NoError(err)
}

// save commits one version that sets the given keys to values unique to that version.
func (s *PruneTestSuite) save(keys ...string) {
	for _, key := range keys {
		_, err := s.tree.Set([]byte(key), []byte(fmt.Sprintf("%s-%d", key, s.tree.WorkingVersion())))
		s.Require().NoError(err)
	}
	_, _, err := s.tree.SaveVersion()
	s.Require().NoError(err)
}

func (s *PruneTestSuite) TestSharedNodeKeepsKey() {
	rootKey := &NodeKey{version: 1, nonce: 1}
	reformattedKey := &NodeKey{version: 1, nonce: 0}

	testCases := []struct {
		name           string
		malleate       func() *Node
		pruneTo        int64
		expReformatted bool
	}{
		{
			name: "root referenced by the next version",
			malleate: func() *Node {
				s.save("a")
				s.save()
				reader, err := s.tree.GetImmutable(2)
				s.Require().NoError(err)
				return reader.root
			},
			pruneTo:        1,
			expReformatted: true,
		},
		{
			name: "orphaned root that was already reformatted",
			malleate: func() *Node {
				s.save("a")
				s.save()
				s.save("b")
				s.save("a")
				s.Require().NoError(s.tree.DeleteVersionsTo(1))

				// Reload, so the reformatted node is cached under its original key.
				s.newTree(s.tree.ndb.db, 100)
				reader, err := s.tree.GetImmutable(3)
				s.Require().NoError(err)
				node, err := reader.root.getLeftNode(reader)
				s.Require().NoError(err)
				return node
			},
			pruneTo:        3,
			expReformatted: false,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.newTree(dbm.NewMemDB(), 100)
			node := tc.malleate()
			s.Require().Equal(rootKey.GetKey(), node.GetKey())

			s.Require().NoError(s.tree.DeleteVersionsTo(tc.pruneTo))

			s.Require().Equal(rootKey.GetKey(), node.GetKey())
			has, err := s.tree.ndb.db.Has(s.tree.ndb.nodeKey(rootKey.GetKey()))
			s.Require().NoError(err)
			s.Require().False(has)
			has, err = s.tree.ndb.db.Has(s.tree.ndb.nodeKey(reformattedKey.GetKey()))
			s.Require().NoError(err)
			s.Require().Equal(tc.expReformatted, has)
		})
	}
}

func (s *PruneTestSuite) TestConcurrentReaders() {
	const (
		cacheSize = 1
		changes   = 500
	)
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p"}
	s.newTree(dbm.NewMemDB(), cacheSize)
	s.save(keys...)
	for i := 0; i < changes; i++ {
		s.save(keys[i%len(keys)])
		s.save()
	}
	latest := s.tree.Version()
	reader, err := s.tree.GetImmutable(latest)
	s.Require().NoError(err)

	// Cache misses by readers evict the roots that pruning is reformatting.
	var stop atomic.Bool
	var started, wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		started.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				value, err := reader.Get([]byte(keys[i%len(keys)]))
				if i == 0 {
					started.Done()
				}
				if !s.NoError(err) || !s.NotNil(value) {
					return
				}
			}
		}()
	}
	started.Wait()
	err = s.tree.DeleteVersionsTo(latest - 1)
	stop.Store(true)
	wg.Wait()
	s.Require().NoError(err)

	cachedRoots := 0
	for v := int64(1); v <= latest; v++ {
		if s.tree.ndb.nodeCache.Has(GetRootKey(v)) {
			cachedRoots++
		}
	}
	s.Require().LessOrEqual(cachedRoots, cacheSize, "evicted roots stayed in the cache")
}

type flushHookDB struct {
	dbm.DB
	onFlush func()
}

func (db *flushHookDB) NewBatchWithSize(size int) dbm.Batch {
	return &flushHookBatch{Batch: db.DB.NewBatchWithSize(size), db: db}
}

type flushHookBatch struct {
	dbm.Batch
	db *flushHookDB
}

func (b *flushHookBatch) Write() error {
	if err := b.Batch.Write(); err != nil {
		return err
	}
	b.db.onFlush()
	return nil
}

func (s *PruneTestSuite) contents(db dbm.DB) map[string]string {
	itr, err := db.Iterator(nil, nil)
	s.Require().NoError(err)
	defer itr.Close()
	contents := make(map[string]string)
	for ; itr.Valid(); itr.Next() {
		contents[string(itr.Key())] = string(itr.Value())
	}
	s.Require().NoError(itr.Error())
	return contents
}

func (s *PruneTestSuite) TestInterruptedPrune() {
	testCases := []struct {
		name     string
		malleate func()
		pruneTo  int64
	}{
		{
			name: "root referenced by the latest version",
			malleate: func() {
				s.save("a")
				s.save()
			},
			pruneTo: 1,
		},
		{
			name: "root referenced by several versions",
			malleate: func() {
				s.save("a", "b", "c")
				s.save()
				s.save()
				s.save()
			},
			pruneTo: 2,
		},
		{
			name: "referenced root orphaned later in the same prune",
			malleate: func() {
				s.save("a")
				s.save()
				s.save("a")
				s.save()
			},
			pruneTo: 3,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			db := &flushHookDB{DB: dbm.NewMemDB(), onFlush: func() {}}
			// A threshold of 1 flushes between every two writes, so each flush is a point where a crash can stop the prune.
			s.newTree(db, 100, FlushThresholdOption(1))
			tc.malleate()
			latest, hash := s.tree.Version(), s.tree.Hash()

			var crashed []map[string]string
			db.onFlush = func() { crashed = append(crashed, s.contents(db)) }
			s.Require().NoError(s.tree.DeleteVersionsTo(tc.pruneTo))
			pruned := s.contents(db)
			s.Require().Greater(len(crashed), 1, "the prune must flush partway")
			for version := int64(1); version <= tc.pruneTo; version++ {
				s.Require().NotContains(pruned, string(s.tree.ndb.nodeKey(GetRootKey(version))), "version %d must be pruned", version)
			}

			for i, contents := range crashed {
				restarted := dbm.NewMemDB()
				for key, value := range contents {
					s.Require().NoError(restarted.Set([]byte(key), []byte(value)))
				}

				for version := tc.pruneTo + 1; version <= latest; version++ {
					s.tree = NewMutableTree(restarted, 0, true, NewNopLogger())
					_, err := s.tree.LoadVersion(version)
					s.Require().NoError(err, "version %d after flush %d", version, i)
				}
				s.Require().Equal(hash, s.tree.Hash())

				s.Require().NoError(s.tree.DeleteVersionsTo(tc.pruneTo))
				s.Require().Equal(pruned, s.contents(restarted), "resumed after flush %d", i)
			}
		})
	}
}

func TestAsyncPruning(t *testing.T) {
	db, err := dbm.NewDB("test", "goleveldb", t.TempDir())
	require.NoError(t, err)
	defer db.Close()

	tree := NewMutableTree(db, 0, false, NewNopLogger(), AsyncPruningOption(true), FlushThresholdOption(1000))

	toVersion := 10000
	keyCount := 10
	pruneInterval := int64(100)
	keepRecent := int64(300)
	for i := 0; i < toVersion; i++ {
		for j := 0; j < keyCount; j++ {
			_, err := tree.Set([]byte(fmt.Sprintf("key-%d-%d", i, j)), []byte(fmt.Sprintf("value-%d-%d", i, j)))
			require.NoError(t, err)
		}

		tree.SetCommitting()
		_, v, err := tree.SaveVersion()
		require.NoError(t, err)
		tree.UnsetCommitting()

		if v%pruneInterval == 0 && v > keepRecent {
			ti := time.Now()
			require.NoError(t, tree.DeleteVersionsTo(v-keepRecent))
			t.Logf("Pruning %d versions took %v\n", keepRecent, time.Since(ti))
		}
	}

	// wait for async pruning to finish
	for i := 0; i < 100; i++ {
		tree.SetCommitting()
		_, _, err := tree.SaveVersion()
		require.NoError(t, err)
		tree.UnsetCommitting()

		firstVersion, err := tree.ndb.getFirstVersion()
		require.NoError(t, err)
		t.Logf("Iteration: %d First version: %d\n", i, firstVersion)
		if firstVersion == int64(toVersion)-keepRecent+1 {
			break
		}
		// simulate the consensus process
		time.Sleep(500 * time.Millisecond)
	}

	// Reload the tree
	tree = NewMutableTree(db, 0, false, NewNopLogger())
	_, err = tree.LoadVersion(int64(toVersion) - keepRecent)
	require.Error(t, err)
	versions := tree.AvailableVersions()
	require.Equal(t, versions[0], toVersion-int(keepRecent)+1)
	for _, v := range versions {
		_, err := tree.LoadVersion(int64(v))
		require.NoError(t, err)
	}
}
