package iavl

import (
	"fmt"
	"maps"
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

func (s *PruneTestSuite) restore(db dbm.DB, contents map[string]string) {
	batch := db.NewBatch()
	defer batch.Close()
	for key, value := range contents {
		s.Require().NoError(batch.Set([]byte(key), []byte(value)))
	}
	s.Require().NoError(batch.Write())
}

func (s *PruneTestSuite) loadLegacy(versions int, options ...Option) {
	dir, err := createLegacyTree(s.T(), "legacy", versions)
	s.Require().NoError(err)
	legacy, err := dbm.NewDB("test", dbType, dir)
	s.Require().NoError(err)
	defer legacy.Close()

	db := s.tree.ndb.db
	s.restore(db, s.contents(legacy))
	s.newTree(db, 100, options...)
}

// treeKeys returns the keys the versions need. A root (v, 1) with v <= prunedTo must have moved to (v, 0).
func (s *PruneTestSuite) treeKeys(ndb *nodeDB, prunedTo int64, versions ...int64) map[string]struct{} {
	keys := make(map[string]struct{})
	for _, version := range versions {
		keys[string(ndb.nodeKey(GetRootKey(version)))] = struct{}{}
		rootKey, err := ndb.GetRoot(version)
		s.Require().NoError(err)
		itr, err := NewNodeIterator(rootKey, ndb)
		s.Require().NoError(err)
		for ; itr.Valid(); itr.Next(false) {
			node := itr.GetNode()
			if node.isLegacy {
				keys[string(ndb.legacyNodeKey(node.hash))] = struct{}{}
				continue
			}
			key := *node.nodeKey
			if key.nonce == 1 && key.version <= prunedTo {
				key.nonce = 0
			}
			keys[string(ndb.nodeKey(key.GetKey()))] = struct{}{}
		}
		s.Require().NoError(itr.Error())
	}
	return keys
}

func (s *PruneTestSuite) TestInterruptedPrune() {
	testCases := []struct {
		name     string
		malleate func()
		keep     int64
		// A rollback leaves legacy nodes of versions that were deleted before it, and no prune finds them.
		rollbackLeftovers bool
	}{
		{
			name: "root referenced by the latest version",
			malleate: func() {
				s.save("a")
				s.save()
			},
			keep: 1,
		},
		{
			name: "root referenced by several versions",
			malleate: func() {
				s.save("a", "b", "c")
				s.save()
				s.save()
				s.save()
			},
			keep: 2,
		},
		{
			name: "referenced root orphaned later in the same prune",
			malleate: func() {
				s.save("a")
				s.save()
				s.save("a")
				s.save()
			},
			keep: 1,
		},
		{
			name: "several nodes orphaned by every version",
			malleate: func() {
				s.save("a", "b", "c", "d", "e", "f", "g", "h")
				s.save("a", "h")
				s.save("d")
				s.save()
				s.save("a", "e")
			},
			keep: 1,
		},
		{
			name: "legacy versions",
			malleate: func() {
				s.loadLegacy(3, FlushThresholdOption(1))
				s.save("a", "b")
				s.save("a")
				s.save("b")
			},
			keep: 1,
		},
		{
			name: "legacy versions rolled back",
			malleate: func() {
				s.loadLegacy(12)
				legacy := s.tree.AvailableVersions()
				target := int64(legacy[len(legacy)/2-1])
				s.Require().NoError(s.tree.LoadVersionForOverwriting(target))

				neededOrphans := 0
				s.Require().NoError(s.tree.ndb.traversePrefix(legacyOrphanKeyFormat.Key(), func(key, _ []byte) error {
					var from, to int64
					legacyOrphanKeyFormat.Scan(key, &to, &from)
					if from <= target && target <= to {
						neededOrphans++
					}
					return nil
				}))
				s.Require().NotZero(neededOrphans, "the target must need nodes that a rolled back version orphaned")

				s.newTree(s.tree.ndb.db, 100, FlushThresholdOption(1))
				s.save("a", "b")
				s.save("a")
				s.save("b")
			},
			keep:              1,
			rollbackLeftovers: true,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			// MemDB iterators block the flushes of a legacy prune.
			goleveldb, err := dbm.NewDB("test", dbType, s.T().TempDir())
			s.Require().NoError(err)
			db := &flushHookDB{DB: goleveldb, onFlush: func() {}}
			defer db.Close()
			// A threshold of 1 flushes before every group of writes, so each flush is a point where a crash can stop the prune.
			s.newTree(db, 100, FlushThresholdOption(1))
			tc.malleate()
			latest, hash := s.tree.Version(), s.tree.Hash()
			pruneTo := latest - tc.keep

			var crashed []map[string]string
			db.onFlush = func() { crashed = append(crashed, s.contents(db)) }
			s.Require().NoError(s.tree.DeleteVersionsTo(pruneTo))
			pruned := s.contents(db)
			s.Require().Greater(len(crashed), 1, "the prune must flush partway")

			var kept []int64
			for version := pruneTo + 1; version <= latest; version++ {
				kept = append(kept, version)
			}
			needed := s.treeKeys(NewMutableTree(db, 0, true, NewNopLogger()).ndb, pruneTo, kept...)
			left := make(map[string]struct{})
			for key := range pruned {
				if key[0] != fastKeyFormat.Prefix()[0] && key[0] != metadataKeyFormat.Prefix()[0] {
					left[key] = struct{}{}
				}
			}
			if tc.rollbackLeftovers {
				maps.DeleteFunc(left, func(key string, _ struct{}) bool {
					_, ok := needed[key]
					return !ok && key[0] == legacyNodeKeyFormat.Prefix()[0]
				})
			}
			s.Require().Equal(needed, left)

			for i := range crashed {
				restarted := dbm.NewMemDB()
				s.restore(restarted, crashed[i])

				s.tree = NewMutableTree(restarted, 0, true, NewNopLogger())
				_, err := s.tree.Load()
				s.Require().NoError(err, "after flush %d", i)
				legacyLatest, err := s.tree.ndb.getLegacyLatestVersion()
				s.Require().NoError(err)
				available := s.tree.AvailableVersions()
				for _, version := range kept {
					s.Require().Contains(available, int(version), "after flush %d", i)
				}
				for _, version := range available {
					// Legacy versions other than the latest lose their nodes before their roots.
					if int64(version) >= legacyLatest {
						s.treeKeys(s.tree.ndb, pruneTo, int64(version))
					}
				}
				s.Require().Equal(hash, s.tree.Hash())

				s.Require().NoError(s.tree.DeleteVersionsTo(pruneTo))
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
