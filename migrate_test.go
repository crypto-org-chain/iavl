package iavl

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	dbm "github.com/cosmos/iavl/db"
	iavlrand "github.com/cosmos/iavl/internal/rand"
)

const (
	dbType = "goleveldb"
)

func createLegacyTree(t *testing.T, dbDir string, version int) (string, error) {
	relateDir := path.Join(t.TempDir(), dbDir)
	if _, err := os.Stat(relateDir); err == nil {
		err := os.RemoveAll(relateDir)
		if err != nil {
			t.Errorf("%+v\n", err)
		}
	}

	cmd := exec.Command("sh", "-c", fmt.Sprintf("./cmd/legacydump/legacydump %s %s random %d %d", dbType, relateDir, version, version/2)) //nolint:gosec
	var out bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil || stderr.Len() > 0 {
		t.Log(fmt.Sprint(err) + ": " + stderr.String())
		if err == nil {
			err = fmt.Errorf("stderr: %s", stderr.String())
		}
	}
	t.Log("Result: " + out.String())

	return relateDir, err
}

func TestLazySet(t *testing.T) {
	legacyVersion := 1000
	dbDir := fmt.Sprintf("legacy-%s-%d", dbType, legacyVersion)
	relateDir, err := createLegacyTree(t, dbDir, legacyVersion)
	require.NoError(t, err)

	db, err := dbm.NewDB("test", dbType, relateDir)
	require.NoError(t, err)

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("DB close error: %v\n", err)
		}
		if err := os.RemoveAll(relateDir); err != nil {
			t.Errorf("%+v\n", err)
		}
	}()

	tree := NewMutableTree(db, 1000, false, NewNopLogger())

	// Load the latest legacy version
	_, err = tree.LoadVersion(int64(legacyVersion))
	require.NoError(t, err)

	// Commit new versions
	postVersions := 1000
	for i := 0; i < postVersions; i++ {
		leafCount := rand.Intn(50)
		for j := 0; j < leafCount; j++ {
			_, err = tree.Set([]byte(fmt.Sprintf("key-%d-%d", i, j)), []byte(fmt.Sprintf("value-%d-%d", i, j)))
			require.NoError(t, err)
		}
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)
	}

	tree = NewMutableTree(db, 1000, false, NewNopLogger())

	// Verify that the latest legacy version can still be loaded
	_, err = tree.LoadVersion(int64(legacyVersion))
	require.NoError(t, err)
}

func TestLegacyReferenceNode(t *testing.T) {
	legacyVersion := 20
	dbDir := fmt.Sprintf("./legacy-%s-%d", dbType, legacyVersion)
	relateDir, err := createLegacyTree(t, dbDir, legacyVersion)
	require.NoError(t, err)

	db, err := dbm.NewDB("test", dbType, relateDir)
	require.NoError(t, err)

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("DB close error: %v\n", err)
		}
		if err := os.RemoveAll(relateDir); err != nil {
			t.Errorf("%+v\n", err)
		}
	}()

	tree := NewMutableTree(db, 1000, false, NewNopLogger())

	// Load the latest legacy version
	_, err = tree.LoadVersion(int64(legacyVersion))
	require.NoError(t, err)
	legacyLatestVersion := tree.root.nodeKey.version
	legacyRoot := tree.saved.Load().last.root

	// Commit new versions without updates
	_, _, err = tree.SaveVersion()
	require.NoError(t, err)
	require.True(t, legacyRoot.isLegacy)
	require.NotSame(t, legacyRoot, tree.root)
	require.False(t, tree.root.isLegacy)
	_, version, err := tree.SaveVersion()
	require.NoError(t, err)

	// Load the previous version
	newTree := NewMutableTree(db, 1000, false, NewNopLogger())
	_, err = newTree.LoadVersion(version - 1)
	require.NoError(t, err)
	// Check if the reference node is refactored
	require.Equal(t, newTree.root.nodeKey.nonce, uint32(0))
	require.Equal(t, newTree.root.nodeKey.version, legacyLatestVersion)
}

func TestDeleteVersions(t *testing.T) {
	legacyVersion := 100
	dbDir := fmt.Sprintf("./legacy-%s-%d", dbType, legacyVersion)
	relateDir, err := createLegacyTree(t, dbDir, legacyVersion)
	require.NoError(t, err)

	db, err := dbm.NewDB("test", dbType, relateDir)
	require.NoError(t, err)

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("DB close error: %v\n", err)
		}
		if err := os.RemoveAll(relateDir); err != nil {
			t.Errorf("%+v\n", err)
		}
	}()

	tree := NewMutableTree(db, 1000, false, NewNopLogger())

	// Load the latest legacy version
	_, err = tree.LoadVersion(int64(legacyVersion))
	require.NoError(t, err)

	// Commit new versions
	postVersions := 100
	for i := 0; i < postVersions; i++ {
		leafCount := rand.Intn(10)
		for j := 0; j < leafCount; j++ {
			_, err = tree.Set([]byte(fmt.Sprintf("key-%d-%d", i, j)), []byte(fmt.Sprintf("value-%d-%d", i, j)))
			require.NoError(t, err)
		}
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)
	}

	// Check the available versions
	versions := tree.AvailableVersions()
	targetVersion := 0
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i] < legacyVersion {
			targetVersion = versions[i]
			break
		}
	}

	// Test LoadVersionForOverwriting for the legacy version
	err = tree.LoadVersionForOverwriting(int64(targetVersion))
	require.NoError(t, err)
	latestVersion, err := tree.ndb.getLatestVersion()
	require.NoError(t, err)
	require.Equal(t, int64(targetVersion), latestVersion)
	legacyLatestVersion, err := tree.ndb.getLegacyLatestVersion()
	require.NoError(t, err)
	require.Equal(t, int64(targetVersion), legacyLatestVersion)

	// Test DeleteVersionsTo for the legacy version
	for i := 0; i < postVersions; i++ {
		leafCount := rand.Intn(20)
		for j := 0; j < leafCount; j++ {
			_, err = tree.Set([]byte(fmt.Sprintf("key-%d-%d", i, j)), []byte(fmt.Sprintf("value-%d-%d", i, j)))
			require.NoError(t, err)
		}
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)
	}
	// Check if the legacy versions are deleted at once
	versions = tree.AvailableVersions()
	err = tree.DeleteVersionsTo(legacyLatestVersion - 1)
	require.NoError(t, err)
	pVersions := tree.AvailableVersions()
	require.Equal(t, len(versions), len(pVersions))
	toVersion := legacyLatestVersion + int64(postVersions)/2
	err = tree.DeleteVersionsTo(toVersion)
	require.NoError(t, err)
	pVersions = tree.AvailableVersions()
	require.Equal(t, postVersions/2, len(pVersions))
}

type LegacyRollbackTestSuite struct {
	suite.Suite
}

func TestLegacyRollbackTestSuite(t *testing.T) {
	suite.Run(t, new(LegacyRollbackTestSuite))
}

func (s *LegacyRollbackTestSuite) load(db dbm.DB, options ...Option) *MutableTree {
	tree := NewMutableTree(db, 0, false, NewNopLogger(), options...)
	_, err := tree.Load()
	s.Require().NoError(err)
	return tree
}

func (s *LegacyRollbackTestSuite) write(db dbm.DB, contents map[string]string) {
	batch := db.NewBatch()
	defer batch.Close()
	for key, value := range contents {
		s.Require().NoError(batch.Set([]byte(key), []byte(value)))
	}
	s.Require().NoError(batch.Write())
}

func (s *LegacyRollbackTestSuite) requireOnlyNodesOf(ndb *nodeDB, versions []int) {
	contentOf := func(node *Node) string { return fmt.Sprintf("%x=%x", node.key, node.value) }
	expected := make(map[string]string)
	for _, version := range versions {
		rootKey, err := ndb.GetRoot(int64(version))
		s.Require().NoError(err)
		itr, err := NewNodeIterator(rootKey, ndb)
		s.Require().NoError(err)
		for ; itr.Valid(); itr.Next(false) {
			expected[string(itr.GetNode().GetKey())] = contentOf(itr.GetNode())
		}
		s.Require().NoError(itr.Error())
	}

	legacyNodes, err := ndb.legacyNodes()
	s.Require().NoError(err)
	nodes, err := ndb.nodes()
	s.Require().NoError(err)
	stored := make(map[string]string)
	for _, node := range append(legacyNodes, nodes...) {
		stored[string(node.GetKey())] = contentOf(node)
	}
	s.Require().Equal(expected, stored)
}

func (s *LegacyRollbackTestSuite) TestInterruptedRollback() {
	const legacyVersion = 12
	nextLegacyRoot := string(legacyRootKeyFormat.Key(int64(legacyVersion + 1)))

	saveVersions := func(tree *MutableTree, keys ...string) {
		for _, key := range keys {
			_, err := tree.Set([]byte(key), []byte(key))
			s.Require().NoError(err)
			_, _, err = tree.SaveVersion()
			s.Require().NoError(err)
		}
		_, _, err := tree.SaveVersion() // a version without changes
		s.Require().NoError(err)
	}
	middle := func(versions []int) int { return versions[len(versions)/3] }
	countLegacyRoots := func(contents map[string]string) (count int) {
		for key := range contents {
			if strings.HasPrefix(key, string(legacyRootKeyFormat.Key())) {
				count++
			}
		}
		return count
	}

	testCases := []struct {
		name string
		// malleate adds versions after legacyVersion, whose root is given.
		malleate func(db dbm.DB, root []byte)
		target   func(versions []int) int
	}{
		{
			name:     "legacy versions",
			malleate: func(dbm.DB, []byte) {},
			target:   middle,
		},
		{
			name: "empty legacy version",
			malleate: func(db dbm.DB, _ []byte) {
				s.write(db, map[string]string{nextLegacyRoot: ""})
			},
			target: middle,
		},
		{
			name: "new versions on a legacy root",
			malleate: func(db dbm.DB, _ []byte) {
				tree := s.load(db)
				saveVersions(tree)
				saveVersions(tree, "a", "b")
			},
			target: middle,
		},
		{
			name: "to the latest legacy version, unchanged since an older one",
			malleate: func(db dbm.DB, root []byte) {
				s.write(db, map[string]string{nextLegacyRoot: string(root)})
				tree := s.load(db)
				saveVersions(tree)
				saveVersions(tree, "a", "b")
			},
			target: func([]int) int { return legacyVersion + 1 },
		},
		{
			name: "to a new version, with legacy versions left",
			malleate: func(db dbm.DB, _ []byte) {
				tree := s.load(db)
				saveVersions(tree)
				saveVersions(tree, "a", "b", "c", "d", "e", "f")
			},
			target: func([]int) int { return legacyVersion + 3 },
		},
		{
			name: "to a new version, with the older ones pruned",
			malleate: func(db dbm.DB, _ []byte) {
				tree := s.load(db)
				saveVersions(tree, "a", "b")
				saveVersions(tree)
				saveVersions(tree, "c", "d", "e", "f", "g", "h", "i", "j", "k", "l")
				// the first version left refers to the root of a pruned one
				s.Require().NoError(tree.DeleteVersionsTo(legacyVersion + 3))
			},
			target: func([]int) int { return legacyVersion + 5 },
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			dir, err := createLegacyTree(s.T(), "legacy", legacyVersion)
			s.Require().NoError(err)
			goleveldb, err := dbm.NewDB("test", dbType, dir)
			s.Require().NoError(err)
			db := &flushHookDB{DB: goleveldb, onFlush: func() {}}
			defer db.Close()

			root, err := db.Get(legacyRootKeyFormat.Key(int64(legacyVersion)))
			s.Require().NoError(err)
			tc.malleate(db, root)

			// A threshold of 1 flushes before every write, so each flush is a point where a crash can stop the rollback.
			tree := s.load(db, FlushThresholdOption(1))
			versions := tree.AvailableVersions()
			s.T().Logf("versions: %v", versions) // legacydump drops random ones
			target := tc.target(versions)
			kept := versions[:slices.Index(versions, target)+1]
			contentsOf := make(map[int64]map[string]string)
			for _, version := range versions {
				immutable, err := tree.GetImmutable(int64(version))
				s.Require().NoError(err)
				contentsOf[int64(version)], err = iteratorContent(immutable.Iterator(nil, nil, true))
				s.Require().NoError(err)
			}

			var stopped []map[string]string
			db.onFlush = func() {
				contents, err := iteratorContent(db.Iterator(nil, nil))
				s.Require().NoError(err)
				stopped = append(stopped, contents)
			}
			s.Require().NoError(tree.LoadVersionForOverwriting(int64(target)))
			s.Require().Greater(len(stopped), 1, "the rollback must flush partway")
			db.onFlush = func() {}
			rolledBack, err := iteratorContent(db.Iterator(nil, nil))
			s.Require().NoError(err)

			tree = s.load(db)
			s.Require().Equal(int64(target), tree.Version())
			s.Require().Equal(kept, tree.AvailableVersions())
			s.requireOnlyNodesOf(tree.ndb, kept)

			legacyRoots := len(versions)
			for i := range stopped {
				restarted := reusedBufferDB{dbm.NewMemDB()}
				s.write(restarted, stopped[i])

				tree := NewMutableTree(restarted, 0, false, NewNopLogger())
				// The first stop after a root is deleted has exactly the nodes of the remaining versions.
				if roots := countLegacyRoots(stopped[i]); roots < legacyRoots {
					legacyRoots = roots
					s.requireOnlyNodesOf(tree.ndb, tree.AvailableVersions())
				}

				// The fast storage upgrade fails a plain load when the latest version is half deleted. A load must not read it wrong.
				loaded := dbm.NewMemDB()
				s.write(loaded, stopped[i])
				loadedTree := NewMutableTree(loaded, 0, false, NewNopLogger())
				if version, err := loadedTree.Load(); err == nil {
					contents, err := iteratorContent(loadedTree.Iterator(nil, nil, true))
					s.Require().NoError(err)
					s.Require().Equal(contentsOf[version], contents, "loaded after flush %d", i)
				}

				s.Require().NoError(tree.LoadVersionForOverwriting(int64(target)), "stopped after flush %d", i)
				resumed, err := iteratorContent(restarted.Iterator(nil, nil))
				s.Require().NoError(err)
				s.Require().Equal(rolledBack, resumed, "stopped after flush %d", i)
			}

			saveVersions(tree, "a", "b")
			s.Require().NoError(tree.DeleteVersionsTo(tree.Version() - 1))
			s.requireOnlyNodesOf(tree.ndb, []int{int(tree.Version())})
		})
	}
}

func TestPruning(t *testing.T) {
	legacyVersion := 100
	dbDir := fmt.Sprintf("./legacy-%s-%d", dbType, legacyVersion)
	relateDir, err := createLegacyTree(t, dbDir, legacyVersion)
	require.NoError(t, err)

	db, err := dbm.NewDB("test", dbType, relateDir)
	require.NoError(t, err)

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("DB close error: %v\n", err)
		}
		if err := os.RemoveAll(relateDir); err != nil {
			t.Errorf("%+v\n", err)
		}
	}()

	// Load the latest version
	tree := NewMutableTree(db, 1000, false, NewNopLogger())
	_, err = tree.Load()
	require.NoError(t, err)

	// Save 10 versions without updates
	for i := 0; i < 10; i++ {
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)
	}

	// Save 990 versions
	leavesCount := 10
	toVersion := int64(990)
	pruningInterval := int64(20)
	for i := int64(0); i < toVersion; i++ {
		for j := 0; j < leavesCount; j++ {
			_, err := tree.Set([]byte(fmt.Sprintf("key%d", j)), []byte(fmt.Sprintf("value%d", j)))
			require.NoError(t, err)
		}
		_, v, err := tree.SaveVersion()
		require.NoError(t, err)
		if v%pruningInterval == 0 {
			err = tree.DeleteVersionsTo(v - pruningInterval/2)
			require.NoError(t, err)
		}
	}

	// Reload the tree
	tree = NewMutableTree(db, 0, false, NewNopLogger())
	versions := tree.AvailableVersions()
	require.Equal(t, versions[0], int(toVersion)+legacyVersion+1)
	for _, v := range versions {
		_, err := tree.LoadVersion(int64(v))
		require.NoError(t, err)
	}
	// Check if the legacy nodes are pruned
	_, err = tree.Load()
	require.NoError(t, err)
	itr, err := NewNodeIterator(tree.root.GetKey(), tree.ndb)
	require.NoError(t, err)
	legacyNodes := make(map[string]*Node)
	for ; itr.Valid(); itr.Next(false) {
		node := itr.GetNode()
		if node.nodeKey.nonce == 0 {
			legacyNodes[string(node.hash)] = node
		}
	}

	lNodes, err := tree.ndb.legacyNodes()
	require.NoError(t, err)
	require.Len(t, lNodes, len(legacyNodes))
	for _, node := range lNodes {
		_, ok := legacyNodes[string(node.hash)]
		require.True(t, ok)
	}
}

func TestRandomSet(t *testing.T) {
	legacyVersion := 50
	dbDir := fmt.Sprintf("./legacy-%s-%d", dbType, legacyVersion)
	relateDir, err := createLegacyTree(t, dbDir, legacyVersion)
	require.NoError(t, err)

	db, err := dbm.NewDB("test", dbType, relateDir)
	require.NoError(t, err)

	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("DB close error: %v\n", err)
		}
		if err := os.RemoveAll(relateDir); err != nil {
			t.Errorf("%+v\n", err)
		}
	}()

	tree := NewMutableTree(db, 10000, false, NewNopLogger())

	// Load the latest legacy version
	_, err = tree.LoadVersion(int64(legacyVersion))
	require.NoError(t, err)

	// Commit new versions
	postVersions := 1000
	emptyVersions := 10
	for i := 0; i < emptyVersions; i++ {
		_, _, err := tree.SaveVersion()
		require.NoError(t, err)
	}
	for i := 0; i < postVersions-emptyVersions; i++ {
		leafCount := rand.Intn(50)
		for j := 0; j < leafCount; j++ {
			key := iavlrand.RandBytes(10)
			value := iavlrand.RandBytes(10)
			_, err = tree.Set(key, value)
			require.NoError(t, err)
		}
		_, _, err = tree.SaveVersion()
		require.NoError(t, err)
	}

	err = tree.DeleteVersionsTo(int64(legacyVersion + postVersions - 1))
	require.NoError(t, err)
}
