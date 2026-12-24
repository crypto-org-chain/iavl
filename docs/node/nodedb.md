# NodeDB

## Structure

The nodeDB is responsible for persisting nodes and fastNodes correctly in persistent storage.

### Saving Versions

It marshals and saves any new node that has been created under: `n|node.nodeKey.version|node.nodeKey.nonce`. For more details on how the node gets marshaled, see [node documentation](./node.md). The root of each version is saved under `n|version|1`.

(For more details on key formats see the [keyformat docs](./key_format.md))

### Deleting Versions

When a version `v` is deleted, all nodes which removed in the current version will be safely deleted and uncached from the storage. `nodeDB` will keep the range of versions [`fromVersion`, `toVersion`]. There are two apis to delete versions:

#### DeleteVersionsFrom

Deletes the given version and every later one, for a rollback. It returns an error if one of those versions has active readers.

Nodes are deleted from the latest version down, so a crash partway leaves no gap in the versions. Repeating the rollback with the same version finishes it.

#### DeleteVersionsTo

Deletes the oldest versions up to the given version. It returns an error if one of those versions has active readers, or if it would delete the latest version. With the `AsyncPruning` option it only records the version and returns: a background goroutine deletes the versions, and logs and retries these errors.

Each version is deleted in one atomic batch write, so a crash leaves the remaining ones readable. Versions in the legacy format are the exception: they are deleted together, once the given version reaches the latest of them. The nodes to delete are the version's orphans: those the next version no longer uses.

##### Travesing Orphans

The traverseOrphans algorithm is shown below:

```golang
// traverseOrphans traverses orphans which removed by the updates of the version (n+1).
func (ndb *nodeDB) traverseOrphans(version int64, fn func(*Node) error) error {
	curKey, err := ndb.GetRoot(version + 1)
	if err != nil {
		return err
	}

	curIter, err := NewNodeIterator(curKey, ndb)
	if err != nil {
		return err
	}

	prevKey, err := ndb.GetRoot(version)
	if err != nil {
		return err
	}
	prevIter, err := NewNodeIterator(prevKey, ndb)
	if err != nil {
		return err
	}

	var orgNode *Node
	for prevIter.Valid() {
		for orgNode == nil && curIter.Valid() {
			node := curIter.GetNode()
			if node.nodeKey.version <= version {
				curIter.Next(true)
				orgNode = node
			} else {
				curIter.Next(false)
			}
		}
		pNode := prevIter.GetNode()

		if orgNode != nil && bytes.Equal(pNode.hash, orgNode.hash) {
			prevIter.Next(true)
			orgNode = nil
		} else {
			err = fn(pNode)
			if err != nil {
				return err
			}
			prevIter.Next(false)
		}
	}

	return nil
}
```
