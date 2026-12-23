package cache

func NewShardedWithShards(maxElementCount, shards int) Cache {
	return newSharded(maxElementCount, shards)
}
