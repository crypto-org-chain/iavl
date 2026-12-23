package iavl

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"

	dbm "github.com/cosmos/iavl/db"
)

const (
	perfInitSize  = 100_000
	perfBlockSize = 1_000
	perfKeyLen    = 32
	perfValueLen  = 100
	perfKeep      = 20
)

func perfKey(r *rand.Rand) []byte {
	k := make([]byte, perfKeyLen)
	r.Read(k)
	return k
}

func perfValue(r *rand.Rand, i int) []byte {
	v := make([]byte, perfValueLen)
	r.Read(v)
	binary.BigEndian.PutUint64(v, uint64(i)) // nolint:gosec // i is a non-negative key index
	return v
}

func perfCommit(b *testing.B, tree *MutableTree) {
	_, v, err := tree.SaveVersion()
	if err != nil {
		b.Fatal(err)
	}
	if v > perfKeep {
		if err := tree.DeleteVersionsTo(v - perfKeep); err != nil {
			b.Fatal(err)
		}
	}
}

func perfTree(b *testing.B, db dbm.DB, cacheSize int) (*MutableTree, [][]byte, *rand.Rand) {
	b.Helper()
	r := rand.New(rand.NewSource(42))
	tree := NewMutableTree(db, cacheSize, false, NewNopLogger())
	keys := make([][]byte, perfInitSize)
	for i := range keys {
		keys[i] = perfKey(r)
		if _, err := tree.Set(keys[i], perfValue(r, i)); err != nil {
			b.Fatal(err)
		}
		if (i+1)%10_000 == 0 {
			perfCommit(b, tree)
		}
	}
	perfCommit(b, tree)
	return tree, keys, r
}

func BenchmarkTreeWorkload(b *testing.B) {
	for _, cacheSize := range []int{10_000, 1_000_000} {
		db := dbm.NewMemDB()
		tree, keys, r := perfTree(b, db, cacheSize)
		prefix := fmt.Sprintf("cache=%d", cacheSize)

		b.Run(prefix+"/get-fast-hit", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := tree.Get(keys[r.Intn(len(keys))]); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(prefix+"/get-tree-hit", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := tree.GetWithIndex(keys[r.Intn(len(keys))]); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(prefix+"/get-tree-parallel", func(b *testing.B) {
			b.ReportAllocs()
			var seed atomic.Int64
			b.RunParallel(func(pb *testing.PB) {
				pr := rand.New(rand.NewSource(seed.Add(1)))
				for pb.Next() {
					if _, _, err := tree.GetWithIndex(keys[pr.Intn(len(keys))]); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
		b.Run(prefix+"/get-tree-miss", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, err := tree.GetWithIndex(perfKey(r)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(prefix+"/iterate-tree", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				itr := NewIterator(nil, nil, true, tree.ImmutableTree)
				n := 0
				for ; itr.Valid(); itr.Next() {
					n++
				}
				if n != perfInitSize {
					b.Fatalf("iterated %d keys", n)
				}
			}
		})
		b.Run(prefix+"/block", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				for j := 0; j < perfBlockSize; j++ {
					key := keys[r.Intn(len(keys))]
					if j%2 == 1 {
						key = perfKey(r)
					}
					if _, err := tree.Get(key); err != nil {
						b.Fatal(err)
					}
					if _, err := tree.Set(key, perfValue(r, j)); err != nil {
						b.Fatal(err)
					}
				}
				perfCommit(b, tree)
			}
		})
	}
}

func BenchmarkTreeLoadCold(b *testing.B) {
	db := dbm.NewMemDB()
	_, keys, r := perfTree(b, db, 1_000_000)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		tree := NewMutableTree(db, 0, true, NewNopLogger())
		if _, err := tree.Load(); err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 1_000; j++ {
			if _, _, err := tree.GetWithIndex(keys[r.Intn(len(keys))]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkWorkingHashNewLeaves(b *testing.B) {
	r := rand.New(rand.NewSource(42))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tree := NewMutableTree(dbm.NewMemDB(), 0, true, NewNopLogger())
		for j := 0; j < 20_000; j++ {
			if _, err := tree.Set(perfKey(r), perfValue(r, j)); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		tree.WorkingHash()
	}
}
