package iavl

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	dbm "github.com/cosmos/iavl/db"
)

func cleanupDBDir(dir, name string) {
	err := os.RemoveAll(filepath.Join(dir, name) + ".db")
	if err != nil {
		panic(err)
	}
}

var bytesArrayOfSize10KB = [10000]byte{}

func makeKey(n uint16) []byte {
	key := make([]byte, 2)
	binary.BigEndian.PutUint16(key, n)
	return key
}

func TestBatchWithFlusher(t *testing.T) {
	testedBackends := []string{
		"goleveldb",
	}

	for _, backend := range testedBackends {
		testBatchWithFlusher(t, backend)
	}
}

func testBatchWithFlusher(t *testing.T, backend string) {
	name := fmt.Sprintf("test_%x", randstr(12))
	dir := t.TempDir()
	db, err := dbm.NewDB(name, backend, dir)
	require.NoError(t, err)
	defer cleanupDBDir(dir, name)

	batchWithFlusher := NewBatchWithFlusher(db, DefaultOptions().FlushThreshold)

	// we'll try to to commit 10MBs (1000 * 10KBs each entries) of data into the db
	for keyNonce := uint16(0); keyNonce < 1000; keyNonce++ {
		// each value is 10 KBs of zero bytes
		key := makeKey(keyNonce)
		err := batchWithFlusher.Set(key, bytesArrayOfSize10KB[:])
		if err != nil {
			panic(err)
		}
	}
	require.NoError(t, batchWithFlusher.Write())

	itr, err := db.Iterator(nil, nil)
	require.NoError(t, err)

	var keyNonce uint16
	for itr.Valid() {
		expectedKey := makeKey(keyNonce)
		require.Equal(t, expectedKey, itr.Key())
		require.Equal(t, bytesArrayOfSize10KB[:], itr.Value())
		itr.Next()
		keyNonce++
	}
}

func TestBatchWithFlusherApply(t *testing.T) {
	db := dbm.NewMemDB()
	batch := NewBatchWithFlusher(db, 200)
	require.NoError(t, batch.Set([]byte("pending"), []byte("1")))

	ops := []batchOp{deleteOp([]byte("pending"))}
	for i := uint16(0); i < 100; i++ {
		ops = append(ops, batchOp{key: makeKey(i), value: []byte("value")})
	}
	require.NoError(t, batch.apply(ops...))

	pending, err := db.Get([]byte("pending"))
	require.NoError(t, err)
	require.Equal(t, []byte("1"), pending)
	for _, op := range ops[1:] {
		has, err := db.Has(op.key)
		require.NoError(t, err)
		require.False(t, has, "group must not be split")
	}

	require.NoError(t, batch.Write())
	for _, op := range ops {
		value, err := db.Get(op.key)
		require.NoError(t, err)
		require.Equal(t, op.value, value)
	}

	require.Error(t, batch.apply(deleteOp(ops[1].key), batchOp{key: ops[2].key}))
	require.NoError(t, batch.Write())
	for _, op := range ops[1:3] {
		has, err := db.Has(op.key)
		require.NoError(t, err)
		require.True(t, has, "a rejected group must not change the batch")
	}
}

var errWriteFailed = errors.New("write failed")

type failingWriteDB struct{ dbm.DB }

func (db failingWriteDB) NewBatchWithSize(size int) dbm.Batch {
	return failingWriteBatch{db.DB.NewBatchWithSize(size)}
}

type failingWriteBatch struct{ dbm.Batch }

func (failingWriteBatch) Write() error { return errWriteFailed }

func TestBatchWithFlusherFailedFlush(t *testing.T) {
	batch := NewBatchWithFlusher(failingWriteDB{dbm.NewMemDB()}, 1)

	require.ErrorIs(t, batch.Set([]byte("a"), []byte("1")), errWriteFailed)
	require.ErrorIs(t, batch.Delete([]byte("a")), errWriteFailed)
	require.ErrorIs(t, batch.apply(deleteOp([]byte("a"))), errWriteFailed)
	require.NoError(t, batch.Close())
}
