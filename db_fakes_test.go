package iavl

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	dbm "github.com/cosmos/iavl/db"
)

func dbContents(t *testing.T, db dbm.DB) map[string]string {
	t.Helper()
	contents, err := iteratorContent(db.Iterator(nil, nil))
	require.NoError(t, err)
	return contents
}

func writeContents(t *testing.T, db dbm.DB, contents map[string]string) {
	t.Helper()
	batch := db.NewBatch()
	defer batch.Close()
	for key, value := range contents {
		require.NoError(t, batch.Set([]byte(key), []byte(value)))
	}
	require.NoError(t, batch.Write())
}

// saveKeys saves one version that sets every key to value.
func saveKeys(t *testing.T, tree *MutableTree, value string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		_, err := tree.Set([]byte(key), []byte(value))
		require.NoError(t, err)
	}
	_, _, err := tree.SaveVersion()
	require.NoError(t, err)
}

var errWriteFailed = errors.New("write failed")

type failingWriteDB struct{ dbm.DB }

func (db failingWriteDB) NewBatchWithSize(size int) dbm.Batch {
	return failingWriteBatch{db.DB.NewBatchWithSize(size)}
}

type failingWriteBatch struct{ dbm.Batch }

func (failingWriteBatch) Write() error { return errWriteFailed }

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

// reusedBufferDB has iterators whose keys and values are only valid until the next Next or Close.
type reusedBufferDB struct{ dbm.DB }

func (db reusedBufferDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	itr, err := db.DB.Iterator(start, end)
	if err != nil {
		return nil, err
	}
	return &reusedBufferIterator{Iterator: itr}, nil
}

func (db reusedBufferDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	itr, err := db.DB.ReverseIterator(start, end)
	if err != nil {
		return nil, err
	}
	return &reusedBufferIterator{Iterator: itr}, nil
}

type reusedBufferIterator struct {
	dbm.Iterator
	lent [][]byte
}

func (itr *reusedBufferIterator) lend(bz []byte) []byte {
	bz = bytes.Clone(bz)
	itr.lent = append(itr.lent, bz)
	return bz
}

func (itr *reusedBufferIterator) reclaim() {
	for _, bz := range itr.lent {
		clear(bz)
	}
	itr.lent = nil
}

func (itr *reusedBufferIterator) Key() []byte   { return itr.lend(itr.Iterator.Key()) }
func (itr *reusedBufferIterator) Value() []byte { return itr.lend(itr.Iterator.Value()) }

func (itr *reusedBufferIterator) Next() {
	itr.reclaim()
	itr.Iterator.Next()
}

func (itr *reusedBufferIterator) Close() error {
	itr.reclaim()
	return itr.Iterator.Close()
}

var errFailedGet = errors.New("failed get")

// getFailDB fails the Get of failKey.
type getFailDB struct {
	dbm.DB
	failKey []byte
}

func (db *getFailDB) Get(key []byte) ([]byte, error) {
	if db.failKey != nil && bytes.Equal(key, db.failKey) {
		return nil, errFailedGet
	}
	return db.DB.Get(key)
}

var errFailedIterator = errors.New("iterator failed")

// failingIteratorDB has iterators that fail after their first item, for ranges that start with failPrefix.
type failingIteratorDB struct {
	dbm.DB
	failPrefix []byte
}

func (db *failingIteratorDB) Iterator(start, end []byte) (dbm.Iterator, error) {
	itr, err := db.DB.Iterator(start, end)
	if err != nil {
		return nil, err
	}
	return db.wrap(start, itr), nil
}

func (db *failingIteratorDB) ReverseIterator(start, end []byte) (dbm.Iterator, error) {
	itr, err := db.DB.ReverseIterator(start, end)
	if err != nil {
		return nil, err
	}
	return db.wrap(start, itr), nil
}

func (db *failingIteratorDB) wrap(start []byte, itr dbm.Iterator) dbm.Iterator {
	if db.failPrefix == nil || !bytes.HasPrefix(start, db.failPrefix) {
		return itr
	}
	return &failingIterator{Iterator: itr}
}

type failingIterator struct {
	dbm.Iterator
	err error
}

func (itr *failingIterator) Next()        { itr.err = errFailedIterator }
func (itr *failingIterator) Valid() bool  { return itr.err == nil && itr.Iterator.Valid() }
func (itr *failingIterator) Error() error { return itr.err }
