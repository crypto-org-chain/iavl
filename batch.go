package iavl

import (
	"fmt"
	"sync"

	dbm "github.com/cosmos/iavl/db"
)

// BatchWithFlusher is a wrapper
// around batch that flushes batch's data to disk
// as soon as the configurable limit is reached.
type BatchWithFlusher struct {
	mtx   sync.Mutex
	db    dbm.DB    // This is only used to create new batch
	batch dbm.Batch // Batched writing buffer.

	flushThreshold int // The threshold to flush the batch to disk.
}

var _ dbm.Batch = (*BatchWithFlusher)(nil)

// NewBatchWithFlusher returns new BatchWithFlusher wrapping the passed in batch
func NewBatchWithFlusher(db dbm.DB, flushThreshold int) *BatchWithFlusher {
	return &BatchWithFlusher{
		db:             db,
		batch:          db.NewBatchWithSize(flushThreshold),
		flushThreshold: flushThreshold,
	}
}

// batchOp needs a non-nil value unless isDelete is set.
type batchOp struct {
	key      []byte
	value    []byte
	isDelete bool
}

func deleteOp(key []byte) batchOp {
	return batchOp{key: key, isDelete: true}
}

// flushIfExceeding flushes the batch if adding size bytes takes it over flushThreshold. The caller must hold mtx.
func (b *BatchWithFlusher) flushIfExceeding(size int) error {
	currentSize, err := b.batch.GetByteSize()
	if err != nil {
		return err
	}
	// for some batch implementation, when adding a key / value,
	// the batch size could gain more than the total size of key and value,
	// https://github.com/syndtr/goleveldb/blob/64ee5596c38af10edb6d93e1327b3ed1739747c7/leveldb/batch.go#L98
	// we add 100 here just to over-account for that overhead.
	if currentSize+size+100 <= b.flushThreshold {
		return nil
	}
	return b.flush(dbm.Batch.Write)
}

// flush replaces the batch once write has written it. The caller must hold mtx.
func (b *BatchWithFlusher) flush(write func(dbm.Batch) error) error {
	if err := write(b.batch); err != nil {
		return err
	}
	if err := b.batch.Close(); err != nil {
		return err
	}
	b.batch = b.db.NewBatchWithSize(b.flushThreshold)
	return nil
}

// Set sets value at the given key to the db.
// If the set causes the underlying batch size to exceed flushThreshold,
// the batch is flushed to disk, cleared, and a new one is created with buffer pre-allocated to threshold.
// The addition entry is then added to the batch.
func (b *BatchWithFlusher) Set(key, value []byte) error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	if err := b.flushIfExceeding(len(key) + len(value)); err != nil {
		return err
	}
	return b.batch.Set(key, value)
}

// Delete delete value at the given key to the db.
// If the deletion causes the underlying batch size to exceed batchSizeFlushThreshold,
// the batch is flushed to disk, cleared, and a new one is created with buffer pre-allocated to threshold.
// The deletion entry is then added to the batch.
func (b *BatchWithFlusher) Delete(key []byte) error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	if err := b.flushIfExceeding(len(key)); err != nil {
		return err
	}
	return b.batch.Delete(key)
}

// apply adds ops in order without a flush between them, even if they take the batch over flushThreshold.
func (b *BatchWithFlusher) apply(ops ...batchOp) error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	size := 0
	for _, op := range ops {
		if !op.isDelete && op.value == nil {
			return fmt.Errorf("nil value for key %x", op.key)
		}
		size += len(op.key) + len(op.value)
	}
	if err := b.flushIfExceeding(size); err != nil {
		return err
	}
	for _, op := range ops {
		var err error
		if op.isDelete {
			err = b.batch.Delete(op.key)
		} else {
			err = b.batch.Set(op.key, op.value)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (b *BatchWithFlusher) Write() error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	return b.flush(dbm.Batch.Write)
}

func (b *BatchWithFlusher) WriteSync() error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	return b.flush(dbm.Batch.WriteSync)
}

func (b *BatchWithFlusher) Close() error {
	b.mtx.Lock()
	defer b.mtx.Unlock()

	return b.batch.Close()
}

func (b *BatchWithFlusher) GetByteSize() (int, error) {
	return b.batch.GetByteSize()
}
