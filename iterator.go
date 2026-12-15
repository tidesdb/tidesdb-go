// Package tidesdb_go
// Copyright (C) TidesDB
//
// Original Author: Alex Gaetano Padula
//
// Licensed under the Mozilla Public License, v. 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.mozilla.org/en-US/MPL/2.0/
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package tidesdb_go

/*
#include <tidesdb/db.h>
*/
import "C"

// Iterator is a bidirectional cursor over a column family at a transaction's
// snapshot. Positioning calls succeed when they run off either end; check Valid to
// see whether the iterator is on an entry. Any call may return ErrLocked, which
// means the position did not move and the call should be retried. Free the
// iterator before committing its transaction; at repeatable read and serializable
// that is also what records the scanned range for conflict detection. Freeing or
// resetting the transaction detaches the iterator, after which Valid reports false
// and Free is all that is left to do with it.
type Iterator struct {
	iter *C.tidesdb_iter_t
}

// NewIterator creates an iterator over a whole column family within a transaction.
func (txn *Transaction) NewIterator(cf *ColumnFamily) (*Iterator, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return nil, errInvalid("failed to create iterator")
	}
	var iter *C.tidesdb_iter_t
	result := C.tidesdb_iter_new(t, cf.cf, &iter)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to create iterator")
	}
	return &Iterator{iter: iter}, nil
}

// NewRangeIterator creates an iterator that only opens the sstables whose key range
// meets [lower, upper], which is much cheaper than NewIterator for a narrow scan of a
// large family. The range is a promise, not a fence. Results are defined only inside
// it, and seeking or stepping past either end may report a key that exists as
// absent, so seek inside the range and stop at the bound yourself. Both bounds must
// be non-empty.
func (txn *Transaction) NewRangeIterator(cf *ColumnFamily, lower, upper []byte) (*Iterator, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return nil, errInvalid("failed to create range iterator")
	}
	var iter *C.tidesdb_iter_t
	result := C.tidesdb_iter_new_range(t, cf.cf, bytesPtr(lower), C.size_t(len(lower)),
		bytesPtr(upper), C.size_t(len(upper)), &iter)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to create range iterator")
	}
	return &Iterator{iter: iter}, nil
}

// checkPosition reports a positioning result. ErrNotFound only means the iterator
// ran off the end, which Valid reports.
func checkPosition(result C.int, context string) error {
	if result == C.TDB_ERR_NOT_FOUND {
		return nil
	}
	return errorFromCode(result, context)
}

// SeekToFirst positions the iterator at the first key.
func (iter *Iterator) SeekToFirst() error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to seek to first")
	}
	return checkPosition(C.tidesdb_iter_seek_to_first(iter.iter), "failed to seek to first")
}

// SeekToLast positions the iterator at the last key.
func (iter *Iterator) SeekToLast() error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to seek to last")
	}
	return checkPosition(C.tidesdb_iter_seek_to_last(iter.iter), "failed to seek to last")
}

// Seek positions the iterator at the first key >= target key.
func (iter *Iterator) Seek(key []byte) error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to seek")
	}
	return checkPosition(C.tidesdb_iter_seek(iter.iter, bytesPtr(key), C.size_t(len(key))), "failed to seek")
}

// SeekForPrev positions the iterator at the last key <= target key.
func (iter *Iterator) SeekForPrev(key []byte) error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to seek for prev")
	}
	return checkPosition(C.tidesdb_iter_seek_for_prev(iter.iter, bytesPtr(key), C.size_t(len(key))), "failed to seek for prev")
}

// Valid returns true if the iterator is positioned at a valid entry.
func (iter *Iterator) Valid() bool {
	if iter == nil || iter.iter == nil {
		return false
	}
	return C.tidesdb_iter_valid(iter.iter) != 0
}

// Next moves the iterator to the next entry.
func (iter *Iterator) Next() error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to move to next")
	}
	return checkPosition(C.tidesdb_iter_next(iter.iter), "failed to move to next")
}

// Prev moves the iterator to the previous entry.
func (iter *Iterator) Prev() error {
	if iter == nil || iter.iter == nil {
		return errInvalid("failed to move to prev")
	}
	return checkPosition(C.tidesdb_iter_prev(iter.iter), "failed to move to prev")
}

// Key retrieves the current key from the iterator. It returns ErrNotFound when the
// iterator is not on an entry.
func (iter *Iterator) Key() ([]byte, error) {
	if iter == nil || iter.iter == nil {
		return nil, errInvalid("failed to get key")
	}
	var cKey *C.uint8_t
	var cKeySize C.size_t

	result := C.tidesdb_iter_key(iter.iter, &cKey, &cKeySize)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get key")
	}
	return takeBytes(cKey, cKeySize), nil
}

// Value retrieves the current value from the iterator. It returns ErrNotFound when
// the iterator is not on an entry.
func (iter *Iterator) Value() ([]byte, error) {
	if iter == nil || iter.iter == nil {
		return nil, errInvalid("failed to get value")
	}
	var cValue *C.uint8_t
	var cValueSize C.size_t

	result := C.tidesdb_iter_value(iter.iter, &cValue, &cValueSize)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get value")
	}
	return takeBytes(cValue, cValueSize), nil
}

// KeyValue retrieves both the current key and value from the iterator in a single call.
// This is more efficient than calling Key() and Value() separately.
func (iter *Iterator) KeyValue() ([]byte, []byte, error) {
	if iter == nil || iter.iter == nil {
		return nil, nil, errInvalid("failed to get key-value")
	}
	var cKey *C.uint8_t
	var cKeySize C.size_t
	var cValue *C.uint8_t
	var cValueSize C.size_t

	result := C.tidesdb_iter_key_value(iter.iter, &cKey, &cKeySize, &cValue, &cValueSize)
	if result != C.TDB_SUCCESS {
		return nil, nil, errorFromCode(result, "failed to get key-value")
	}
	return takeBytes(cKey, cKeySize), takeBytes(cValue, cValueSize), nil
}

// TTL returns the current entry's expiry as an absolute Unix timestamp in seconds,
// or NoExpiry when it never expires, without another lookup.
func (iter *Iterator) TTL() (int64, error) {
	if iter == nil || iter.iter == nil {
		return 0, errInvalid("failed to get ttl")
	}
	var ttl C.time_t
	result := C.tidesdb_iter_ttl(iter.iter, &ttl)
	if result != C.TDB_SUCCESS {
		return 0, errorFromCode(result, "failed to get ttl")
	}
	return int64(ttl), nil
}

// Free frees the iterator resources.
func (iter *Iterator) Free() {
	if iter != nil && iter.iter != nil {
		C.tidesdb_iter_free(iter.iter)
		iter.iter = nil
	}
}
