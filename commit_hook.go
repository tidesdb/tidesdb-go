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
#include <stdint.h>
#include <tidesdb/db.h>
extern int set_commit_hook_bridge(tidesdb_t *db, tidesdb_column_family_t *cf, uintptr_t ctx);
*/
import "C"
import (
	"sync"
	"unsafe"
)

// CommitOp represents a single operation in a committed transaction batch.
//
// A put arrives with its key and value. A Delete or SingleDelete arrives with its
// key, a nil Value and a nil RangeEnd. A DeleteRange with an upper bound, and a
// DeletePrefix, arrive with the lower bound in Key and the exclusive upper bound in
// RangeEnd, so every key in [Key, RangeEnd) was deleted. A DeleteRange with no upper
// bound arrives like a point delete of its lower bound, because the library passes
// nothing that tells the two apart.
type CommitOp struct {
	Key      []byte // Key data, or the inclusive lower bound of a range delete (copied; safe to retain)
	Value    []byte // Value data (nil for every kind of delete; copied; safe to retain)
	RangeEnd []byte // Exclusive upper bound of a range or prefix delete, nil otherwise
	TTL      int64  // Absolute expiry as a Unix timestamp in seconds, NoExpiry when it never expires
	IsDelete bool   // true if this is a delete operation (point, range or prefix), false for put
}

// CommitHookFunc is the callback invoked synchronously after a transaction commits to a column family.
// ops contains the full batch of operations for that CF.
// commitSeq is a monotonic commit sequence number usable as a replication cursor.
// Return 0 on success, non-zero on failure (logged as warning by TidesDB).
// Commits on different goroutines may run the hook concurrently, so it must be safe
// for concurrent use, and calls can arrive out of commitSeq order.
type CommitHookFunc func(ops []CommitOp, commitSeq uint64) int

// commitHookEntry records which hook a column family has installed.
type commitHookEntry struct {
	db uintptr
	id uintptr
}

var (
	commitHookMu       sync.RWMutex
	commitHookNextID   uintptr = 1
	commitHookRegistry         = make(map[uintptr]CommitHookFunc)
	commitHookCFMap            = make(map[uintptr]commitHookEntry) // cf pointer -> installed hook
)

// SetCommitHook sets a commit hook callback for the column family.
// The hook fires synchronously on the committing goroutine once the commit is
// logged, applied and visible, for every Commit and CommitPrepared that touches the
// family. It is not a durability signal; under SyncNone or SyncInterval the
// write-ahead log may not be on disk yet. Hook failure is logged but does not roll
// back the commit. A panic in the hook is recovered and counts as a failure.
// Setting a new hook replaces any previously set hook for this column family.
// The hook belongs to the family, not the handle, and stays installed until it is
// replaced, cleared, the family is dropped or the database is closed.
// Pass nil to disable the hook (equivalent to ClearCommitHook).
func (cf *ColumnFamily) SetCommitHook(fn CommitHookFunc) error {
	if fn == nil {
		return cf.ClearCommitHook()
	}

	commitHookMu.Lock()
	id := commitHookNextID
	commitHookNextID++

	cfKey := uintptr(unsafe.Pointer(cf.cf))
	if old, ok := commitHookCFMap[cfKey]; ok {
		delete(commitHookRegistry, old.id)
	}

	commitHookRegistry[id] = fn
	commitHookCFMap[cfKey] = commitHookEntry{db: uintptr(unsafe.Pointer(cf.db)), id: id}
	commitHookMu.Unlock()

	result := C.set_commit_hook_bridge(cf.db, cf.cf, C.uintptr_t(id))
	if result != C.TDB_SUCCESS {
		forgetCommitHook(cf.cf)
	}
	return errorFromCode(result, "failed to set commit hook")
}

// ClearCommitHook removes the commit hook callback from the column family.
func (cf *ColumnFamily) ClearCommitHook() error {
	forgetCommitHook(cf.cf)
	result := C.tidesdb_cf_set_commit_hook(cf.db, cf.cf, nil, nil)
	return errorFromCode(result, "failed to clear commit hook")
}

// forgetCommitHook drops the registry entry of one column family's hook.
func forgetCommitHook(cf *C.tidesdb_column_family_t) {
	commitHookMu.Lock()
	defer commitHookMu.Unlock()
	cfKey := uintptr(unsafe.Pointer(cf))
	if old, ok := commitHookCFMap[cfKey]; ok {
		delete(commitHookRegistry, old.id)
		delete(commitHookCFMap, cfKey)
	}
}

// forgetCommitHooks drops the registry entries of every hook installed on a database.
func forgetCommitHooks(db *C.tidesdb_t) {
	commitHookMu.Lock()
	defer commitHookMu.Unlock()
	dbKey := uintptr(unsafe.Pointer(db))
	for cfKey, entry := range commitHookCFMap {
		if entry.db == dbKey {
			delete(commitHookRegistry, entry.id)
			delete(commitHookCFMap, cfKey)
		}
	}
}

//export goCommitHookCallback
func goCommitHookCallback(ops *C.tidesdb_commit_op_t, numOps C.int, commitSeq C.uint64_t, ctx unsafe.Pointer) (rc C.int) {
	id := uintptr(ctx)

	commitHookMu.RLock()
	fn, ok := commitHookRegistry[id]
	commitHookMu.RUnlock()

	if !ok {
		return 0
	}

	// Convert C ops array to Go slice
	n := int(numOps)
	goOps := make([]CommitOp, n)

	if n > 0 && ops != nil {
		cOps := unsafe.Slice(ops, n)
		for i := 0; i < n; i++ {
			goOps[i] = CommitOp{
				Key:      C.GoBytes(unsafe.Pointer(cOps[i].key), C.int(cOps[i].key_size)),
				TTL:      int64(cOps[i].ttl),
				IsDelete: cOps[i].is_delete != 0,
			}
			var data []byte
			if cOps[i].value != nil {
				data = C.GoBytes(unsafe.Pointer(cOps[i].value), C.int(cOps[i].value_size))
			}
			switch {
			case !goOps[i].IsDelete:
				if data == nil {
					data = []byte{}
				}
				goOps[i].Value = data
			case len(data) > 0:
				// a range delete carries its upper bound in the value
				goOps[i].RangeEnd = data
			}
		}
	}

	defer func() {
		if recover() != nil {
			rc = -1
		}
	}()
	return C.int(fn(goOps, uint64(commitSeq)))
}
