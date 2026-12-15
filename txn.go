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
#include <stdlib.h>
*/
import "C"
import (
	"sync"
	"time"
	"unsafe"
)

// TxnState is the lifecycle state of a transaction.
type TxnState int

const (
	// TxnActive is buffering writes, not yet resolved.
	TxnActive TxnState = C.TDB_TXN_STATE_ACTIVE
	// TxnPrepared is durably prepared under an xid, awaiting commit or rollback.
	TxnPrepared TxnState = C.TDB_TXN_STATE_PREPARED
	// TxnCommitted is committed and applied.
	TxnCommitted TxnState = C.TDB_TXN_STATE_COMMITTED
	// TxnAborted is rolled back, aborted or expired.
	TxnAborted TxnState = C.TDB_TXN_STATE_ABORTED
)

// String returns the state's name.
func (s TxnState) String() string {
	switch s {
	case TxnActive:
		return "active"
	case TxnPrepared:
		return "prepared"
	case TxnCommitted:
		return "committed"
	case TxnAborted:
		return "aborted"
	}
	return "unknown"
}

// Transaction is a TidesDB transaction. All reads and writes go through a
// transaction, and writes are buffered until Commit. A transaction must be used
// from one goroutine at a time; the exception is RequestAbort, which any goroutine
// may call. Free it when done, which rolls it back if it is still open.
type Transaction struct {
	// mu orders RequestAbort against Free, so an abort from another goroutine never
	// reaches a freed transaction.
	mu  sync.Mutex
	txn *C.tidesdb_txn_t
	db  *C.tidesdb_t
}

// Snapshot names a point in time that transactions can read at. While it lives,
// the versions it can see are kept from compaction, which costs what a long running
// transaction costs, so release it as soon as the point in time is no longer needed.
type Snapshot struct {
	snap *C.tidesdb_snapshot_t
}

// PreparedTxn is a transaction that was durably prepared before the last shutdown
// and never committed or rolled back.
type PreparedTxn struct {
	// Xid is the transaction id the coordinator prepared it under.
	Xid []byte
	// Txn is in the prepared state. Resolve it with CommitPrepared or
	// RollbackPrepared, then Free it.
	Txn *Transaction
}

// wrapTxn wraps a C transaction returned by a begin call.
func (db *TidesDB) wrapTxn(result C.int, txn *C.tidesdb_txn_t, context string) (*Transaction, error) {
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, context)
	}
	return &Transaction{txn: txn, db: db.db}, nil
}

// BeginTxn begins a new transaction at the default isolation level, read committed.
func (db *TidesDB) BeginTxn() (*Transaction, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to begin transaction")
	}
	var txn *C.tidesdb_txn_t
	result := C.tidesdb_txn_begin(db.db, &txn)
	return db.wrapTxn(result, txn, "failed to begin transaction")
}

// BeginTxnWithIsolation begins a new transaction with the specified isolation level.
func (db *TidesDB) BeginTxnWithIsolation(isolation IsolationLevel) (*Transaction, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to begin transaction with isolation")
	}
	if !validIsolation(isolation) {
		return nil, errInvalid("failed to begin transaction with isolation")
	}
	var txn *C.tidesdb_txn_t
	result := C.tidesdb_txn_begin_with_isolation(db.db, C.tidesdb_isolation_level_t(isolation), &txn)
	return db.wrapTxn(result, txn, "failed to begin transaction with isolation")
}

// BeginTxnCF begins a new transaction at the column family's configured
// DefaultIsolationLevel.
func (db *TidesDB) BeginTxnCF(cf *ColumnFamily) (*Transaction, error) {
	if db == nil || db.db == nil || cf == nil {
		return nil, errInvalid("failed to begin transaction for column family")
	}
	var txn *C.tidesdb_txn_t
	result := C.tidesdb_txn_begin_cf(db.db, cf.cf, &txn)
	return db.wrapTxn(result, txn, "failed to begin transaction for column family")
}

// Snapshot names the database as it stands now, so it can be read again later
// with BeginTxnAtSnapshot. Release it when done.
func (db *TidesDB) Snapshot() (*Snapshot, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to create snapshot")
	}
	var snap *C.tidesdb_snapshot_t
	result := C.tidesdb_snapshot_create(db.db, &snap)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to create snapshot")
	}
	return &Snapshot{snap: snap}, nil
}

// Seq returns the sequence the snapshot reads at, 0 once it is released.
func (s *Snapshot) Seq() uint64 {
	if s == nil || s.snap == nil {
		return 0
	}
	return uint64(C.tidesdb_snapshot_seq(s.snap))
}

// Release releases the snapshot. Every transaction begun at it must be freed
// first. Releasing twice does nothing.
func (s *Snapshot) Release() {
	if s != nil && s.snap != nil {
		C.tidesdb_snapshot_release(s.snap)
		s.snap = nil
	}
}

// BeginTxnAtSnapshot begins a transaction whose reads resolve as of the snapshot.
// The snapshot must outlive the transaction.
func (db *TidesDB) BeginTxnAtSnapshot(snap *Snapshot) (*Transaction, error) {
	if db == nil || db.db == nil || snap == nil || snap.snap == nil {
		return nil, errInvalid("failed to begin transaction at snapshot")
	}
	var txn *C.tidesdb_txn_t
	result := C.tidesdb_txn_begin_at_snapshot(db.db, snap.snap, &txn)
	return db.wrapTxn(result, txn, "failed to begin transaction at snapshot")
}

// BeginTxnAtSeq begins a transaction reading as of an explicit sequence, such as
// one read back from ReadSnapshot. It returns ErrTooOld once a collection has run
// below seq; a sequence stays readable only while an open transaction or a Snapshot
// holds it.
func (db *TidesDB) BeginTxnAtSeq(seq uint64) (*Transaction, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to begin transaction at sequence")
	}
	var txn *C.tidesdb_txn_t
	result := C.tidesdb_txn_begin_at_seq(db.db, C.uint64_t(seq), &txn)
	return db.wrapTxn(result, txn, "failed to begin transaction at sequence")
}

// RecoverPrepared lists the transactions that were durably prepared before the
// last shutdown and never committed or rolled back, so a coordinator can finish
// deciding them. The set is fixed when the database opens, so calling this again
// before a reopen lists the same transactions, including ones already resolved.
// Resolve each entry once.
func (db *TidesDB) RecoverPrepared() ([]PreparedTxn, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to recover prepared transactions")
	}
	var count C.int
	result := C.tidesdb_recover_prepared(db.db, nil, 0, &count)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to count prepared transactions")
	}
	if count <= 0 {
		return nil, nil
	}

	out := make([]C.tidesdb_prepared_txn_t, int(count))
	var filled C.int
	result = C.tidesdb_recover_prepared(db.db, &out[0], count, &filled)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to recover prepared transactions")
	}
	if filled > count {
		filled = count
	}

	prepared := make([]PreparedTxn, 0, int(filled))
	for i := 0; i < int(filled); i++ {
		if out[i].txn == nil {
			continue
		}
		prepared = append(prepared, PreparedTxn{
			Xid: C.GoBytes(unsafe.Pointer(out[i].xid), C.int(out[i].xid_size)),
			Txn: &Transaction{txn: out[i].txn, db: db.db},
		})
	}
	return prepared, nil
}

// handle returns the C transaction, or nil once it is freed.
func (txn *Transaction) handle() *C.tidesdb_txn_t {
	if txn == nil {
		return nil
	}
	return txn.txn
}

// Put writes a key-value pair that never expires. The key must not be empty. An
// empty value is allowed and is distinct from an absent key.
func (txn *Transaction) Put(cf *ColumnFamily, key, value []byte) error {
	return txn.put(cf, key, value, 0)
}

// PutWithTTL writes a key-value pair that expires ttl from now. The lifetime is
// rounded up to whole seconds and converted to an absolute deadline when the write
// is buffered. A ttl of zero or less is refused with ErrInvalidArgs; use Put for a
// key that never expires.
func (txn *Transaction) PutWithTTL(cf *ColumnFamily, key, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return errInvalid("ttl must be greater than zero")
	}
	secs := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		secs++
	}
	return txn.put(cf, key, value, secs)
}

// put buffers a put with a relative lifetime in seconds, 0 for never.
func (txn *Transaction) put(cf *ColumnFamily, key, value []byte, ttl int64) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to put key-value pair")
	}
	result := C.tidesdb_txn_put(t, cf.cf, bytesPtr(key), C.size_t(len(key)),
		bytesPtr(value), C.size_t(len(value)), C.time_t(ttl))
	return errorFromCode(result, "failed to put key-value pair")
}

// Get reads a key at the transaction's snapshot, recording the read for conflict
// detection. It returns an error carrying ErrNotFound when the key is absent,
// deleted or expired, and ErrLocked when contention left the read unservable and it
// should be retried.
func (txn *Transaction) Get(cf *ColumnFamily, key []byte) ([]byte, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return nil, errInvalid("failed to get value")
	}
	var cValue *C.uint8_t
	var cValueSize C.size_t

	result := C.tidesdb_txn_get(t, cf.cf, bytesPtr(key), C.size_t(len(key)), &cValue, &cValueSize)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get value")
	}
	return takeBytes(cValue, cValueSize), nil
}

// GetNoTrack reads a key like Get without recording the read for conflict
// detection, for existence probes such as uniqueness checks.
func (txn *Transaction) GetNoTrack(cf *ColumnFamily, key []byte) ([]byte, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return nil, errInvalid("failed to get value")
	}
	var cValue *C.uint8_t
	var cValueSize C.size_t

	result := C.tidesdb_txn_get_notrack(t, cf.cf, bytesPtr(key), C.size_t(len(key)), &cValue, &cValueSize)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get value")
	}
	return takeBytes(cValue, cValueSize), nil
}

// GetLatest reads the newest committed version of a key instead of the snapshot's,
// for a caller that holds its own lock on the key. The transaction's own write is
// returned as in Get. Below IsolationSnapshot this is Get with a sequence of 0.
//
// seq is the sequence to pass to SetWriteBase. It is returned for an absent key too,
// together with an error carrying ErrNotFound. For a key this transaction already
// wrote, it is the sequence that write is already checked from.
func (txn *Transaction) GetLatest(cf *ColumnFamily, key []byte) (value []byte, seq uint64, err error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return nil, 0, errInvalid("failed to get latest value")
	}
	var cValue *C.uint8_t
	var cValueSize C.size_t
	var cSeq C.uint64_t

	result := C.tidesdb_txn_get_latest(t, cf.cf, bytesPtr(key), C.size_t(len(key)), &cValue, &cValueSize, &cSeq)
	if result != C.TDB_SUCCESS {
		return nil, uint64(cSeq), errorFromCode(result, "failed to get latest value")
	}
	return takeBytes(cValue, cValueSize), uint64(cSeq), nil
}

// SetWriteBase checks the write of key at commit against versions committed after
// base instead of after the snapshot, where base comes from GetLatest. It is also
// valid for a key every writer commits together with such a key, such as a row's
// index entries. The lowest base for a key is kept, it is capped at the first
// GetLatest of the key, and a rollback to a savepoint drops the bases noted after
// it. Below IsolationSnapshot this does nothing.
//
// A base above what has committed is refused with ErrInvalidArgs. ErrMemory aborts
// the transaction.
func (txn *Transaction) SetWriteBase(cf *ColumnFamily, key []byte, base uint64) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to set write base")
	}
	result := C.tidesdb_txn_set_write_base(t, cf.cf, bytesPtr(key), C.size_t(len(key)), C.uint64_t(base))
	return errorFromCode(result, "failed to set write base")
}

// GetTTL reads a key's expiry as an absolute Unix timestamp in seconds, or NoExpiry
// when it never expires. The read is recorded for conflict detection. It returns an
// error carrying ErrNotFound when the key is absent, deleted or expired.
func (txn *Transaction) GetTTL(cf *ColumnFamily, key []byte) (int64, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return 0, errInvalid("failed to get ttl")
	}
	var ttl C.time_t
	result := C.tidesdb_txn_get_ttl(t, cf.cf, bytesPtr(key), C.size_t(len(key)), &ttl)
	if result != C.TDB_SUCCESS {
		return 0, errorFromCode(result, "failed to get ttl")
	}
	return int64(ttl), nil
}

// Contains reports whether a key exists at the transaction's snapshot, without
// recording the read for conflict detection.
func (txn *Transaction) Contains(cf *ColumnFamily, key []byte) (bool, error) {
	t := txn.handle()
	if t == nil || cf == nil {
		return false, errInvalid("failed to check key")
	}
	result := C.tidesdb_txn_contains(t, cf.cf, bytesPtr(key), C.size_t(len(key)))
	switch result {
	case C.TDB_SUCCESS:
		return true, nil
	case C.TDB_ERR_NOT_FOUND:
		return false, nil
	}
	return false, errorFromCode(result, "failed to check key")
}

// Delete removes a key-value pair from the transaction.
func (txn *Transaction) Delete(cf *ColumnFamily, key []byte) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to delete key")
	}
	result := C.tidesdb_txn_delete(t, cf.cf, bytesPtr(key), C.size_t(len(key)))
	return errorFromCode(result, "failed to delete key")
}

// SingleDelete writes a tombstone carrying a caller-provided promise that the key
// has been put at most once since its previous single-delete (or since the start
// of history). This lets compaction drop the put and tombstone together as soon
// as both appear in the same merge input. Read semantics match Delete.
//
// The engine does not verify the promise at runtime; violating it can leave
// older puts visible and is a bug in the caller. Use only for insert-once-then-
// delete patterns. Not safe for repeated updates to the same key - when in doubt,
// prefer Delete.
func (txn *Transaction) SingleDelete(cf *ColumnFamily, key []byte) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to single-delete key")
	}
	result := C.tidesdb_txn_single_delete(t, cf.cf, bytesPtr(key), C.size_t(len(key)))
	return errorFromCode(result, "failed to single-delete key")
}

// DeleteRange deletes every key in [lo, hi), or from lo to the end of the family
// when hi is nil. It costs one entry however many keys it covers, and it covers keys
// written before it, not merely the keys present when it is called; a newer write
// inside the range survives it. lo must not be empty, each bound is at most
// MaxRangeBoundSize bytes, and a non-nil hi must not be empty.
func (txn *Transaction) DeleteRange(cf *ColumnFamily, lo, hi []byte) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to delete range")
	}
	// the library reads an empty upper bound as no upper bound, which would turn an
	// empty interval into a delete of everything from lo on
	if hi != nil && len(hi) == 0 {
		return errInvalid("range delete upper bound must not be empty, pass nil for no upper bound")
	}
	result := C.tidesdb_txn_delete_range(t, cf.cf, bytesPtr(lo), C.size_t(len(lo)), bytesPtr(hi), C.size_t(len(hi)))
	return errorFromCode(result, "failed to delete range")
}

// DeletePrefix deletes every key that begins with prefix, which must not be empty
// and is at most MaxRangeBoundSize bytes. Same semantics as DeleteRange.
func (txn *Transaction) DeletePrefix(cf *ColumnFamily, prefix []byte) error {
	t := txn.handle()
	if t == nil || cf == nil {
		return errInvalid("failed to delete prefix")
	}
	result := C.tidesdb_txn_delete_prefix(t, cf.cf, bytesPtr(prefix), C.size_t(len(prefix)))
	return errorFromCode(result, "failed to delete prefix")
}

// Commit commits the transaction. It returns ErrConflict when another transaction
// committed a conflicting write first, and ErrLocked when a backup held commits past
// its wait bound. Either has aborted the transaction, so the whole transaction is
// what is retried. Free any iterator before committing.
func (txn *Transaction) Commit() error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to commit transaction")
	}
	result := C.tidesdb_txn_commit(t)
	return errorFromCode(result, "failed to commit transaction")
}

// Rollback discards the transaction's buffered writes.
func (txn *Transaction) Rollback() error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to rollback transaction")
	}
	result := C.tidesdb_txn_rollback(t)
	return errorFromCode(result, "failed to rollback transaction")
}

// Free frees the transaction, rolling it back if it is still open and detaching
// any iterator still open under it. Freeing twice does nothing.
func (txn *Transaction) Free() {
	if txn == nil {
		return
	}
	txn.mu.Lock()
	defer txn.mu.Unlock()
	if txn.txn != nil {
		C.tidesdb_txn_free(txn.txn)
		txn.txn = nil
	}
}

// Reset discards the transaction's state, committed or not, and begins it again at
// a new isolation level and a fresh snapshot, detaching any iterator still open
// under it.
func (txn *Transaction) Reset(isolation IsolationLevel) error {
	t := txn.handle()
	if t == nil || !validIsolation(isolation) {
		return errInvalid("failed to reset transaction")
	}
	result := C.tidesdb_txn_reset(t, C.tidesdb_isolation_level_t(isolation))
	return errorFromCode(result, "failed to reset transaction")
}

// SetTimeout bounds how long the transaction may stay active, overriding the
// database's TxnTimeoutSeconds. The deadline is measured from this call and rounded
// up to whole seconds; a timeout of zero or less clears it. The transaction is not
// aborted in the background, its next operation notices the deadline and fails with
// ErrTxnExpired.
func (txn *Transaction) SetTimeout(timeout time.Duration) error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to set transaction timeout")
	}
	var secs int64
	if timeout > 0 {
		secs = int64(timeout / time.Second)
		if timeout%time.Second != 0 {
			secs++
		}
	}
	result := C.tidesdb_txn_set_timeout(t, C.int64_t(secs))
	return errorFromCode(result, "failed to set transaction timeout")
}

// RequestAbort asks the transaction to abort. It is the one call that may be made
// from a goroutine other than the one running the transaction. It only sets a flag;
// the next operation on the transaction, Commit included, aborts it and returns
// ErrTxnAborted. A transaction that has already prepared is not affected, and a
// request on a resolved or freed transaction does nothing.
func (txn *Transaction) RequestAbort() {
	if txn == nil {
		return
	}
	txn.mu.Lock()
	defer txn.mu.Unlock()
	if txn.txn != nil {
		C.tidesdb_txn_request_abort(txn.txn)
	}
}

// ReadSnapshot returns the sequence ceiling the transaction's reads see. It is
// the maximum uint64 for read uncommitted, the current sequence for read committed,
// and the sequence frozen at begin for repeatable read and stronger.
func (txn *Transaction) ReadSnapshot() uint64 {
	t := txn.handle()
	if t == nil {
		return 0
	}
	return uint64(C.tidesdb_txn_read_snapshot(t))
}

// State returns the transaction's lifecycle state.
func (txn *Transaction) State() (TxnState, error) {
	t := txn.handle()
	if t == nil {
		return TxnAborted, errInvalid("failed to get transaction state")
	}
	var state C.tidesdb_txn_state_t
	result := C.tidesdb_txn_state(t, &state)
	if result != C.TDB_SUCCESS {
		return TxnAborted, errorFromCode(result, "failed to get transaction state")
	}
	return TxnState(state), nil
}

// Prepare is phase one of a two-phase commit. It runs the commit's conflict checks
// and durably logs the write batch under xid, which must not be empty, leaving the
// writes invisible until CommitPrepared or RollbackPrepared. A transaction freed
// while prepared stays in doubt on disk and is listed by RecoverPrepared after the
// next open. ErrLocked behind a backup has aborted the transaction, as a conflict
// does.
func (txn *Transaction) Prepare(xid []byte) error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to prepare transaction")
	}
	result := C.tidesdb_txn_prepare(t, bytesPtr(xid), C.size_t(len(xid)))
	return errorFromCode(result, "failed to prepare transaction")
}

// CommitPrepared is phase two of a two-phase commit. It commits a prepared
// transaction and makes its writes visible. A transient failure, ErrLocked behind a
// backup included, leaves the transaction prepared so the call can be retried.
func (txn *Transaction) CommitPrepared() error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to commit prepared transaction")
	}
	result := C.tidesdb_txn_commit_prepared(t)
	return errorFromCode(result, "failed to commit prepared transaction")
}

// RollbackPrepared is phase two of a two-phase commit. It rolls back a prepared
// transaction and releases what it held.
func (txn *Transaction) RollbackPrepared() error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to rollback prepared transaction")
	}
	result := C.tidesdb_txn_rollback_prepared(t)
	return errorFromCode(result, "failed to rollback prepared transaction")
}

// Savepoint creates a savepoint within the transaction.
func (txn *Transaction) Savepoint(name string) error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to create savepoint")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	result := C.tidesdb_txn_savepoint(t, cName)
	return errorFromCode(result, "failed to create savepoint")
}

// RollbackToSavepoint discards writes buffered since the savepoint. It returns
// ErrNotFound when no savepoint carries that name.
func (txn *Transaction) RollbackToSavepoint(name string) error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to rollback to savepoint")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	result := C.tidesdb_txn_rollback_to_savepoint(t, cName)
	return errorFromCode(result, "failed to rollback to savepoint")
}

// ReleaseSavepoint releases a savepoint without rolling back. It returns
// ErrNotFound when no savepoint carries that name.
func (txn *Transaction) ReleaseSavepoint(name string) error {
	t := txn.handle()
	if t == nil {
		return errInvalid("failed to release savepoint")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	result := C.tidesdb_txn_release_savepoint(t, cName)
	return errorFromCode(result, "failed to release savepoint")
}
