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

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// expiryWait bounds how long a test waits for a deadline to pass. The engine checks
// deadlines against a one-second clock, so expiry can land a little after the
// nominal deadline.
const expiryWait = 6 * time.Second

// testConfig returns a configuration for a database inside dir.
func testConfig(dir string) Config {
	config := DefaultConfig()
	config.DBPath = filepath.Join(dir, "db")
	config.NumFlushThreads = 2
	config.NumCompactionThreads = 2
	config.LogLevel = LogWarn
	config.BlockCacheSize = 64 * 1024 * 1024
	config.MaxOpenSSTables = 256
	return config
}

// openTestDB opens a fresh database in a temporary directory and closes it when
// the test ends.
func openTestDB(t *testing.T) *TidesDB {
	t.Helper()
	return openTestDBWith(t, testConfig(t.TempDir()))
}

// openTestDBWith opens a database with config and closes it when the test ends.
func openTestDBWith(t *testing.T, config Config) *TidesDB {
	t.Helper()
	db, err := Open(config)
	if err != nil {
		t.Fatalf("Failed to open database: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

// createCF creates a column family with the default configuration and returns it.
func createCF(t *testing.T, db *TidesDB, name string) *ColumnFamily {
	t.Helper()
	return createCFWith(t, db, name, DefaultColumnFamilyConfig())
}

// createCFWith creates a column family with config and returns it.
func createCFWith(t *testing.T, db *TidesDB, name string, config ColumnFamilyConfig) *ColumnFamily {
	t.Helper()
	if err := db.CreateColumnFamily(name, config); err != nil {
		t.Fatalf("Failed to create column family %s: %v", name, err)
	}
	cf, err := db.GetColumnFamily(name)
	if err != nil {
		t.Fatalf("Failed to get column family %s: %v", name, err)
	}
	return cf
}

// beginTxn begins a transaction at isolation and frees it when the test ends.
func beginTxn(t *testing.T, db *TidesDB, isolation IsolationLevel) *Transaction {
	t.Helper()
	txn, err := db.BeginTxnWithIsolation(isolation)
	if err != nil {
		t.Fatalf("Failed to begin transaction: %v", err)
	}
	t.Cleanup(txn.Free)
	return txn
}

// putCommit writes the given key value pairs in one transaction.
func putCommit(t *testing.T, db *TidesDB, cf *ColumnFamily, kv ...string) {
	t.Helper()
	txn, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin transaction: %v", err)
	}
	defer txn.Free()
	for i := 0; i+1 < len(kv); i += 2 {
		if err := txn.Put(cf, []byte(kv[i]), []byte(kv[i+1])); err != nil {
			t.Fatalf("Failed to put %s: %v", kv[i], err)
		}
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
}

// readValue reads key in a fresh transaction, returning ok false when it is absent.
func readValue(t *testing.T, db *TidesDB, cf *ColumnFamily, key string) (string, bool) {
	t.Helper()
	txn, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin transaction: %v", err)
	}
	defer txn.Free()
	v, err := txn.Get(cf, []byte(key))
	if IsNotFound(err) {
		return "", false
	}
	if err != nil {
		t.Fatalf("Failed to get %s: %v", key, err)
	}
	return string(v), true
}

// expectValue fails the test unless key reads as want.
func expectValue(t *testing.T, db *TidesDB, cf *ColumnFamily, key, want string) {
	t.Helper()
	got, ok := readValue(t, db, cf, key)
	if !ok {
		t.Fatalf("Expected %s to be present", key)
	}
	if got != want {
		t.Fatalf("Expected %s = %q, got %q", key, want, got)
	}
}

// expectAbsent fails the test unless key is absent.
func expectAbsent(t *testing.T, db *TidesDB, cf *ColumnFamily, key string) {
	t.Helper()
	if got, ok := readValue(t, db, cf, key); ok {
		t.Fatalf("Expected %s to be absent, got %q", key, got)
	}
}

// expectCode fails the test unless err carries code.
func expectCode(t *testing.T, err error, code int, what string) {
	t.Helper()
	if ErrorCode(err) != code {
		t.Fatalf("%s: expected code %d, got %v", what, code, err)
	}
}

// retryLocked runs fn until it stops reporting ErrLocked.
func retryLocked(t *testing.T, fn func() error) error {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := fn()
		if !IsLocked(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// scanKeys returns every key of cf in forward order.
func scanKeys(t *testing.T, txn *Transaction, cf *ColumnFamily) []string {
	t.Helper()
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()
	var keys []string
	if err := iter.SeekToFirst(); err != nil {
		t.Fatalf("Failed to seek to first: %v", err)
	}
	for iter.Valid() {
		k, err := iter.Key()
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
		keys = append(keys, string(k))
		if err := iter.Next(); err != nil {
			t.Fatalf("Failed to move to next: %v", err)
		}
	}
	return keys
}

func TestVersion(t *testing.T) {
	if Version != "0.10.0" {
		t.Fatalf("Unexpected binding version %s", Version)
	}
	if TidesDBVersion != "10.3.0" {
		t.Fatalf("Unexpected TidesDB version %s", TidesDBVersion)
	}
}

func TestOpenClose(t *testing.T) {
	config := testConfig(t.TempDir())
	db, err := Open(config)
	if err != nil {
		t.Fatalf("Failed to open database: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Failed to close database: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Second close should do nothing, got %v", err)
	}

	db, err = Open(config)
	if err != nil {
		t.Fatalf("Failed to reopen database: %v", err)
	}
	defer db.Close()
}

func TestOpenTwiceIsLocked(t *testing.T) {
	config := testConfig(t.TempDir())
	db := openTestDBWith(t, config)
	_ = db

	_, err := Open(config)
	expectCode(t, err, ErrLocked, "second open of the same directory")
	if !IsLocked(err) {
		t.Fatalf("IsLocked should report the second open")
	}
}

func TestDefaultConfigs(t *testing.T) {
	config := DefaultConfig()
	if config.NumFlushThreads <= 0 || config.NumCompactionThreads <= 0 {
		t.Fatalf("Expected positive default thread counts, got %+v", config)
	}
	if config.BlockCacheSize == 0 || config.MemtableWriteBufferSize == 0 {
		t.Fatalf("Expected nonzero default sizes, got %+v", config)
	}
	if config.ValueSeparationThreshold == 0 || config.VlogSegmentSize == 0 {
		t.Fatalf("Expected nonzero value log defaults, got %+v", config)
	}
	if config.MemtableSyncMode != SyncNone {
		t.Fatalf("Expected default sync mode none, got %d", config.MemtableSyncMode)
	}

	cfConfig := DefaultColumnFamilyConfig()
	if cfConfig.LevelSizeRatio < 2 || cfConfig.MinLevels < 1 {
		t.Fatalf("Unexpected default column family config %+v", cfConfig)
	}
	if !cfConfig.EnableBloomFilter || cfConfig.BloomFPR <= 0 || cfConfig.BloomFPR >= 1 {
		t.Fatalf("Unexpected default bloom settings %+v", cfConfig)
	}
	if cfConfig.DefaultIsolationLevel != IsolationReadCommitted {
		t.Fatalf("Expected read committed default, got %d", cfConfig.DefaultIsolationLevel)
	}
	if len(cfConfig.EncodingPipeline) != 0 {
		t.Fatalf("Expected an empty default encoding pipeline, got %v", cfConfig.EncodingPipeline)
	}
}

func TestOpenWithEveryConfigField(t *testing.T) {
	config := testConfig(t.TempDir())
	config.LogToFile = true
	config.LogTruncationAt = 1024 * 1024
	config.MemtableWriteBufferSize = 4 * 1024 * 1024
	config.MemtableSkipListMaxLevel = 10
	config.MemtableSkipListProbability = 0.5
	config.MemtableSyncMode = SyncInterval
	config.MemtableSyncIntervalUs = 50000
	config.ValueSeparationThreshold = 512
	config.VlogSegmentSize = 8 * 1024 * 1024
	config.MemtableL0QueueStallThreshold = 8
	config.MemtableIdleFlushSeconds = 0
	config.TxnTimeoutSeconds = 0

	db := openTestDBWith(t, config)
	cf := createCF(t, db, "cfg")
	putCommit(t, db, cf, "k", "v")
	expectValue(t, db, cf, "k", "v")

	if _, err := os.Stat(filepath.Join(config.DBPath, "LOG")); err != nil {
		t.Fatalf("Expected a LOG file with LogToFile set: %v", err)
	}
}

func TestCreateDropColumnFamily(t *testing.T) {
	db := openTestDB(t)

	cfConfig := DefaultColumnFamilyConfig()
	cfConfig.SetCompression(LZ4Compression)
	if err := db.CreateColumnFamily("test_cf", cfConfig); err != nil {
		t.Fatalf("Failed to create column family: %v", err)
	}
	expectCode(t, db.CreateColumnFamily("test_cf", cfConfig), ErrExists, "duplicate create")

	if err := db.DropColumnFamily("test_cf"); err != nil {
		t.Fatalf("Failed to drop column family: %v", err)
	}
	expectCode(t, db.DropColumnFamily("test_cf"), ErrNotFound, "drop of a dropped family")

	_, err := db.GetColumnFamily("test_cf")
	if !IsNotFound(err) {
		t.Fatalf("Expected not found after drop, got %v", err)
	}
}

func TestListColumnFamilies(t *testing.T) {
	db := openTestDB(t)

	list, err := db.ListColumnFamilies()
	if err != nil {
		t.Fatalf("Failed to list column families: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("Expected no column families, got %v", list)
	}

	cfNames := []string{"cf1", "cf2", "cf3"}
	for _, name := range cfNames {
		createCF(t, db, name)
	}

	list, err = db.ListColumnFamilies()
	if err != nil {
		t.Fatalf("Failed to list column families: %v", err)
	}
	sort.Strings(list)
	if fmt.Sprint(list) != fmt.Sprint(cfNames) {
		t.Fatalf("Expected %v, got %v", cfNames, list)
	}
}

func TestNonExistentColumnFamily(t *testing.T) {
	db := openTestDB(t)

	_, err := db.GetColumnFamily("missing")
	if err == nil {
		t.Fatalf("Expected an error for a missing column family")
	}
	expectCode(t, err, ErrNotFound, "get of a missing family")
}

type TestStruct struct {
	Name string
	Age  int
}

func TestTransactionPutGetDelete(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "test_cf")

	s := &TestStruct{Name: "John Doe", Age: 30}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		t.Fatalf("Failed to encode struct: %v", err)
	}
	key := []byte("key")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, key, buf.Bytes()); err != nil {
		t.Fatalf("Failed to put key-value pair: %v", err)
	}
	got, err := txn.Get(cf, key)
	if err != nil || !bytes.Equal(got, buf.Bytes()) {
		t.Fatalf("A transaction should read its own write, got %v %v", got, err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit transaction: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	gotValue, err := readTxn.Get(cf, key)
	if err != nil {
		t.Fatalf("Failed to get value: %v", err)
	}
	var ts TestStruct
	if err := gob.NewDecoder(bytes.NewBuffer(gotValue)).Decode(&ts); err != nil {
		t.Fatalf("Failed to decode value: %v", err)
	}
	if ts != *s {
		t.Fatalf("Expected value %v, got %v", s, ts)
	}

	deleteTxn := beginTxn(t, db, IsolationReadCommitted)
	if err := deleteTxn.Delete(cf, key); err != nil {
		t.Fatalf("Failed to delete key: %v", err)
	}
	if err := deleteTxn.Commit(); err != nil {
		t.Fatalf("Failed to commit delete transaction: %v", err)
	}

	expectAbsent(t, db, cf, "key")
}

func TestEmptyKeyAndValue(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "empty")

	txn := beginTxn(t, db, IsolationReadCommitted)
	expectCode(t, txn.Put(cf, nil, []byte("v")), ErrInvalidArgs, "put of an empty key")
	if err := txn.Put(cf, []byte("present"), nil); err != nil {
		t.Fatalf("An empty value should be allowed: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	v, err := readTxn.Get(cf, []byte("present"))
	if err != nil {
		t.Fatalf("An empty value is distinct from an absent key: %v", err)
	}
	if v == nil || len(v) != 0 {
		t.Fatalf("Expected an empty non-nil value, got %#v", v)
	}
}

func TestTransactionSingleDelete(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "sd_cf")

	putCommit(t, db, cf, "once", "v", "other", "w")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.SingleDelete(cf, []byte("once")); err != nil {
		t.Fatalf("Failed to single-delete: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	expectAbsent(t, db, cf, "once")
	expectValue(t, db, cf, "other", "w")

	if err := db.FlushMemtable(); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	expectAbsent(t, db, cf, "once")
}

func TestTransactionWithTTL(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "ttl_cf")

	txn := beginTxn(t, db, IsolationReadCommitted)
	expectCode(t, txn.PutWithTTL(cf, []byte("bad"), []byte("v"), 0), ErrInvalidArgs, "zero ttl")
	expectCode(t, txn.PutWithTTL(cf, []byte("bad"), []byte("v"), -time.Second), ErrInvalidArgs, "negative ttl")

	before := time.Now().Unix()
	if err := txn.PutWithTTL(cf, []byte("short"), []byte("v"), time.Second); err != nil {
		t.Fatalf("Failed to put with ttl: %v", err)
	}
	if err := txn.PutWithTTL(cf, []byte("long"), []byte("v"), time.Hour); err != nil {
		t.Fatalf("Failed to put with ttl: %v", err)
	}
	if err := txn.Put(cf, []byte("forever"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	expiry, err := readTxn.GetTTL(cf, []byte("long"))
	if err != nil {
		t.Fatalf("Failed to get ttl: %v", err)
	}
	if expiry < before+3600 || expiry > time.Now().Unix()+3601 {
		t.Fatalf("Expected an absolute expiry about an hour away, got %d (now %d)", expiry, time.Now().Unix())
	}
	expiry, err = readTxn.GetTTL(cf, []byte("forever"))
	if err != nil || expiry != NoExpiry {
		t.Fatalf("Expected NoExpiry for a permanent key, got %d %v", expiry, err)
	}
	_, err = readTxn.GetTTL(cf, []byte("missing"))
	expectCode(t, err, ErrNotFound, "ttl of a missing key")

	deadline := time.Now().Add(expiryWait)
	for {
		if _, ok := readValue(t, db, cf, "short"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Key with a one second ttl never expired")
		}
		time.Sleep(100 * time.Millisecond)
	}
	expectValue(t, db, cf, "long", "v")
	expectValue(t, db, cf, "forever", "v")
}

func TestMultiOperationTransaction(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "multi")

	txn := beginTxn(t, db, IsolationReadCommitted)
	for i := 0; i < 100; i++ {
		if err := txn.Put(cf, []byte(fmt.Sprintf("key%03d", i)), []byte(fmt.Sprintf("value%d", i))); err != nil {
			t.Fatalf("Failed to put: %v", err)
		}
	}
	if err := txn.Delete(cf, []byte("key050")); err != nil {
		t.Fatalf("Failed to delete: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%03d", i)
		if i == 50 {
			expectAbsent(t, db, cf, key)
			continue
		}
		expectValue(t, db, cf, key, fmt.Sprintf("value%d", i))
	}
}

func TestTransactionRollback(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "rb")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Rollback(); err != nil {
		t.Fatalf("Failed to rollback: %v", err)
	}
	expectAbsent(t, db, cf, "k")

	// freeing an open transaction rolls it back too
	txn2, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin: %v", err)
	}
	if err := txn2.Put(cf, []byte("k2"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	txn2.Free()
	expectAbsent(t, db, cf, "k2")
}

func TestSavepoints(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "sp")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Savepoint("sp1"); err != nil {
		t.Fatalf("Failed to create savepoint: %v", err)
	}
	if err := txn.Put(cf, []byte("key2"), []byte("value2")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("Failed to rollback to savepoint: %v", err)
	}
	if err := txn.Savepoint("sp2"); err != nil {
		t.Fatalf("Failed to create savepoint: %v", err)
	}
	if err := txn.ReleaseSavepoint("sp2"); err != nil {
		t.Fatalf("Failed to release savepoint: %v", err)
	}
	expectCode(t, txn.RollbackToSavepoint("missing"), ErrNotFound, "rollback to a missing savepoint")
	expectCode(t, txn.ReleaseSavepoint("missing"), ErrNotFound, "release of a missing savepoint")
	if err := txn.Put(cf, []byte("key3"), []byte("value3")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	expectValue(t, db, cf, "key1", "value1")
	expectAbsent(t, db, cf, "key2")
	expectValue(t, db, cf, "key3", "value3")
}

func TestIsolationLevels(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "iso")
	putCommit(t, db, cf, "k", "v0")

	levels := []IsolationLevel{
		IsolationReadUncommitted,
		IsolationReadCommitted,
		IsolationRepeatableRead,
		IsolationSnapshot,
		IsolationSerializable,
	}
	for _, level := range levels {
		txn := beginTxn(t, db, level)
		v, err := txn.Get(cf, []byte("k"))
		if err != nil || string(v) != "v0" {
			t.Fatalf("Level %d: expected v0, got %q %v", level, v, err)
		}
		if err := txn.Put(cf, []byte(fmt.Sprintf("w%d", level)), []byte("x")); err != nil {
			t.Fatalf("Level %d: put failed: %v", level, err)
		}
		if err := txn.Commit(); err != nil {
			t.Fatalf("Level %d: commit failed: %v", level, err)
		}
	}
}

func TestRepeatableReadSeesFrozenSnapshot(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "rr")
	putCommit(t, db, cf, "k", "old")

	rr := beginTxn(t, db, IsolationRepeatableRead)
	rc := beginTxn(t, db, IsolationReadCommitted)
	if _, err := rr.Get(cf, []byte("k")); err != nil {
		t.Fatalf("Failed to get: %v", err)
	}

	putCommit(t, db, cf, "k", "new")

	v, err := rr.Get(cf, []byte("k"))
	if err != nil || string(v) != "old" {
		t.Fatalf("Repeatable read should keep seeing old, got %q %v", v, err)
	}
	v, err = rc.Get(cf, []byte("k"))
	if err != nil || string(v) != "new" {
		t.Fatalf("Read committed should see new, got %q %v", v, err)
	}
	if rr.ReadSnapshot() >= rc.ReadSnapshot() {
		t.Fatalf("Expected the frozen snapshot %d below the current %d", rr.ReadSnapshot(), rc.ReadSnapshot())
	}
	ru := beginTxn(t, db, IsolationReadUncommitted)
	if ru.ReadSnapshot() != math.MaxUint64 {
		t.Fatalf("Expected read uncommitted to read at the maximum sequence, got %d", ru.ReadSnapshot())
	}
}

func TestSnapshotIsolationConflict(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "conflict")
	putCommit(t, db, cf, "k", "v0")

	t1 := beginTxn(t, db, IsolationSnapshot)
	t2 := beginTxn(t, db, IsolationSnapshot)
	if err := t1.Put(cf, []byte("k"), []byte("t1")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := t2.Put(cf, []byte("k"), []byte("t2")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := t1.Commit(); err != nil {
		t.Fatalf("First committer should win: %v", err)
	}
	err := t2.Commit()
	if !IsConflict(err) {
		t.Fatalf("Expected a conflict, got %v", err)
	}
	expectValue(t, db, cf, "k", "t1")

	stats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get db stats: %v", err)
	}
	if stats.TxnConflicts == 0 {
		t.Fatalf("Expected the conflict to be counted")
	}
}

// writeAfterSnapshot begins a snapshot transaction on k and then commits a newer
// version of k from another transaction, so a plain write of k would conflict.
func writeAfterSnapshot(t *testing.T, db *TidesDB, cf *ColumnFamily) *Transaction {
	t.Helper()
	putCommit(t, db, cf, "k", "v0")
	txn := beginTxn(t, db, IsolationSnapshot)
	if _, err := txn.Get(cf, []byte("k")); err != nil {
		t.Fatalf("Failed to get: %v", err)
	}
	putCommit(t, db, cf, "k", "v1")
	return txn
}

func TestGetLatest(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "latest")
	txn := writeAfterSnapshot(t, db, cf)

	v, err := txn.Get(cf, []byte("k"))
	if err != nil || string(v) != "v0" {
		t.Fatalf("Get should read the snapshot, got %q %v", v, err)
	}
	v, seq, err := txn.GetLatest(cf, []byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("GetLatest should read the newest committed version, got %q %v", v, err)
	}
	if seq == 0 || seq <= txn.ReadSnapshot() {
		t.Fatalf("Expected a sequence past the snapshot %d, got %d", txn.ReadSnapshot(), seq)
	}

	_, missingSeq, err := txn.GetLatest(cf, []byte("missing"))
	expectCode(t, err, ErrNotFound, "latest of a missing key")
	if missingSeq == 0 {
		t.Fatalf("Expected a sequence for an absent key too")
	}

	if err := txn.Put(cf, []byte("k"), []byte("mine")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	v, _, err = txn.GetLatest(cf, []byte("k"))
	if err != nil || string(v) != "mine" {
		t.Fatalf("GetLatest should return the transaction's own write, got %q %v", v, err)
	}
}

func TestSetWriteBaseAllowsCommit(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "base_ok")

	// without a write base the write conflicts with the newer commit
	control := writeAfterSnapshot(t, db, cf)
	if err := control.Put(cf, []byte("k"), []byte("control")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := control.Commit(); !IsConflict(err) {
		t.Fatalf("Expected the control commit to conflict, got %v", err)
	}

	// the same write checked from the latest read commits
	txn := writeAfterSnapshot(t, db, cf)
	_, seq, err := txn.GetLatest(cf, []byte("k"))
	if err != nil {
		t.Fatalf("Failed to get latest: %v", err)
	}
	if err := txn.Put(cf, []byte("k"), []byte("based")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.SetWriteBase(cf, []byte("k"), seq); err != nil {
		t.Fatalf("Failed to set write base: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Commit with a write base at the latest version should succeed, got %v", err)
	}
	expectValue(t, db, cf, "k", "based")
}

func TestSetWriteBaseStillConflictsAfterLaterCommit(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "base_late")

	txn := writeAfterSnapshot(t, db, cf)
	_, seq, err := txn.GetLatest(cf, []byte("k"))
	if err != nil {
		t.Fatalf("Failed to get latest: %v", err)
	}
	// another commit lands after the version the base names
	putCommit(t, db, cf, "k", "v2")

	if err := txn.Put(cf, []byte("k"), []byte("based")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.SetWriteBase(cf, []byte("k"), seq); err != nil {
		t.Fatalf("Failed to set write base: %v", err)
	}
	if err := txn.Commit(); !IsConflict(err) {
		t.Fatalf("Expected a conflict with a commit later than the base, got %v", err)
	}
	expectValue(t, db, cf, "k", "v2")
}

func TestSetWriteBaseAboveCommittedIsRefused(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "base_high")

	txn := writeAfterSnapshot(t, db, cf)
	stats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get db stats: %v", err)
	}
	if err := txn.Put(cf, []byte("k"), []byte("x")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	err = txn.SetWriteBase(cf, []byte("k"), stats.GlobalSeq+1000)
	expectCode(t, err, ErrInvalidArgs, "write base above what has committed")
}

func TestGetNoTrackAndContains(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "probe")
	putCommit(t, db, cf, "k", "v")

	txn := beginTxn(t, db, IsolationSerializable)
	v, err := txn.GetNoTrack(cf, []byte("k"))
	if err != nil || string(v) != "v" {
		t.Fatalf("GetNoTrack failed: %q %v", v, err)
	}
	_, err = txn.GetNoTrack(cf, []byte("missing"))
	expectCode(t, err, ErrNotFound, "notrack read of a missing key")

	ok, err := txn.Contains(cf, []byte("k"))
	if err != nil || !ok {
		t.Fatalf("Expected Contains true, got %v %v", ok, err)
	}
	ok, err = txn.Contains(cf, []byte("missing"))
	if err != nil || ok {
		t.Fatalf("Expected Contains false, got %v %v", ok, err)
	}

	// an untracked read does not make the commit conflict
	putCommit(t, db, cf, "k", "changed")
	if err := txn.Put(cf, []byte("other"), []byte("x")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Untracked reads should not conflict, got %v", err)
	}
}

func TestTrackedReadConflictsAtSerializable(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "tracked")
	putCommit(t, db, cf, "k", "v")

	txn := beginTxn(t, db, IsolationSerializable)
	if _, err := txn.Get(cf, []byte("k")); err != nil {
		t.Fatalf("Failed to get: %v", err)
	}
	putCommit(t, db, cf, "k", "changed")
	if err := txn.Put(cf, []byte("other"), []byte("x")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); !IsConflict(err) {
		t.Fatalf("A tracked read of a changed key should conflict, got %v", err)
	}
}

func TestDeleteRangeAndPrefix(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "ranges")
	putCommit(t, db, cf, "a", "1", "b", "2", "c", "3", "d", "4", "user:1", "u", "user:2", "u", "usex", "x", "z1", "z", "z2", "z")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.DeleteRange(cf, []byte("b"), []byte("d")); err != nil {
		t.Fatalf("Failed to delete range: %v", err)
	}
	if err := txn.DeletePrefix(cf, []byte("user:")); err != nil {
		t.Fatalf("Failed to delete prefix: %v", err)
	}
	if err := txn.DeleteRange(cf, []byte("z"), nil); err != nil {
		t.Fatalf("Failed to delete open range: %v", err)
	}
	expectCode(t, txn.DeleteRange(cf, []byte("b"), []byte{}), ErrInvalidArgs, "empty non-nil upper bound")
	expectCode(t, txn.DeleteRange(cf, nil, []byte("c")), ErrInvalidArgs, "empty lower bound")
	expectCode(t, txn.DeletePrefix(cf, nil), ErrInvalidArgs, "empty prefix")
	expectCode(t, txn.DeletePrefix(cf, bytes.Repeat([]byte("p"), MaxRangeBoundSize+1)), ErrInvalidArgs, "oversized prefix")
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	keys := scanKeys(t, readTxn, cf)
	want := []string{"a", "d", "usex"}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Fatalf("Expected %v after range deletes, got %v", want, keys)
	}

	// a newer write inside a deleted range survives it
	putCommit(t, db, cf, "c", "back")
	expectValue(t, db, cf, "c", "back")
}

func TestMultiColumnFamilyTransaction(t *testing.T) {
	db := openTestDB(t)
	users := createCF(t, db, "users")
	orders := createCF(t, db, "orders")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(users, []byte("u1"), []byte("alice")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Put(orders, []byte("o1"), []byte("u1")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	expectValue(t, db, users, "u1", "alice")
	expectValue(t, db, orders, "o1", "u1")
	expectAbsent(t, db, users, "o1")
}

func TestBeginTxnCF(t *testing.T) {
	db := openTestDB(t)
	cfConfig := DefaultColumnFamilyConfig()
	cfConfig.DefaultIsolationLevel = IsolationRepeatableRead
	cf := createCFWith(t, db, "rr_default", cfConfig)
	putCommit(t, db, cf, "k", "old")

	txn, err := db.BeginTxnCF(cf)
	if err != nil {
		t.Fatalf("Failed to begin transaction for column family: %v", err)
	}
	defer txn.Free()
	if _, err := txn.Get(cf, []byte("k")); err != nil {
		t.Fatalf("Failed to get: %v", err)
	}
	putCommit(t, db, cf, "k", "new")
	v, err := txn.Get(cf, []byte("k"))
	if err != nil || string(v) != "old" {
		t.Fatalf("Expected the family's repeatable read default, got %q %v", v, err)
	}
}

func TestTransactionReset(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "reset")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("a"), []byte("1")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
	if state, _ := txn.State(); state != TxnCommitted {
		t.Fatalf("Expected committed, got %s", state)
	}

	if err := txn.Reset(IsolationSerializable); err != nil {
		t.Fatalf("Failed to reset: %v", err)
	}
	if state, _ := txn.State(); state != TxnActive {
		t.Fatalf("Expected active after reset, got %s", state)
	}
	if err := txn.Put(cf, []byte("b"), []byte("2")); err != nil {
		t.Fatalf("Failed to put after reset: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit after reset: %v", err)
	}
	expectValue(t, db, cf, "a", "1")
	expectValue(t, db, cf, "b", "2")
}

func TestIsolationOutsideTheEnum(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "bad_isolation")

	_, err := db.BeginTxnWithIsolation(IsolationLevel(99))
	expectCode(t, err, ErrInvalidArgs, "begin above the enum")
	_, err = db.BeginTxnWithIsolation(IsolationLevel(-1))
	expectCode(t, err, ErrInvalidArgs, "begin below the enum")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	expectCode(t, txn.Reset(IsolationLevel(99)), ErrInvalidArgs, "reset above the enum")
	if state, _ := txn.State(); state != TxnActive {
		t.Fatalf("Expected active after a refused reset, got %s", state)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit after a refused reset: %v", err)
	}
	expectValue(t, db, cf, "k", "v")
}

func TestTransactionResetAfterRollback(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "reset_rb")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("gone"), []byte("x")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Rollback(); err != nil {
		t.Fatalf("Failed to rollback: %v", err)
	}
	if err := txn.Reset(IsolationReadCommitted); err != nil {
		t.Fatalf("Failed to reset: %v", err)
	}
	if err := txn.Put(cf, []byte("kept"), []byte("y")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
	expectAbsent(t, db, cf, "gone")
	expectValue(t, db, cf, "kept", "y")
}

func TestTransactionState(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "state")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if state, err := txn.State(); err != nil || state != TxnActive {
		t.Fatalf("Expected active, got %s %v", state, err)
	}
	if err := txn.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Rollback(); err != nil {
		t.Fatalf("Failed to rollback: %v", err)
	}
	if state, err := txn.State(); err != nil || state != TxnAborted {
		t.Fatalf("Expected aborted, got %s %v", state, err)
	}
	for _, s := range []TxnState{TxnActive, TxnPrepared, TxnCommitted, TxnAborted} {
		if s.String() == "unknown" {
			t.Fatalf("State %d has no name", s)
		}
	}
}

func TestUseAfterFree(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "freed")

	txn, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin: %v", err)
	}
	txn.Free()
	txn.Free()
	txn.RequestAbort()
	expectCode(t, txn.Put(cf, []byte("k"), []byte("v")), ErrInvalidArgs, "put on a freed transaction")
	expectCode(t, txn.Commit(), ErrInvalidArgs, "commit of a freed transaction")
	if _, err := txn.Get(cf, []byte("k")); ErrorCode(err) != ErrInvalidArgs {
		t.Fatalf("Expected invalid args from a freed transaction, got %v", err)
	}

	iterTxn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := iterTxn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	iter.Free()
	iter.Free()
	if iter.Valid() {
		t.Fatalf("A freed iterator should not be valid")
	}
	expectCode(t, iter.SeekToFirst(), ErrInvalidArgs, "seek on a freed iterator")
}

func TestTransactionTimeout(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "timeout")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.SetTimeout(time.Second); err != nil {
		t.Fatalf("Failed to set timeout: %v", err)
	}
	deadline := time.Now().Add(expiryWait)
	for {
		err := txn.Put(cf, []byte("k"), []byte("v"))
		if ErrorCode(err) == ErrTxnExpired {
			break
		}
		if err != nil {
			t.Fatalf("Unexpected error before expiry: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Transaction never expired")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if state, _ := txn.State(); state != TxnAborted {
		t.Fatalf("Expected an expired transaction to be aborted, got %s", state)
	}

	// clearing the timeout leaves the transaction open
	cleared := beginTxn(t, db, IsolationReadCommitted)
	if err := cleared.SetTimeout(time.Second); err != nil {
		t.Fatalf("Failed to set timeout: %v", err)
	}
	if err := cleared.SetTimeout(0); err != nil {
		t.Fatalf("Failed to clear timeout: %v", err)
	}
	time.Sleep(2500 * time.Millisecond)
	if err := cleared.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("A cleared timeout should not expire, got %v", err)
	}
	if err := cleared.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
}

func TestDatabaseTxnTimeout(t *testing.T) {
	config := testConfig(t.TempDir())
	config.TxnTimeoutSeconds = 1
	db := openTestDBWith(t, config)
	cf := createCF(t, db, "db_timeout")

	txn := beginTxn(t, db, IsolationReadCommitted)
	deadline := time.Now().Add(expiryWait)
	for {
		_, err := txn.Get(cf, []byte("k"))
		if ErrorCode(err) == ErrTxnExpired {
			return
		}
		if err != nil && !IsNotFound(err) {
			t.Fatalf("Unexpected error before expiry: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Transaction never expired under the database timeout")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestRequestAbort(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "abort")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		txn.RequestAbort()
	}()
	wg.Wait()

	err := txn.Commit()
	expectCode(t, err, ErrTxnAborted, "commit after an abort request")
	expectAbsent(t, db, cf, "k")

	// a prepared transaction is not affected
	prepared := beginTxn(t, db, IsolationReadCommitted)
	if err := prepared.Put(cf, []byte("p"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := prepared.Prepare([]byte("xid-abort")); err != nil {
		t.Fatalf("Failed to prepare: %v", err)
	}
	prepared.RequestAbort()
	if err := prepared.CommitPrepared(); err != nil {
		t.Fatalf("A prepared transaction should ignore an abort request, got %v", err)
	}
	expectValue(t, db, cf, "p", "v")
}

func TestRequestAbortRacesFree(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 50; i++ {
		txn, err := db.BeginTxn()
		if err != nil {
			t.Fatalf("Failed to begin: %v", err)
		}
		done := make(chan struct{})
		go func() {
			txn.RequestAbort()
			close(done)
		}()
		txn.Free()
		<-done
	}
}

func TestSnapshots(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "snap")
	putCommit(t, db, cf, "k", "before")

	snap, err := db.Snapshot()
	if err != nil {
		t.Fatalf("Failed to create snapshot: %v", err)
	}
	defer snap.Release()
	if snap.Seq() == 0 {
		t.Fatalf("Expected a nonzero snapshot sequence")
	}

	putCommit(t, db, cf, "k", "after", "new", "x")

	old, err := db.BeginTxnAtSnapshot(snap)
	if err != nil {
		t.Fatalf("Failed to begin at snapshot: %v", err)
	}
	v, err := old.Get(cf, []byte("k"))
	if err != nil || string(v) != "before" {
		t.Fatalf("Expected the value as of the snapshot, got %q %v", v, err)
	}
	if _, err := old.Get(cf, []byte("new")); !IsNotFound(err) {
		t.Fatalf("A key written after the snapshot should be absent, got %v", err)
	}
	if old.ReadSnapshot() != snap.Seq() {
		t.Fatalf("Expected the transaction to read at %d, got %d", snap.Seq(), old.ReadSnapshot())
	}
	old.Free()

	stats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get db stats: %v", err)
	}
	if stats.GlobalSeq < snap.Seq() {
		t.Fatalf("Global sequence %d below the snapshot %d", stats.GlobalSeq, snap.Seq())
	}

	snap.Release()
	snap.Release()
	if snap.Seq() != 0 {
		t.Fatalf("A released snapshot should report sequence 0")
	}
	if _, err := db.BeginTxnAtSnapshot(snap); ErrorCode(err) != ErrInvalidArgs {
		t.Fatalf("Expected invalid args for a released snapshot, got %v", err)
	}
}

func TestBeginTxnAtSeq(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "atseq")
	putCommit(t, db, cf, "k", "v1")

	holder := beginTxn(t, db, IsolationRepeatableRead)
	seq := holder.ReadSnapshot()

	putCommit(t, db, cf, "k", "v2")

	if oldest := db.OldestReadableSeq(); oldest > seq {
		t.Fatalf("Oldest readable %d is past a held sequence %d", oldest, seq)
	}
	at, err := db.BeginTxnAtSeq(seq)
	if err != nil {
		t.Fatalf("Failed to begin at sequence: %v", err)
	}
	defer at.Free()
	v, err := at.Get(cf, []byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("Expected the value at the sequence, got %q %v", v, err)
	}
}

func TestTwoPhaseCommit(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "xa")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	expectCode(t, txn.Prepare(nil), ErrInvalidArgs, "prepare with an empty xid")
	expectCode(t, txn.CommitPrepared(), ErrInvalidArgs, "commit of an unprepared transaction")
	if err := txn.Prepare([]byte("xid-1")); err != nil {
		t.Fatalf("Failed to prepare: %v", err)
	}
	if state, _ := txn.State(); state != TxnPrepared {
		t.Fatalf("Expected prepared, got %s", state)
	}
	expectAbsent(t, db, cf, "k")
	if err := txn.CommitPrepared(); err != nil {
		t.Fatalf("Failed to commit prepared: %v", err)
	}
	if state, _ := txn.State(); state != TxnCommitted {
		t.Fatalf("Expected committed, got %s", state)
	}
	expectValue(t, db, cf, "k", "v")

	rb := beginTxn(t, db, IsolationReadCommitted)
	if err := rb.Put(cf, []byte("r"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := rb.Prepare([]byte("xid-2")); err != nil {
		t.Fatalf("Failed to prepare: %v", err)
	}
	if err := rb.RollbackPrepared(); err != nil {
		t.Fatalf("Failed to rollback prepared: %v", err)
	}
	if state, _ := rb.State(); state != TxnAborted {
		t.Fatalf("Expected aborted, got %s", state)
	}
	expectAbsent(t, db, cf, "r")
}

func TestRecoverPrepared(t *testing.T) {
	config := testConfig(t.TempDir())
	db, err := Open(config)
	if err != nil {
		t.Fatalf("Failed to open database: %v", err)
	}
	cf := createCF(t, db, "recover")

	for _, xid := range []string{"commit-me", "roll-me-back"} {
		txn, err := db.BeginTxn()
		if err != nil {
			t.Fatalf("Failed to begin: %v", err)
		}
		if err := txn.Put(cf, []byte(xid), []byte("v")); err != nil {
			t.Fatalf("Failed to put: %v", err)
		}
		if err := txn.Prepare([]byte(xid)); err != nil {
			t.Fatalf("Failed to prepare: %v", err)
		}
		txn.Free()
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Failed to close: %v", err)
	}

	db = openTestDBWith(t, config)
	cf, err = db.GetColumnFamily("recover")
	if err != nil {
		t.Fatalf("Failed to get column family: %v", err)
	}
	prepared, err := db.RecoverPrepared()
	if err != nil {
		t.Fatalf("Failed to recover prepared: %v", err)
	}
	if len(prepared) != 2 {
		t.Fatalf("Expected two in-doubt transactions, got %d", len(prepared))
	}
	for _, p := range prepared {
		if state, _ := p.Txn.State(); state != TxnPrepared {
			t.Fatalf("Expected a recovered transaction to be prepared, got %s", state)
		}
		switch string(p.Xid) {
		case "commit-me":
			if err := p.Txn.CommitPrepared(); err != nil {
				t.Fatalf("Failed to commit recovered: %v", err)
			}
		case "roll-me-back":
			if err := p.Txn.RollbackPrepared(); err != nil {
				t.Fatalf("Failed to rollback recovered: %v", err)
			}
		default:
			t.Fatalf("Unexpected xid %q", p.Xid)
		}
		p.Txn.Free()
	}
	expectValue(t, db, cf, "commit-me", "v")
	expectAbsent(t, db, cf, "roll-me-back")
}

// fillKeys writes key000..keyNNN with value prefix v in one transaction.
func fillKeys(t *testing.T, db *TidesDB, cf *ColumnFamily, n int, v string) {
	t.Helper()
	txn, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin: %v", err)
	}
	defer txn.Free()
	for i := 0; i < n; i++ {
		if err := txn.Put(cf, []byte(fmt.Sprintf("key%03d", i)), []byte(fmt.Sprintf("%s%d", v, i))); err != nil {
			t.Fatalf("Failed to put: %v", err)
		}
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
}

func TestIteratorForward(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "fwd")
	fillKeys(t, db, cf, 10, "value")

	txn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()

	if err := iter.SeekToFirst(); err != nil {
		t.Fatalf("Failed to seek to first: %v", err)
	}
	count := 0
	for iter.Valid() {
		k, err := iter.Key()
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
		v, err := iter.Value()
		if err != nil {
			t.Fatalf("Failed to get value: %v", err)
		}
		if string(k) != fmt.Sprintf("key%03d", count) || string(v) != fmt.Sprintf("value%d", count) {
			t.Fatalf("Unexpected entry %s=%s at %d", k, v, count)
		}
		count++
		if err := iter.Next(); err != nil {
			t.Fatalf("Failed to move to next: %v", err)
		}
	}
	if count != 10 {
		t.Fatalf("Expected 10 entries, got %d", count)
	}
	if _, err := iter.Key(); !IsNotFound(err) {
		t.Fatalf("Expected not found from an exhausted iterator, got %v", err)
	}
}

func TestIteratorBackward(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "bwd")
	fillKeys(t, db, cf, 10, "value")

	txn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()

	if err := iter.SeekToLast(); err != nil {
		t.Fatalf("Failed to seek to last: %v", err)
	}
	count := 9
	for iter.Valid() {
		k, err := iter.Key()
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
		if string(k) != fmt.Sprintf("key%03d", count) {
			t.Fatalf("Expected key%03d, got %s", count, k)
		}
		count--
		if err := iter.Prev(); err != nil {
			t.Fatalf("Failed to move to prev: %v", err)
		}
	}
	if count != -1 {
		t.Fatalf("Expected to walk all 10 entries backward, stopped at %d", count)
	}
}

func TestIteratorSeek(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "seek")
	putCommit(t, db, cf, "b", "1", "d", "2", "f", "3")

	txn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()

	if err := iter.Seek([]byte("c")); err != nil {
		t.Fatalf("Failed to seek: %v", err)
	}
	if k, _ := iter.Key(); string(k) != "d" {
		t.Fatalf("Seek(c) should land on d, got %s", k)
	}
	if err := iter.SeekForPrev([]byte("e")); err != nil {
		t.Fatalf("Failed to seek for prev: %v", err)
	}
	if k, _ := iter.Key(); string(k) != "d" {
		t.Fatalf("SeekForPrev(e) should land on d, got %s", k)
	}

	// running off either end is not an error, Valid reports it
	if err := iter.Seek([]byte("z")); err != nil {
		t.Fatalf("Seek past the end should not fail: %v", err)
	}
	if iter.Valid() {
		t.Fatalf("Seek past the end should leave the iterator invalid")
	}
	if err := iter.SeekForPrev([]byte("a")); err != nil {
		t.Fatalf("SeekForPrev before the start should not fail: %v", err)
	}
	if iter.Valid() {
		t.Fatalf("SeekForPrev before the start should leave the iterator invalid")
	}
	expectCode(t, iter.Seek(nil), ErrInvalidArgs, "seek with an empty key")
}

func TestIterKeyValue(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "kv")
	putCommit(t, db, cf, "a", "1", "b", "2")

	txn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()
	if err := iter.SeekToFirst(); err != nil {
		t.Fatalf("Failed to seek: %v", err)
	}
	k, v, err := iter.KeyValue()
	if err != nil || string(k) != "a" || string(v) != "1" {
		t.Fatalf("Expected a=1, got %s=%s %v", k, v, err)
	}
}

func TestIteratorTTL(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "iter_ttl")

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.PutWithTTL(cf, []byte("a"), []byte("1"), time.Hour); err != nil {
		t.Fatalf("Failed to put with ttl: %v", err)
	}
	if err := txn.Put(cf, []byte("b"), []byte("2")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := readTxn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()
	if err := iter.SeekToFirst(); err != nil {
		t.Fatalf("Failed to seek: %v", err)
	}
	expiry, err := iter.TTL()
	if err != nil || expiry <= time.Now().Unix() {
		t.Fatalf("Expected a future expiry for a, got %d %v", expiry, err)
	}
	if err := iter.Next(); err != nil {
		t.Fatalf("Failed to move to next: %v", err)
	}
	expiry, err = iter.TTL()
	if err != nil || expiry != NoExpiry {
		t.Fatalf("Expected NoExpiry for b, got %d %v", expiry, err)
	}
}

func TestRangeIterator(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "range_iter")
	fillKeys(t, db, cf, 30, "v")
	if err := db.FlushMemtable(); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	txn := beginTxn(t, db, IsolationReadCommitted)
	iter, err := txn.NewRangeIterator(cf, []byte("key010"), []byte("key019"))
	if err != nil {
		t.Fatalf("Failed to create range iterator: %v", err)
	}
	defer iter.Free()
	if err := iter.Seek([]byte("key010")); err != nil {
		t.Fatalf("Failed to seek: %v", err)
	}
	var keys []string
	for iter.Valid() {
		k, err := iter.Key()
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
		if string(k) > "key019" {
			break
		}
		keys = append(keys, string(k))
		if err := iter.Next(); err != nil {
			t.Fatalf("Failed to move to next: %v", err)
		}
	}
	if len(keys) != 10 || keys[0] != "key010" || keys[9] != "key019" {
		t.Fatalf("Expected key010 through key019, got %v", keys)
	}

	if _, err := txn.NewRangeIterator(cf, nil, []byte("key019")); ErrorCode(err) != ErrInvalidArgs {
		t.Fatalf("Expected invalid args for a missing lower bound, got %v", err)
	}
}

func TestIteratorDetachedByTxnFree(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "detach")
	putCommit(t, db, cf, "a", "1")

	txn, err := db.BeginTxn()
	if err != nil {
		t.Fatalf("Failed to begin: %v", err)
	}
	iter, err := txn.NewIterator(cf)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Free()
	if err := iter.SeekToFirst(); err != nil {
		t.Fatalf("Failed to seek: %v", err)
	}
	txn.Free()
	if iter.Valid() {
		t.Fatalf("An iterator should be detached once its transaction is freed")
	}
	expectCode(t, iter.Next(), ErrInvalidArgs, "step of a detached iterator")
}

func TestScanRangeConflictAtRepeatableRead(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "phantom")
	putCommit(t, db, cf, "a", "1", "c", "3")

	txn := beginTxn(t, db, IsolationRepeatableRead)
	scanKeys(t, txn, cf)
	putCommit(t, db, cf, "b", "2")
	if err := txn.Put(cf, []byte("x"), []byte("y")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); !IsConflict(err) {
		t.Fatalf("A key appearing inside a scanned range should conflict, got %v", err)
	}
}

// hookRecorder collects commit hook calls under a mutex.
type hookRecorder struct {
	mu   sync.Mutex
	ops  []CommitOp
	seqs []uint64
}

func (r *hookRecorder) hook(ops []CommitOp, commitSeq uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, ops...)
	r.seqs = append(r.seqs, commitSeq)
	return 0
}

func (r *hookRecorder) snapshot() ([]CommitOp, []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]CommitOp(nil), r.ops...), append([]uint64(nil), r.seqs...)
}

func TestCommitHook(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "hook_cf")

	rec := &hookRecorder{}
	if err := cf.SetCommitHook(rec.hook); err != nil {
		t.Fatalf("Failed to set commit hook: %v", err)
	}

	before := time.Now().Unix()
	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.PutWithTTL(cf, []byte("key2"), []byte("value2"), time.Hour); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	ops, seqs := rec.snapshot()
	if len(ops) != 2 || len(seqs) != 1 {
		t.Fatalf("Expected 2 ops in 1 call, got %d ops in %d calls", len(ops), len(seqs))
	}
	for _, op := range ops {
		if op.IsDelete || op.RangeEnd != nil {
			t.Fatalf("Expected put operations, got %+v", op)
		}
		switch string(op.Key) {
		case "key1":
			if string(op.Value) != "value1" || op.TTL != NoExpiry {
				t.Fatalf("Unexpected op %+v", op)
			}
		case "key2":
			if op.TTL < before+3600 {
				t.Fatalf("Expected an absolute expiry, got %d", op.TTL)
			}
		default:
			t.Fatalf("Unexpected key %q", op.Key)
		}
	}

	txn2 := beginTxn(t, db, IsolationReadCommitted)
	if err := txn2.Delete(cf, []byte("key1")); err != nil {
		t.Fatalf("Failed to delete: %v", err)
	}
	if err := txn2.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	ops, seqs = rec.snapshot()
	if len(ops) != 3 {
		t.Fatalf("Expected 3 captured ops after delete, got %d", len(ops))
	}
	last := ops[2]
	if !last.IsDelete || string(last.Key) != "key1" || last.Value != nil || last.RangeEnd != nil {
		t.Fatalf("Unexpected delete op %+v", last)
	}
	if len(seqs) != 2 || seqs[1] <= seqs[0] {
		t.Fatalf("Expected increasing commit sequences, got %v", seqs)
	}
}

func TestCommitHookRangeOps(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "hook_ranges")
	rec := &hookRecorder{}
	if err := cf.SetCommitHook(rec.hook); err != nil {
		t.Fatalf("Failed to set commit hook: %v", err)
	}

	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.DeleteRange(cf, []byte("b"), []byte("d")); err != nil {
		t.Fatalf("Failed to delete range: %v", err)
	}
	if err := txn.DeletePrefix(cf, []byte("user:")); err != nil {
		t.Fatalf("Failed to delete prefix: %v", err)
	}
	if err := txn.Put(cf, []byte("empty"), nil); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	ops, _ := rec.snapshot()
	byKey := map[string]CommitOp{}
	for _, op := range ops {
		byKey[string(op.Key)] = op
	}
	if op := byKey["b"]; !op.IsDelete || string(op.RangeEnd) != "d" || op.Value != nil {
		t.Fatalf("Unexpected range delete op %+v", op)
	}
	if op := byKey["user:"]; !op.IsDelete || string(op.RangeEnd) != "user;" {
		t.Fatalf("Unexpected prefix delete op %+v", op)
	}
	if op := byKey["empty"]; op.IsDelete || op.Value == nil || len(op.Value) != 0 {
		t.Fatalf("Expected an empty non-nil value, got %+v", op)
	}
}

func TestCommitHookReplaceAndClear(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "hook_swap")

	first := &hookRecorder{}
	second := &hookRecorder{}
	if err := cf.SetCommitHook(first.hook); err != nil {
		t.Fatalf("Failed to set hook: %v", err)
	}
	putCommit(t, db, cf, "a", "1")
	if err := cf.SetCommitHook(second.hook); err != nil {
		t.Fatalf("Failed to replace hook: %v", err)
	}
	putCommit(t, db, cf, "b", "2")
	if err := cf.ClearCommitHook(); err != nil {
		t.Fatalf("Failed to clear hook: %v", err)
	}
	putCommit(t, db, cf, "c", "3")
	if err := cf.SetCommitHook(nil); err != nil {
		t.Fatalf("Setting a nil hook should clear it: %v", err)
	}

	a, _ := first.snapshot()
	b, _ := second.snapshot()
	if len(a) != 1 || string(a[0].Key) != "a" {
		t.Fatalf("First hook should see only a, got %v", a)
	}
	if len(b) != 1 || string(b[0].Key) != "b" {
		t.Fatalf("Second hook should see only b, got %v", b)
	}
}

func TestCommitHookPanicAndPrepared(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "hook_panic")
	if err := cf.SetCommitHook(func([]CommitOp, uint64) int { panic("hook failure") }); err != nil {
		t.Fatalf("Failed to set hook: %v", err)
	}
	putCommit(t, db, cf, "k", "v")
	expectValue(t, db, cf, "k", "v")

	rec := &hookRecorder{}
	if err := cf.SetCommitHook(rec.hook); err != nil {
		t.Fatalf("Failed to set hook: %v", err)
	}
	txn := beginTxn(t, db, IsolationReadCommitted)
	if err := txn.Put(cf, []byte("p"), []byte("v")); err != nil {
		t.Fatalf("Failed to put: %v", err)
	}
	if err := txn.Prepare([]byte("xid-hook")); err != nil {
		t.Fatalf("Failed to prepare: %v", err)
	}
	if ops, _ := rec.snapshot(); len(ops) != 0 {
		t.Fatalf("A prepare should not fire the hook, got %v", ops)
	}
	if err := txn.CommitPrepared(); err != nil {
		t.Fatalf("Failed to commit prepared: %v", err)
	}
	if ops, _ := rec.snapshot(); len(ops) != 1 || string(ops[0].Key) != "p" {
		t.Fatalf("CommitPrepared should fire the hook, got %v", ops)
	}
}

func TestCommitHookForgottenOnDrop(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "hook_drop")
	rec := &hookRecorder{}
	if err := cf.SetCommitHook(rec.hook); err != nil {
		t.Fatalf("Failed to set hook: %v", err)
	}
	if err := db.DropColumnFamily("hook_drop"); err != nil {
		t.Fatalf("Failed to drop: %v", err)
	}
	commitHookMu.RLock()
	n := len(commitHookRegistry)
	commitHookMu.RUnlock()
	if n != 0 {
		t.Fatalf("Expected the dropped family's hook to be forgotten, %d remain", n)
	}
}

func TestConcurrentWritersWithHook(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "concurrent")
	rec := &hookRecorder{}
	if err := cf.SetCommitHook(rec.hook); err != nil {
		t.Fatalf("Failed to set hook: %v", err)
	}

	const writers, perWriter = 4, 50
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				txn, err := db.BeginTxn()
				if err != nil {
					errs <- err
					return
				}
				err = txn.Put(cf, []byte(fmt.Sprintf("w%d-%03d", w, i)), []byte("v"))
				if err == nil {
					err = txn.Commit()
				}
				txn.Free()
				if err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Concurrent writer failed: %v", err)
	}
	ops, _ := rec.snapshot()
	if len(ops) != writers*perWriter {
		t.Fatalf("Expected %d hook ops, got %d", writers*perWriter, len(ops))
	}
	readTxn := beginTxn(t, db, IsolationReadCommitted)
	if keys := scanKeys(t, readTxn, cf); len(keys) != writers*perWriter {
		t.Fatalf("Expected %d keys, got %d", writers*perWriter, len(keys))
	}
}

func TestFlushMemtable(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "flush")
	fillKeys(t, db, cf, 50, "v")

	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush memtable: %v", err)
	}
	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.NumLevels < 1 || stats.LevelNumSSTables[0] < 1 {
		t.Fatalf("Expected an L1 sstable after flush, got %+v", stats)
	}
	expectValue(t, db, cf, "key025", "v25")
}

func TestIsFlushingIsCompacting(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "busy")
	fillKeys(t, db, cf, 20, "v")
	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for db.IsFlushing() || cf.IsCompacting() {
		if time.Now().After(deadline) {
			t.Fatalf("Background work never settled")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestCompaction(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "compact")
	for round := 0; round < 4; round++ {
		fillKeys(t, db, cf, 50, fmt.Sprintf("r%d-", round))
		if err := retryLocked(t, db.FlushMemtable); err != nil {
			t.Fatalf("Failed to flush: %v", err)
		}
	}
	if err := retryLocked(t, cf.Compact); err != nil {
		t.Fatalf("Failed to compact: %v", err)
	}
	expectValue(t, db, cf, "key010", "r3-10")

	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.CompactionCount == 0 {
		t.Fatalf("Expected a compaction to be counted, got %+v", stats)
	}
}

func TestCompactRange(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "compact_range")
	for round := 0; round < 3; round++ {
		fillKeys(t, db, cf, 30, fmt.Sprintf("r%d-", round))
		if err := retryLocked(t, db.FlushMemtable); err != nil {
			t.Fatalf("Failed to flush: %v", err)
		}
	}
	if err := retryLocked(t, func() error { return cf.CompactRange([]byte("key005"), []byte("key020")) }); err != nil {
		t.Fatalf("Failed to compact range: %v", err)
	}
	if err := retryLocked(t, func() error { return cf.CompactRange([]byte("key010"), nil) }); err != nil {
		t.Fatalf("Failed to compact an open range: %v", err)
	}
	expectCode(t, cf.CompactRange(nil, nil), ErrInvalidArgs, "compact range with both ends open")
	expectValue(t, db, cf, "key015", "r2-15")
}

func TestSyncWal(t *testing.T) {
	config := testConfig(t.TempDir())
	config.MemtableSyncMode = SyncNone
	db := openTestDBWith(t, config)
	cf := createCF(t, db, "sync")
	putCommit(t, db, cf, "k", "v")
	if err := db.SyncWal(); err != nil {
		t.Fatalf("Failed to sync WAL: %v", err)
	}
}

func TestSyncModes(t *testing.T) {
	for _, mode := range []SyncMode{SyncNone, SyncFull, SyncInterval} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			config := testConfig(t.TempDir())
			config.MemtableSyncMode = mode
			config.MemtableSyncIntervalUs = 10000
			db := openTestDBWith(t, config)
			cf := createCF(t, db, "sync_mode")
			putCommit(t, db, cf, "k", "v")
			expectValue(t, db, cf, "k", "v")
		})
	}
}

func TestPersistenceAcrossReopen(t *testing.T) {
	config := testConfig(t.TempDir())
	db, err := Open(config)
	if err != nil {
		t.Fatalf("Failed to open: %v", err)
	}
	cf := createCF(t, db, "persist")
	putCommit(t, db, cf, "k", "v")
	if err := db.Close(); err != nil {
		t.Fatalf("Failed to close: %v", err)
	}

	db = openTestDBWith(t, config)
	cf, err = db.GetColumnFamily("persist")
	if err != nil {
		t.Fatalf("Failed to get column family after reopen: %v", err)
	}
	expectValue(t, db, cf, "k", "v")
}

func TestCheckpoint(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "ckpt")
	fillKeys(t, db, cf, 20, "v")

	if err := retryLocked(t, db.Checkpoint); err != nil {
		t.Fatalf("Failed to checkpoint: %v", err)
	}
	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.UnflushedKeyCount != 0 || stats.TotalKeys == 0 {
		t.Fatalf("Expected a checkpoint to flush to L1, got %+v", stats)
	}
}

func TestBackup(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "backup_cf")
	fillKeys(t, db, cf, 20, "v")

	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := retryLocked(t, func() error { return db.Backup(backupDir) }); err != nil {
		t.Fatalf("Failed to backup: %v", err)
	}

	config := testConfig(t.TempDir())
	config.DBPath = backupDir
	restored := openTestDBWith(t, config)
	rcf, err := restored.GetColumnFamily("backup_cf")
	if err != nil {
		t.Fatalf("Failed to get column family in backup: %v", err)
	}
	expectValue(t, restored, rcf, "key007", "v7")

	if err := db.Backup(backupDir); err == nil {
		t.Fatalf("Expected a backup into a non-empty directory to fail")
	}
}

func TestRenameColumnFamily(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "old_name")
	putCommit(t, db, cf, "k", "v")

	if err := retryLocked(t, func() error { return db.RenameColumnFamily("old_name", "new_name") }); err != nil {
		t.Fatalf("Failed to rename: %v", err)
	}
	if _, err := db.GetColumnFamily("old_name"); !IsNotFound(err) {
		t.Fatalf("Old name should be gone, got %v", err)
	}
	renamed, err := db.GetColumnFamily("new_name")
	if err != nil {
		t.Fatalf("Failed to get renamed family: %v", err)
	}
	expectValue(t, db, renamed, "k", "v")

	// an existing handle keeps working and reports the current name through stats
	expectValue(t, db, cf, "k", "v")
	if cf.Name() != "old_name" {
		t.Fatalf("Name should keep the name the handle was looked up by, got %s", cf.Name())
	}
	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.Config.Name != "new_name" {
		t.Fatalf("Expected stats to report new_name, got %s", stats.Config.Name)
	}

	createCF(t, db, "taken")
	expectCode(t, db.RenameColumnFamily("new_name", "taken"), ErrExists, "rename onto an existing name")
}

func TestCloneColumnFamily(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "source")
	putCommit(t, db, cf, "k", "v")

	if err := retryLocked(t, func() error { return db.CloneColumnFamily("source", "copy") }); err != nil {
		t.Fatalf("Failed to clone: %v", err)
	}
	clone, err := db.GetColumnFamily("copy")
	if err != nil {
		t.Fatalf("Failed to get clone: %v", err)
	}
	expectValue(t, db, clone, "k", "v")

	putCommit(t, db, cf, "later", "x")
	expectAbsent(t, db, clone, "later")

	expectCode(t, db.CloneColumnFamily("missing", "other"), ErrNotFound, "clone of a missing family")
	expectCode(t, db.CloneColumnFamily("source", "copy"), ErrExists, "clone onto an existing name")
}

func TestUpdateRuntimeConfig(t *testing.T) {
	config := testConfig(t.TempDir())
	db, err := Open(config)
	if err != nil {
		t.Fatalf("Failed to open: %v", err)
	}
	cf := createCF(t, db, "runtime")

	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	updated := stats.Config
	updated.L1FileCountTrigger = 8
	updated.BloomFPR = 0.005
	updated.KeepValuesInline = true
	updated.TombstoneDensityTrigger = 0.25
	updated.TombstoneDensityMinEntries = 100
	if err := retryLocked(t, func() error { return cf.UpdateRuntimeConfig(updated, true) }); err != nil {
		t.Fatalf("Failed to update runtime config: %v", err)
	}

	stats, err = cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.Config.L1FileCountTrigger != 8 || stats.Config.BloomFPR != 0.005 || !stats.Config.KeepValuesInline ||
		stats.Config.TombstoneDensityTrigger != 0.25 || stats.Config.TombstoneDensityMinEntries != 100 {
		t.Fatalf("Runtime config was not applied, got %+v", stats.Config)
	}

	bad := updated
	bad.LevelSizeRatio = 1
	expectCode(t, cf.UpdateRuntimeConfig(bad, false), ErrInvalidArgs, "level size ratio below two")

	if err := db.Close(); err != nil {
		t.Fatalf("Failed to close: %v", err)
	}
	db = openTestDBWith(t, config)
	cf, err = db.GetColumnFamily("runtime")
	if err != nil {
		t.Fatalf("Failed to get column family: %v", err)
	}
	stats, err = cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.Config.L1FileCountTrigger != 8 {
		t.Fatalf("Persisted config was not reloaded, got %+v", stats.Config)
	}
}

func TestCompressionAlgorithms(t *testing.T) {
	if !NoCompression.Available() {
		t.Fatalf("NoCompression must always be available")
	}
	db := openTestDB(t)
	for _, algo := range []CompressionAlgorithm{NoCompression, SnappyCompression, LZ4Compression, ZstdCompression, LZ4FastCompression} {
		if !algo.Available() {
			t.Logf("Compression %d not built into this library, skipping", algo)
			continue
		}
		name := fmt.Sprintf("compress_%d", algo)
		cfConfig := DefaultColumnFamilyConfig()
		cfConfig.SetCompression(algo)
		cf := createCFWith(t, db, name, cfConfig)
		fillKeys(t, db, cf, 50, "compressible-value-compressible-value-")
		if err := retryLocked(t, db.FlushMemtable); err != nil {
			t.Fatalf("Failed to flush: %v", err)
		}
		expectValue(t, db, cf, "key020", "compressible-value-compressible-value-20")

		stats, err := cf.GetStats()
		if err != nil {
			t.Fatalf("Failed to get stats: %v", err)
		}
		if algo == NoCompression {
			if len(stats.Config.EncodingPipeline) != 0 {
				t.Fatalf("Expected an empty pipeline, got %v", stats.Config.EncodingPipeline)
			}
		} else if len(stats.Config.EncodingPipeline) != 1 || stats.Config.EncodingPipeline[0] != algo {
			t.Fatalf("Expected pipeline [%d], got %v", algo, stats.Config.EncodingPipeline)
		}
	}
}

func TestEncodingPipelineLimit(t *testing.T) {
	db := openTestDB(t)
	cfConfig := DefaultColumnFamilyConfig()
	cfConfig.EncodingPipeline = make([]CompressionAlgorithm, MaxEncodingPipeline+1)
	for i := range cfConfig.EncodingPipeline {
		cfConfig.EncodingPipeline[i] = LZ4Compression
	}
	expectCode(t, db.CreateColumnFamily("too_deep", cfConfig), ErrInvalidArgs, "pipeline past the maximum")

	cfConfig.EncodingPipeline = []CompressionAlgorithm{NoCompression, NoCompression}
	cf := createCFWith(t, db, "only_none", cfConfig)
	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if len(stats.Config.EncodingPipeline) != 0 {
		t.Fatalf("NoCompression stages should be skipped, got %v", stats.Config.EncodingPipeline)
	}
}

func TestTombstoneDensityConfig(t *testing.T) {
	db := openTestDB(t)
	cfConfig := DefaultColumnFamilyConfig()
	cfConfig.TombstoneDensityTrigger = 0.3
	cfConfig.TombstoneDensityMinEntries = 10
	cf := createCFWith(t, db, "density", cfConfig)

	fillKeys(t, db, cf, 40, "v")
	txn := beginTxn(t, db, IsolationReadCommitted)
	for i := 0; i < 30; i++ {
		if err := txn.Delete(cf, []byte(fmt.Sprintf("key%03d", i))); err != nil {
			t.Fatalf("Failed to delete: %v", err)
		}
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.Config.TombstoneDensityTrigger != 0.3 || stats.Config.TombstoneDensityMinEntries != 10 {
		t.Fatalf("Density config not stored, got %+v", stats.Config)
	}
	if stats.TombstoneRatio < 0 || stats.MaxSSTDensity < 0 || stats.MaxSSTDensityLevel < 0 {
		t.Fatalf("Unexpected density stats %+v", stats)
	}
	expectAbsent(t, db, cf, "key005")
	expectValue(t, db, cf, "key035", "v35")
}

func TestGetStats(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "stats")
	fillKeys(t, db, cf, 100, "value")

	stats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.UnflushedKeyCount != 100 {
		t.Fatalf("Expected 100 unflushed keys, got %d", stats.UnflushedKeyCount)
	}
	if stats.UserBytesWritten == 0 || stats.WalBytesWritten == 0 {
		t.Fatalf("Expected write counters to move, got %+v", stats)
	}
	if stats.Config.Name != "stats" {
		t.Fatalf("Expected config name stats, got %q", stats.Config.Name)
	}

	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	stats, err = cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	if stats.NumLevels < 1 || len(stats.LevelSizes) != stats.NumLevels || len(stats.LevelNumSSTables) != stats.NumLevels ||
		len(stats.LevelKeyCounts) != stats.NumLevels || len(stats.LevelTombstoneCounts) != stats.NumLevels {
		t.Fatalf("Level slices should have NumLevels entries, got %+v", stats)
	}
	if stats.TotalKeys != 100 || stats.TotalDataSize == 0 || stats.FlushBytesWritten == 0 {
		t.Fatalf("Unexpected stats after flush %+v", stats)
	}
	if stats.AvgKeySize <= 0 || stats.AvgValueSize <= 0 || stats.ReadAmp <= 0 {
		t.Fatalf("Expected positive averages and read amp, got %+v", stats)
	}
	if stats.BtreeTotalNodes == 0 || stats.BtreeMaxHeight == 0 || stats.BtreeAvgHeight <= 0 {
		t.Fatalf("Expected btree figures, got %+v", stats)
	}

	// a read probes the bloom filter, which builds its directory
	expectValue(t, db, cf, "key042", "value42")
	stats, err = cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	t.Logf("filter resident bytes %d", stats.FilterResidentBytes)
}

func TestEstimateCardinalityAndRangeStats(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "planner")
	fillKeys(t, db, cf, 100, "v")

	rs, err := cf.RangeStats([]byte("key000"), []byte("key050"))
	if err != nil {
		t.Fatalf("Failed to get range stats: %v", err)
	}
	if rs.KeysExact && rs.EstimatedKeys != 50 {
		t.Fatalf("An exact count of [key000, key050) should be 50, got %+v", rs)
	}

	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	estimate, err := cf.EstimateCardinality()
	if err != nil {
		t.Fatalf("Failed to estimate cardinality: %v", err)
	}
	if estimate == 0 {
		t.Fatalf("Expected a nonzero cardinality estimate")
	}
	rs, err = cf.RangeStats([]byte("key000"), []byte("key050"))
	if err != nil {
		t.Fatalf("Failed to get range stats: %v", err)
	}
	if rs.SSTablesOverlapping == 0 || rs.EstimatedKeys == 0 {
		t.Fatalf("Expected the flushed range to overlap an sstable, got %+v", rs)
	}
	if rs.KeysExact && rs.EstimatedKeys != 50 {
		t.Fatalf("An exact count should be 50, got %+v", rs)
	}
}

func TestCacheStats(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "cache")
	fillKeys(t, db, cf, 50, "v")
	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	for i := 0; i < 3; i++ {
		expectValue(t, db, cf, "key010", "v10")
	}

	stats, err := db.GetCacheStats()
	if err != nil {
		t.Fatalf("Failed to get cache stats: %v", err)
	}
	if !stats.Enabled || stats.NumPartitions == 0 {
		t.Fatalf("Expected an enabled cache, got %+v", stats)
	}
	if stats.Hits+stats.Misses == 0 {
		t.Fatalf("Expected cache lookups after reads, got %+v", stats)
	}
}

func TestGetDbStats(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "dbstats1")
	createCF(t, db, "dbstats2")
	fillKeys(t, db, cf, 50, "v")

	open := beginTxn(t, db, IsolationRepeatableRead)
	stats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get database stats: %v", err)
	}
	if stats.NumColumnFamilies != 2 || stats.NextCFIndex < 2 {
		t.Fatalf("Expected two column families, got %+v", stats)
	}
	if stats.GlobalSeq == 0 || stats.TxnCommits == 0 || stats.MemtableBytes == 0 {
		t.Fatalf("Expected sequence, commits and memtable bytes, got %+v", stats)
	}
	if stats.ActiveTxnCount < 1 || stats.MinSnapshotSeq > open.ReadSnapshot() {
		t.Fatalf("Expected the open transaction to be counted, got %+v", stats)
	}
	if stats.WalBytesWritten == 0 || stats.UserBytesWritten == 0 {
		t.Fatalf("Expected write counters to move, got %+v", stats)
	}

	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}
	stats, err = db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get database stats: %v", err)
	}
	if stats.FlushCount == 0 || stats.FlushBytesWritten == 0 || stats.TotalSstableCount == 0 || stats.TotalDataSizeBytes == 0 {
		t.Fatalf("Expected flush figures, got %+v", stats)
	}
}

func TestValueLogAndEncodingStats(t *testing.T) {
	config := testConfig(t.TempDir())
	config.ValueSeparationThreshold = 64
	db := openTestDBWith(t, config)
	cfConfig := DefaultColumnFamilyConfig()
	if LZ4Compression.Available() {
		cfConfig.SetCompression(LZ4Compression)
	}
	cf := createCFWith(t, db, "vlog", cfConfig)

	big := bytes.Repeat([]byte("separated-value-"), 64)
	txn := beginTxn(t, db, IsolationReadCommitted)
	for i := 0; i < 20; i++ {
		if err := txn.Put(cf, []byte(fmt.Sprintf("big%02d", i)), big); err != nil {
			t.Fatalf("Failed to put: %v", err)
		}
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}
	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	got, ok := readValue(t, db, cf, "big07")
	if !ok || got != string(big) {
		t.Fatalf("Separated value did not read back")
	}

	stats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get database stats: %v", err)
	}
	if stats.VlogValueCount == 0 || stats.VlogFileSize == 0 || stats.VlogSegmentCount == 0 {
		t.Fatalf("Expected values in the value log, got %+v", stats)
	}

	klog, err := db.GetKlogEncodingStats()
	if err != nil {
		t.Fatalf("Failed to get klog encoding stats: %v", err)
	}
	if len(klog) == 0 {
		t.Fatalf("Expected at least one klog encoding chain")
	}
	vlog, err := db.GetVlogEncodingStats()
	if err != nil {
		t.Fatalf("Failed to get vlog encoding stats: %v", err)
	}
	if len(vlog) == 0 {
		t.Fatalf("Expected at least one vlog encoding chain")
	}
	for _, e := range append(klog, vlog...) {
		if e.StoredBytes == 0 || e.ItemCount == 0 || e.Ratio() <= 0 {
			t.Fatalf("Unexpected encoding stats %+v", e)
		}
		if LZ4Compression.Available() && (len(e.IDs) != 1 || CompressionAlgorithm(e.IDs[0]) != LZ4Compression) {
			t.Fatalf("Expected an lz4 chain, got %v", e.IDs)
		}
	}
	if (EncodingStats{}).Ratio() != 0 {
		t.Fatalf("Ratio of nothing stored should be 0")
	}
}

func TestStallAndIoStats(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "stall")
	fillKeys(t, db, cf, 50, "v")
	if err := retryLocked(t, db.FlushMemtable); err != nil {
		t.Fatalf("Failed to flush: %v", err)
	}

	stalls, err := db.GetStallStats()
	if err != nil {
		t.Fatalf("Failed to get stall stats: %v", err)
	}
	names := map[string]bool{}
	for i, s := range stalls.Reasons {
		name := StallReason(i).String()
		if name == "" || name == "unknown" || names[name] {
			t.Fatalf("Reason %d has a bad name %q", i, name)
		}
		names[name] = true
		if s.MaxUs > s.TotalUs {
			t.Fatalf("Reason %s max %d above total %d", name, s.MaxUs, s.TotalUs)
		}
	}
	if stalls.Reasons[StallWalAppend].Count == 0 {
		t.Fatalf("Expected commits to have waited on the write-ahead log")
	}
	if StallReason(NumStallReasons).String() != "unknown" {
		t.Fatalf("A reason outside the enum should be unknown")
	}

	io, err := db.GetIoStats()
	if err != nil {
		t.Fatalf("Failed to get io stats: %v", err)
	}
	for i := range io.Classes {
		if name := IoClass(i).String(); name == "" || name == "unknown" {
			t.Fatalf("Class %d has a bad name %q", i, name)
		}
	}
	if io.Classes[IoSSTable].Bytes == 0 || io.Classes[IoWal].Ops == 0 {
		t.Fatalf("Expected sstable and wal writes, got %+v", io)
	}
}

func TestStatsWriteAmplification(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "wamp")
	for round := 0; round < 3; round++ {
		fillKeys(t, db, cf, 100, fmt.Sprintf("round-%d-", round))
		if err := retryLocked(t, db.FlushMemtable); err != nil {
			t.Fatalf("Failed to flush: %v", err)
		}
	}
	if err := retryLocked(t, cf.Compact); err != nil {
		t.Fatalf("Failed to compact: %v", err)
	}

	cfStats, err := cf.GetStats()
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	dbStats, err := db.GetDbStats()
	if err != nil {
		t.Fatalf("Failed to get database stats: %v", err)
	}
	if cfStats.UserBytesWritten == 0 || cfStats.FlushBytesWritten == 0 {
		t.Fatalf("Expected family write counters, got %+v", cfStats)
	}
	if cfStats.CompactionBytesWritten == 0 || cfStats.CompactionBytesRead == 0 {
		t.Fatalf("Expected compaction byte counters, got %+v", cfStats)
	}
	if dbStats.UserBytesWritten < cfStats.UserBytesWritten || dbStats.CompactionCount < cfStats.CompactionCount {
		t.Fatalf("Database totals should cover the family, db %+v cf %+v", dbStats, cfStats)
	}
	if dbStats.WalBytesWritten < cfStats.WalBytesWritten {
		t.Fatalf("The measured log bytes should cover the family's attributed share")
	}
}

func TestRaiseOpenFileLimit(t *testing.T) {
	current := RaiseOpenFileLimit(0)
	if current <= 0 {
		t.Fatalf("Expected a positive open-file ceiling, got %d", current)
	}
	after := RaiseOpenFileLimit(current)
	if after < current {
		t.Fatalf("Raising to the current ceiling lowered it from %d to %d", current, after)
	}
}

func TestErrorCodes(t *testing.T) {
	codes := map[int]int{
		ErrSuccess:       0,
		ErrMemory:        -1,
		ErrInvalidArgs:   -2,
		ErrNotFound:      -3,
		ErrIO:            -4,
		ErrCorruption:    -5,
		ErrExists:        -6,
		ErrConflict:      -7,
		ErrTooLarge:      -8,
		ErrMemoryLimit:   -9,
		ErrInvalidDB:     -10,
		ErrUnknown:       -11,
		ErrLocked:        -12,
		ErrReadonly:      -13,
		ErrTxnExpired:    -14,
		ErrNoSpace:       -15,
		ErrTxnAborted:    -16,
		ErrTooOld:        -17,
		ErrRootExecution: -18,
	}
	for code, want := range codes {
		if code != want {
			t.Fatalf("Code %d should be %d", code, want)
		}
		if StrError(code) == "" {
			t.Fatalf("Code %d has no description", code)
		}
	}

	err := errorFromCode(ErrNotFound, "context")
	if !IsNotFound(err) || IsConflict(err) || IsLocked(err) {
		t.Fatalf("Helpers misreport %v", err)
	}
	if !errors.Is(err, &Error{Code: ErrNotFound}) || errors.Is(err, &Error{Code: ErrConflict}) {
		t.Fatalf("errors.Is should match on the code")
	}
	wrapped := fmt.Errorf("outer: %w", err)
	if ErrorCode(wrapped) != ErrNotFound {
		t.Fatalf("ErrorCode should see through wrapping")
	}
	if ErrorCode(nil) != ErrSuccess || ErrorCode(errors.New("plain")) != ErrUnknown {
		t.Fatalf("ErrorCode misreports nil or foreign errors")
	}
	if errorFromCode(ErrSuccess, "x") != nil {
		t.Fatalf("Success should map to a nil error")
	}
	if msg := err.Error(); msg != fmt.Sprintf("context: %s (code: %d)", StrError(ErrNotFound), ErrNotFound) {
		t.Fatalf("Unexpected message %q", msg)
	}
}

func TestUint64KeysOrderBigEndian(t *testing.T) {
	db := openTestDB(t)
	cf := createCF(t, db, "u64")

	values := []uint64{300, 1, 1 << 40, 42, 0}
	txn := beginTxn(t, db, IsolationReadCommitted)
	for _, v := range values {
		key := make([]byte, 8)
		binary.BigEndian.PutUint64(key, v)
		if err := txn.Put(cf, key, []byte("v")); err != nil {
			t.Fatalf("Failed to put: %v", err)
		}
	}
	if err := txn.Commit(); err != nil {
		t.Fatalf("Failed to commit: %v", err)
	}

	readTxn := beginTxn(t, db, IsolationReadCommitted)
	var got []uint64
	for _, k := range scanKeys(t, readTxn, cf) {
		got = append(got, binary.BigEndian.Uint64([]byte(k)))
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	if fmt.Sprint(got) != fmt.Sprint(values) {
		t.Fatalf("Expected memcmp order of big-endian keys %v, got %v", values, got)
	}
}
