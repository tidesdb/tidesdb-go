---
title: TidesDB Go API Reference
description: Go API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-go/blob/master/doc/go.md).

<hr/>

</div>

## Getting Started

The `tidesdb-go` module provides cgo bindings for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. This release (0.10.1) binds **TidesDB 10.3.0**.

### Versioning

The module's minor version follows the TidesDB major version it binds:

| tidesdb-go | TidesDB |
|------------|---------|
| 0.9.x | 9.x |
| 0.10.x | 10.x |

Pick the release that matches the TidesDB library you link:

```bash
go get github.com/tidesdb/tidesdb-go@v0.10.1 # TidesDB 10.x
```

Two constants report what you got:

```go
fmt.Println(tidesdb_go.Version)        // "0.10.1", this module's release
fmt.Println(tidesdb_go.TidesDBVersion) // "10.3.0", the TidesDB release it binds
```

### Prerequisites

The binding links a TidesDB C library installed on the system, so you need:

- Go 1.26 or newer with cgo enabled (`CGO_ENABLED=1`) and a C compiler
- TidesDB 10.3.0 built and installed (headers and library)
- The compression libraries TidesDB was built with (zstd, lz4, snappy by default)

TidesDB refuses to open a database as root on POSIX systems (`ErrRootExecution`), so run your program, and its tests, as an unprivileged user.

### Installing TidesDB

**Debian/Ubuntu**

```bash
sudo apt install -y build-essential cmake pkg-config libzstd-dev liblz4-dev libsnappy-dev
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DTIDESDB_BUILD_TESTS=OFF
cmake --build build --config Release
sudo cmake --install build
sudo ldconfig
```

**macOS**

```bash
brew install cmake zstd lz4 snappy
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DTIDESDB_BUILD_TESTS=OFF -DCMAKE_PREFIX_PATH="$(brew --prefix)"
cmake --build build --config Release
sudo cmake --install build
```

**Windows (MSYS2 MINGW64)**

```bash
pacman -S mingw-w64-x86_64-gcc mingw-w64-x86_64-cmake mingw-w64-x86_64-make \
          mingw-w64-x86_64-pkgconf mingw-w64-x86_64-zstd mingw-w64-x86_64-lz4 \
          mingw-w64-x86_64-snappy mingw-w64-x86_64-go
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -G "MinGW Makefiles" -DCMAKE_MAKE_PROGRAM=mingw32-make -DCMAKE_PREFIX_PATH=/mingw64 \
      -DTIDESDB_BUILD_TESTS=OFF -S . -B build
cmake --build build --config Release
cmake --install build --prefix /mingw64
```

Each codec is a CMake option (`-DTIDESDB_WITH_ZSTD`, `-DTIDESDB_WITH_LZ4`, `-DTIDESDB_WITH_SNAPPY`). A build without one still defines its `CompressionAlgorithm`, and `Available()` reports what the linked library supports (see [Compression](#compression)).

### Installing the Module

```bash
go get github.com/tidesdb/tidesdb-go
```

```go
import tidesdb_go "github.com/tidesdb/tidesdb-go"
```

The package links `-ltidesdb` from the default search paths (plus `/opt/homebrew` and `/usr/local` on macOS and `/mingw64` on Windows). For a TidesDB installed under another prefix, point cgo and the loader at it:

```bash
export CGO_CFLAGS="-I/custom/prefix/include"
export CGO_LDFLAGS="-L/custom/prefix/lib"
export LD_LIBRARY_PATH="/custom/prefix/lib"   # DYLD_LIBRARY_PATH on macOS
go build ./...
```

Make sure an older TidesDB installed elsewhere (for example a 9.x in `/usr/local`) is not picked up instead. `ldd` on the built binary shows which `libtidesdb` it loads.

### Upgrading from TidesDB 9 (tidesdb-go 0.9.x)

TidesDB 10 is a new major version. It cannot open a database written by TidesDB 9, and there is no migration tool: to keep your data, read it out with a program built against tidesdb-go 0.9.x and TidesDB 9, and write it into a new database with a program built against this release and TidesDB 10. Both link a library exporting the same `tidesdb_*` symbols, so they cannot be linked into one binary; use two programs, for example one that exports every key and value to a file and one that imports it. Commit large imports in batches rather than in one transaction.

The API changed with the engine as well; see [Migrating from 0.9.x](#migrating-from-09x) for the full list.

## Usage

### Opening and Closing a Database

```go
package main

import (
	"log"

	tidesdb_go "github.com/tidesdb/tidesdb-go"
)

func main() {
	config := tidesdb_go.DefaultConfig()
	config.DBPath = "./mydb"
	config.NumFlushThreads = 2
	config.NumCompactionThreads = 2
	config.LogLevel = tidesdb_go.LogWarn
	config.BlockCacheSize = 64 * 1024 * 1024
	config.MaxOpenSSTables = 256
	config.MemtableWriteBufferSize = 64 * 1024 * 1024
	config.MemtableSyncMode = tidesdb_go.SyncInterval
	config.MemtableSyncIntervalUs = 100_000

	db, err := tidesdb_go.Open(config)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
}
```

`DefaultConfig()` fills every field from the C library's defaults (`tidesdb_default_config()`), so start from it and change what you need. See the [Database Configuration Reference](#database-configuration-reference) for every field.

A database directory can be open in only one handle at a time. Opening it again, from this process or another, fails with `ErrLocked`:

```go
if _, err := tidesdb_go.Open(config); tidesdb_go.IsLocked(err) {
	log.Println("already open")
}
```

`Close` flushes and closes the database. Free every transaction, iterator and snapshot first, and make sure no other goroutine is inside a call on the database. Closing twice does nothing.

### Column Families

Column families are isolated key spaces with their own configuration. They share the database's memtable, write-ahead log, value log and block cache.

#### Creating and Getting

```go
if err := db.CreateColumnFamily("users", tidesdb_go.DefaultColumnFamilyConfig()); err != nil {
	log.Fatal(err)
}

cfConfig := tidesdb_go.DefaultColumnFamilyConfig()
cfConfig.LevelSizeRatio = 10
cfConfig.EnableBloomFilter = true
cfConfig.BloomFPR = 0.01
cfConfig.DefaultIsolationLevel = tidesdb_go.IsolationSnapshot
if err := db.CreateColumnFamily("orders", cfConfig); err != nil {
	log.Fatal(err)
}

users, err := db.GetColumnFamily("users")
if err != nil {
	log.Fatal(err)
}
fmt.Println("handle for", users.Name())
```

`CreateColumnFamily` returns `ErrExists` if the name is taken; the `name` argument is authoritative and `ColumnFamilyConfig.Name` is ignored. `GetColumnFamily` returns an error carrying `ErrNotFound` if the family does not exist. A `*ColumnFamily` is safe for concurrent use.

#### Listing

```go
names, err := db.ListColumnFamilies()
if err != nil {
	log.Fatal(err)
}
for _, name := range names {
	fmt.Println(name)
}
```

#### Renaming

```go
err := db.RenameColumnFamily("old_name", "new_name")
```

The family is renamed in place, so existing handles stay valid and keep referring to it, but `Name()` keeps reporting the name the handle was looked up by; `cf.GetStats()` reports the current one in `Config.Name`. The shared memtable is flushed first. Renaming onto a taken name returns `ErrExists`; `ErrLocked` means the family stayed under compaction for the whole quiesce window, so retry.

#### Cloning

```go
err := db.CloneColumnFamily("users", "users_copy")
```

The clone is a point-in-time copy: everything written to the source before the call is included, later writes are not. Cloning a missing source returns `ErrNotFound`; cloning onto an existing name returns `ErrExists`. A commit hook on the source is not copied.

#### Dropping

```go
err := db.DropColumnFamily("scratch")
```

Dropping deletes all of the family's data and cannot be undone. Every `*ColumnFamily` handle for it is invalid afterwards, so stop using them first. A commit hook installed on the family is removed with it.

### Reading and Writing

All reads and writes go through a transaction. Writes are buffered until `Commit`. Always `Free` a transaction when done; freeing an uncommitted transaction rolls it back.

#### Writing Data

```go
cf, err := db.GetColumnFamily("my_cf")
if err != nil {
	log.Fatal(err)
}

txn, err := db.BeginTxn()
if err != nil {
	log.Fatal(err)
}
defer txn.Free()

if err := txn.Put(cf, []byte("key"), []byte("value")); err != nil {
	log.Fatal(err)
}
if err := txn.Put(cf, []byte("empty"), nil); err != nil { // empty values are allowed
	log.Fatal(err)
}
if err := txn.Commit(); err != nil {
	log.Fatal(err)
}
```

`Put` writes a key that never expires. Keys must be non-empty (an empty key is rejected with `ErrInvalidArgs`). An empty value is allowed and is distinct from an absent key: reads return it as an empty, non-nil slice.

#### Writing with TTL

```go
txn.PutWithTTL(cf, []byte("session:abc"), []byte("token"), time.Minute)
```

The lifetime is relative. It is rounded up to whole seconds and converted to an absolute deadline when the write is buffered, so `time.Millisecond` lives about one second. A TTL of zero or less is rejected with `ErrInvalidArgs`. Once the deadline passes, the committed key reads as absent. Deadlines are checked against the engine's one-second clock, so expiry can land a little after the nominal deadline.

#### Reading Data

```go
value, err := txn.Get(cf, []byte("key"))
switch {
case err == nil:
	fmt.Println(string(value))
case tidesdb_go.IsNotFound(err):
	fmt.Println("not found")
default:
	log.Fatal(err)
}
```

`Get` returns an error carrying `ErrNotFound` when the key is absent, deleted or expired. A transaction reads its own uncommitted writes, including its own deletes and range deletes.

| Method | Returns | Conflict tracking |
|--------|---------|-------------------|
| `Get(cf, key)` | `([]byte, error)` | Records the read for conflict detection |
| `GetNoTrack(cf, key)` | `([]byte, error)` | Does not record the read |
| `Contains(cf, key)` | `(bool, error)`, `false, nil` when absent | Does not record the read |
| `GetTTL(cf, key)` | `(int64, error)`, the absolute expiry in Unix seconds, `NoExpiry` (-1) if it never expires, `ErrNotFound` if absent | Records the read for conflict detection |
| `GetLatest(cf, key)` | `(value []byte, seq uint64, err error)`, see [Reading the Latest Version](#reading-the-latest-version) | Reads past the snapshot |

Reads are only recorded at `IsolationRepeatableRead` and `IsolationSerializable`; at weaker levels nothing is tracked. `GetNoTrack` and `Contains` are meant for existence probes, such as uniqueness checks, that should not add to the transaction's read set.

Any read can return `ErrLocked` when compaction or descriptor pressure left it unservable. That is transient contention, never absence: retry the read.

```go
ok, err := txn.Contains(cf, []byte("user:42"))
if err == nil && !ok {
	fmt.Println("free")
}
if expiresAt, err := txn.GetTTL(cf, []byte("session:abc")); err == nil && expiresAt != tidesdb_go.NoExpiry {
	fmt.Println("expires at unix time", expiresAt)
}
```

#### Reading the Latest Version

At `IsolationSnapshot` a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can instead read the newest committed version and have the write checked from there.

| Method | Description |
|--------|-------------|
| `GetLatest(cf, key)` | The newest committed value and the sequence to pass to `SetWriteBase`. The sequence is returned for an absent key too, alongside an error carrying `ErrNotFound`. The transaction's own write is returned as in `Get`. Below `IsolationSnapshot` this is `Get` with a sequence of 0 |
| `SetWriteBase(cf, key, base)` | Checks the write of `key` at commit against versions committed after `base` instead of after the snapshot. Below `IsolationSnapshot` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `GetLatest` of the key, and a rollback to a savepoint drops the bases noted after it. A base is also valid for a key every writer commits together with such a key, such as a row's index entries. A base above what has committed returns `ErrInvalidArgs`, and `ErrMemory` aborts the transaction. A commit later than the base still conflicts.

```go
txn, _ := db.BeginTxnWithIsolation(tidesdb_go.IsolationSnapshot)
defer txn.Free()

// the caller already holds its own lock on row:7
current, seq, err := txn.GetLatest(cf, []byte("row:7"))
if err != nil && !tidesdb_go.IsNotFound(err) {
	log.Fatal(err)
}
next := byte(1)
if err == nil {
	next = current[0] + 1
}
txn.Put(cf, []byte("row:7"), []byte{next})
txn.SetWriteBase(cf, []byte("row:7"), seq)
err = txn.Commit()
```

#### Deleting Data

```go
txn.Delete(cf, []byte("key"))
```

#### Single-Delete

`SingleDelete` writes a tombstone that reads the same as `Delete`, but lets compaction drop the put and the tombstone together:

```go
txn.SingleDelete(cf, []byte("once"))
```

You promise the key was put **at most once** since its previous single-delete (or since it was created). The engine does not verify this; breaking the contract can leave older puts visible. When in doubt, use `Delete`.

#### Range and Prefix Deletes

```go
txn.DeleteRange(cf, []byte("b"), []byte("d")) // every key in [b, d)
txn.DeleteRange(cf, []byte("x"), nil)         // every key from x to the end of the family
txn.DeletePrefix(cf, []byte("user:"))         // every key beginning with user:
```

A range or prefix delete costs one entry however many keys it covers. It covers keys written before it, not merely the keys present when it is called, and a newer write inside the range survives it. The lower bound (or prefix) must be non-empty and each bound is at most `MaxRangeBoundSize` (256) bytes. Pass `nil` for no upper bound; a non-nil empty upper bound is rejected with `ErrInvalidArgs`, because the library would otherwise read it as no bound at all. The covered keys stay on disk until a compaction rewrites the range.

At `IsolationSnapshot` and above the commit is refused with `ErrConflict` when a key in the range was written after the transaction's snapshot.

#### Multi-Column-Family Transactions

A transaction can write to several column families and commits them atomically:

```go
txn.Put(users, []byte("u1"), []byte("alice"))
txn.Put(orders, []byte("o1"), []byte("u1"))
err := txn.Commit()
```

#### Rollback

```go
txn.Put(cf, []byte("k"), []byte("v"))
txn.Rollback() // nothing is written
```

Freeing a transaction without committing also rolls it back.

### Transactions

#### Isolation Levels

```go
txn, err := db.BeginTxnWithIsolation(tidesdb_go.IsolationSerializable)
```

| Level | Behavior |
|-------|----------|
| `IsolationReadUncommitted` | Every version is visible, including sequences still in progress |
| `IsolationReadCommitted` | The newest committed version, re-read on every operation (default) |
| `IsolationRepeatableRead` | Frozen snapshot; commit validates that every key read is unchanged and that no key appeared inside a scanned range |
| `IsolationSnapshot` | Frozen snapshot; commit claims each written key first-committer-wins |
| `IsolationSerializable` | Both of the checks above |

`BeginTxn()` uses `IsolationReadCommitted`. `BeginTxnCF(cf)` uses the column family's configured `DefaultIsolationLevel`:

```go
cfConfig := tidesdb_go.DefaultColumnFamilyConfig()
cfConfig.DefaultIsolationLevel = tidesdb_go.IsolationRepeatableRead
db.CreateColumnFamily("rr", cfConfig)
rr, _ := db.GetColumnFamily("rr")
txn, err := db.BeginTxnCF(rr) // repeatable read
```

#### Handling Conflicts

`Commit` returns `ErrConflict` when another transaction committed a conflicting write first. Even at `IsolationReadCommitted`, a commit is refused with `ErrConflict` if it writes a key that a prepared but not yet resolved two-phase transaction read. The transaction is finished either way; retry the whole transaction:

```go
for {
	txn, err := db.BeginTxnWithIsolation(tidesdb_go.IsolationSnapshot)
	if err != nil {
		return err
	}
	var n uint64
	if v, err := txn.Get(cf, []byte("counter")); err == nil {
		n = binary.BigEndian.Uint64(v)
	} else if !tidesdb_go.IsNotFound(err) {
		txn.Free()
		return err
	}
	next := make([]byte, 8)
	binary.BigEndian.PutUint64(next, n+1)
	txn.Put(cf, []byte("counter"), next)
	err = txn.Commit()
	txn.Free()
	if err == nil {
		break
	}
	if !tidesdb_go.IsConflict(err) && !tidesdb_go.IsLocked(err) {
		return err
	}
}
```

A commit that returns `ErrLocked` was held behind a backup past the wait bound and has aborted its transaction, exactly as a conflict does, so it is retried the same way. `DbStats.TxnConflicts` counts commits and prepares refused with a conflict.

#### Savepoints

```go
txn.Put(cf, []byte("key1"), []byte("value1"))

txn.Savepoint("sp1")
txn.Put(cf, []byte("key2"), []byte("value2"))

// key2 is discarded, key1 remains
txn.RollbackToSavepoint("sp1")

txn.Savepoint("sp2")
txn.ReleaseSavepoint("sp2") // forget it without rolling back

txn.Put(cf, []byte("key3"), []byte("value3"))
txn.Commit() // writes key1 and key3
```

Rolling back to or releasing a savepoint that does not exist returns `ErrNotFound`.

#### Transaction Reset

`Reset` discards a transaction's state, committed or not, and begins it again at a new isolation level and a fresh snapshot, detaching any iterator still open under it. A level outside the `Isolation` constants returns `ErrInvalidArgs` and leaves the transaction as it was, and `BeginTxnWithIsolation` refuses one the same way:

```go
txn.Put(cf, []byte("a"), []byte("1"))
txn.Commit()

txn.Reset(tidesdb_go.IsolationSerializable)
txn.Put(cf, []byte("b"), []byte("2"))
txn.Commit()
```

#### Transaction State

```go
state, err := txn.State()
fmt.Println(state) // active, prepared, committed or aborted
```

| `TxnState` | Meaning |
|------------|---------|
| `TxnActive` | Buffering writes, not yet resolved |
| `TxnPrepared` | Durably prepared under an xid, awaiting commit or rollback |
| `TxnCommitted` | Committed and applied |
| `TxnAborted` | Rolled back, aborted or expired |

#### Timeouts

A transaction can be bounded in time, either for every transaction with `Config.TxnTimeoutSeconds`, or for one transaction with `SetTimeout`, which overrides the database default:

```go
txn.SetTimeout(5 * time.Second) // measured from this call
txn.Put(cf, []byte("k"), []byte("v"))

// ... later ...
if err := txn.Commit(); tidesdb_go.ErrorCode(err) == tidesdb_go.ErrTxnExpired {
	log.Println("took too long")
}

txn.SetTimeout(0) // clears the timeout
```

The transaction is not aborted in the background: its next operation notices the deadline and fails with `ErrTxnExpired`. Sub-second timeouts round up to one second. `SetTimeout(0)` removes the timeout altogether; it does not fall back to `Config.TxnTimeoutSeconds`. Deadlines are checked against the engine's one-second clock, so expiry can land up to about two seconds after the nominal deadline.

#### Aborting from Another Goroutine

A transaction must be used from one goroutine at a time, with one exception: `RequestAbort` may be called from any goroutine, even while the owner is using the transaction or freeing it.

```go
go func() {
	txn.RequestAbort()
}()

err := txn.Commit() // ErrTxnAborted once the request has landed
```

`RequestAbort` only sets a flag: the owning goroutine's next operation on the transaction, `Commit` included, aborts it and returns `ErrTxnAborted`, which is distinct from the engine's own `ErrConflict`. A request that lands just after the owner's check lets the operation in progress finish and stops the next one. A transaction that has already prepared is not affected, and a request on a resolved or freed transaction does nothing.

### Snapshots and Point-in-Time Reads

#### Snapshots

A `Snapshot` names a point in time that transactions can read at:

```go
snap, err := db.Snapshot()
if err != nil {
	log.Fatal(err)
}
defer snap.Release()
fmt.Println("snapshot at sequence", snap.Seq())

// ... more writes happen ...

old, err := db.BeginTxnAtSnapshot(snap)
if err != nil {
	log.Fatal(err)
}
defer old.Free()
value, err := old.Get(cf, []byte("k")) // value as of the snapshot
```

The transaction reads at the snapshot's sequence. Free every transaction begun at a snapshot before releasing it. While a snapshot lives, the versions it can see are protected from compaction, which costs the same as a long-running transaction, so release it as soon as the point in time is no longer needed.

#### Reading at a Sequence Number

Every transaction reads below a sequence ceiling, returned by `ReadSnapshot`:

- the maximum `uint64` for `IsolationReadUncommitted`
- the current sequence for `IsolationReadCommitted`
- the sequence frozen at begin for `IsolationRepeatableRead` and stronger

That sequence can be used later to begin a transaction that reads at the same point:

```go
holder, _ := db.BeginTxnWithIsolation(tidesdb_go.IsolationRepeatableRead)
defer holder.Free()
seq := holder.ReadSnapshot()

// ... more writes happen ...

at, err := db.BeginTxnAtSeq(seq)
if err != nil {
	log.Fatal(err) // ErrTooOld once compaction discarded what seq resolves to
}
defer at.Free()
value, err := at.Get(cf, []byte("k"))
```

`BeginTxnAtSeq` returns `ErrTooOld` once compaction has discarded the versions that sequence resolves to. A sequence stays readable only while an open transaction or a `Snapshot` holds it. `OldestReadableSeq()` is the oldest sequence it still accepts; it only rises while the database is open, and it is not persisted, so do not keep sequence numbers across a restart and expect `ErrTooOld` to protect you.

### Two-Phase Commit

`Prepare` runs the commit's conflict checks and durably logs the write batch under a transaction id (`xid`), leaving the writes invisible until `CommitPrepared` or `RollbackPrepared`:

```go
txn.Put(cf, []byte("k"), []byte("v"))

if err := txn.Prepare([]byte("xid-1")); err != nil {
	log.Fatal(err)
}

// ... coordinator decides ...
err := txn.CommitPrepared() // or txn.RollbackPrepared()
```

The xid must be non-empty. `CommitPrepared` on a transaction that was not prepared returns `ErrInvalidArgs`. A transient failure in `CommitPrepared`, `ErrLocked` behind a backup included, leaves the transaction prepared so the call can be retried. A `Prepare` that returns `ErrLocked` has aborted the transaction, as a conflict does.

#### Recovering Prepared Transactions

Freeing a prepared transaction without resolving it leaves it in doubt on disk. After the next open, `RecoverPrepared` lists every such transaction as a `PreparedTxn{Xid, Txn}`, with `Txn` in the `TxnPrepared` state:

```go
prepared, err := db.RecoverPrepared()
if err != nil {
	log.Fatal(err)
}
for _, p := range prepared {
	if shouldCommit(p.Xid) { // your coordinator's decision for this xid
		err = p.Txn.CommitPrepared()
	} else {
		err = p.Txn.RollbackPrepared()
	}
	p.Txn.Free()
}
```

The set is fixed when the database opens: calling `RecoverPrepared` again before reopening lists the same transactions, including ones already resolved. Resolve each entry once; committing a stale entry applies its batch again, over any newer writes.

### Iterating Over Data

Iterators are bidirectional cursors over a column family at the transaction's snapshot. Positioning calls (`SeekToFirst`, `SeekToLast`, `Seek`, `SeekForPrev`, `Next`, `Prev`) succeed when they run off either end; check `Valid()` to see whether the iterator is on an entry. `Seek` and `SeekForPrev` with an empty key fail with `ErrInvalidArgs`. Any call can return `ErrLocked`, which means the position did not move and the call should be retried.

#### Forward Iteration

```go
iter, err := txn.NewIterator(cf)
if err != nil {
	log.Fatal(err)
}
defer iter.Free()

iter.SeekToFirst()
for iter.Valid() {
	key, value, err := iter.KeyValue()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s = %s\n", key, value)
	if err := iter.Next(); err != nil {
		log.Fatal(err)
	}
}
```

#### Backward Iteration

```go
iter.SeekToLast()
for iter.Valid() {
	key, _ := iter.Key()
	fmt.Println(string(key))
	iter.Prev()
}
```

#### Seek Operations

```go
// first key >= user:
iter.Seek([]byte("user:"))
for iter.Valid() {
	key, _ := iter.Key()
	if !bytes.HasPrefix(key, []byte("user:")) {
		break
	}
	fmt.Println(string(key))
	iter.Next()
}

// last key <= m
iter.SeekForPrev([]byte("m"))
```

#### Iterator Methods

| Method | Description |
|--------|-------------|
| `SeekToFirst()` | Position at the first key |
| `SeekToLast()` | Position at the last key |
| `Seek(key)` | Position at the first key >= `key` |
| `SeekForPrev(key)` | Position at the last key <= `key` |
| `Next()` / `Prev()` | Move to the next / previous entry |
| `Valid()` | Whether the iterator is on an entry |
| `Key()` | `([]byte, error)`, the current key |
| `Value()` | `([]byte, error)`, the current value |
| `KeyValue()` | `([]byte, []byte, error)`, both in one call |
| `TTL()` | `(int64, error)`, the current entry's absolute expiry in Unix seconds, `NoExpiry` if it never expires |
| `Free()` | Release the iterator |

Calling `Key()`, `Value()`, `KeyValue()` or `TTL()` when the iterator is not valid returns an error carrying `ErrNotFound`.

#### Range Iterators

`NewRangeIterator(cf, lower, upper)` only opens the sstables whose key range meets `[lower, upper]`, which is much cheaper than `NewIterator` for a narrow scan of a large family:

```go
iter, err := txn.NewRangeIterator(cf, []byte("k010"), []byte("k019"))
if err != nil {
	log.Fatal(err)
}
defer iter.Free()

iter.Seek([]byte("k010"))
for iter.Valid() {
	key, _ := iter.Key()
	if bytes.Compare(key, []byte("k019")) > 0 {
		break // stop at the upper bound yourself
	}
	fmt.Println(string(key))
	iter.Next()
}
```

The range is a promise, not a fence: results are only defined inside it, and seeking or stepping outside it may report a key that exists as absent. Seek inside the range and stop at the bound yourself. Both bounds must be non-empty.

#### Iterators and Commit

Free an iterator before committing its transaction. At `IsolationRepeatableRead` and `IsolationSerializable` freeing it is also what records the scanned range for conflict detection, so a commit after a scan is refused with `ErrConflict` if another transaction put a key inside it meanwhile.

Freeing or resetting the transaction detaches every iterator still open under it: `Valid()` then reports `false`, every other call returns `ErrInvalidArgs`, and `Free` is all that is left to do with it.

### Commit Hooks (Change Data Capture)

A commit hook is a callback that receives every committed batch for a column family:

```go
var mu sync.Mutex
var captured []tidesdb_go.CommitOp

err := cf.SetCommitHook(func(ops []tidesdb_go.CommitOp, commitSeq uint64) int {
	mu.Lock()
	defer mu.Unlock()
	for _, op := range ops {
		switch {
		case op.RangeEnd != nil:
			fmt.Printf("[%d] delete [%s, %s)\n", commitSeq, op.Key, op.RangeEnd)
		case op.IsDelete:
			fmt.Printf("[%d] delete %s\n", commitSeq, op.Key)
		default:
			fmt.Printf("[%d] put %s = %s (expires %d)\n", commitSeq, op.Key, op.Value, op.TTL)
		}
	}
	captured = append(captured, ops...)
	return 0 // non-zero reports a failure
})

// ... commits ...

cf.ClearCommitHook()
```

`CommitOp` fields:

| Field | Type | Description |
|-------|------|-------------|
| `Key` | `[]byte` | The key, or the inclusive lower bound of a range delete |
| `Value` | `[]byte` | The value; `nil` for every kind of delete |
| `RangeEnd` | `[]byte` | The exclusive upper bound of a range or prefix delete (every key in `[Key, RangeEnd)` was deleted); `nil` otherwise |
| `TTL` | `int64` | Absolute expiry in Unix seconds as the engine stored it (not the duration passed to `PutWithTTL`); `NoExpiry` if it never expires |
| `IsDelete` | `bool` | Whether this is a delete (point, range or prefix) |

How each write arrives:

| Write | `Key` | `Value` | `RangeEnd` | `IsDelete` |
|-------|-------|---------|------------|------------|
| `Put`, `PutWithTTL` | the key | the value | `nil` | `false` |
| `Delete`, `SingleDelete` | the key | `nil` | `nil` | `true` |
| `DeleteRange(lo, hi)` | `lo` | `nil` | `hi` | `true` |
| `DeletePrefix(p)` | `p` | `nil` | the first key past `p`, e.g. `user;` for `user:` | `true` |
| `DeleteRange(lo, nil)` | `lo` | `nil` | `nil` | `true` |

Behavior:

- The hook fires synchronously on the committing goroutine after every `Commit` (and every `CommitPrepared`) that touches the family, with the family's whole batch, once the commit is logged, applied and visible. A `Prepare` does not fire it. It is not a durability signal: under `SyncNone` or `SyncInterval` the write-ahead log may not be on disk yet.
- Each commit gets a larger `commitSeq` than the one before it, but commits on different goroutines may run the hook concurrently, so calls can arrive out of `commitSeq` order and the hook must be safe for concurrent use.
- A range delete with no upper bound (and a prefix delete of a prefix made only of `0xFF` bytes, which has no key past it) arrives exactly like a point delete of its lower bound: the C library passes nothing that tells them apart. A `SingleDelete` arrives like a `Delete`.
- A non-zero return is logged by the engine but does not undo the commit. A panic in the hook is recovered and counts as a failure.
- The hook belongs to the column family, not the handle. `SetCommitHook` replaces any existing hook, and `SetCommitHook(nil)` is the same as `ClearCommitHook`. A hook stays installed until it is replaced, cleared, the family is dropped or the database is closed.
- The ops are copied, so they are safe to retain after the hook returns.

## Maintenance

### Memtable Flush

The memtable is shared by every column family, so flushing is a database operation:

```go
if err := db.FlushMemtable(); err != nil {
	log.Fatal(err)
}
if db.IsFlushing() {
	fmt.Println("a flush is in progress")
}
```

`FlushMemtable` rotates the memtable and waits a bounded time for the immutable queue to drain, returning `ErrLocked` if it has not; the flush itself carries on. `IsFlushing` is true while an immutable memtable is queued or being flushed.

### Compaction

```go
// one forced compaction pass, merging even when no trigger is due
if err := cf.Compact(); tidesdb_go.IsLocked(err) {
	fmt.Println("a compaction is already running")
}

// compact every sstable overlapping [a, n)
cf.CompactRange([]byte("a"), []byte("n"))

// from m to the end
cf.CompactRange([]byte("m"), nil)

if cf.IsCompacting() {
	fmt.Println("compaction in progress")
}
```

Both calls run synchronously on the calling goroutine, and both return `ErrLocked` without waiting if the family is already compacting or being reconfigured or renamed; the work asked for is usually already under way, so retry later. `CompactRange` also returns `ErrLocked` if the sstable layout changes while it plans. `CompactRange(nil, nil)` is rejected with `ErrInvalidArgs`; use `Compact()` instead.

### WAL Sync

```go
err := db.SyncWal()
```

Forces an fsync of the write-ahead log, for explicit durability control under `SyncNone` or `SyncInterval`.

### Checkpoint

```go
err := db.Checkpoint()
```

`Checkpoint` is a durability barrier in the live database: it flushes the memtable to L1, then forces the value log, write-ahead log and manifest to disk regardless of the configured sync mode. It does not write a copy anywhere; use `Backup` for that. It returns `ErrLocked` if the flush it begins with could not drain the immutable queue.

### Backup

```go
if err := db.Backup("./mydb-backup"); err != nil {
	log.Fatal(err)
}

// the backup is a regular database directory
config := tidesdb_go.DefaultConfig()
config.DBPath = "./mydb-backup"
restored, err := tidesdb_go.Open(config)
```

Writes a consistent, directly openable copy of the database into the directory, which must be absent or empty; a non-empty directory is refused.

The backup cuts between complete transactions, so it briefly holds commits while it drains in-flight writes and captures the manifest; writes resume before the data files are copied. A `Commit` or `Prepare` held past the wait bound returns `ErrLocked` and has aborted its transaction, as a conflict does, so the whole transaction is what is retried. A `CommitPrepared` held the same way leaves the transaction prepared and can be called again. `Backup` itself returns `ErrLocked` when a family would not come free.

### Runtime Configuration Updates

```go
stats, err := cf.GetStats()
if err != nil {
	log.Fatal(err)
}
updated := stats.Config
updated.L1FileCountTrigger = 8
updated.BloomFPR = 0.005
err = cf.UpdateRuntimeConfig(updated, true) // true persists to the manifest
```

Every `ColumnFamilyConfig` field can be changed at runtime, since keys are always ordered byte-wise and sstables stay mergeable. With `persistToDisk` true the configuration is written to the manifest; with false it lasts until the database is reopened. Start from `cf.GetStats()` to change one field and keep the rest. `Name` is ignored.

The update returns `ErrLocked` without waiting if the family is compacting or under another reconfiguration or rename. The new configuration is validated as on create; `ErrInvalidArgs` means, for example, a `LevelSizeRatio` below 2, a `MinLevels` of 0 or less, a `BloomFPR` outside `(0, 1)` with bloom filters enabled, a `TombstoneDensityTrigger` outside `[0, 1]`, or an encoding pipeline longer than `MaxEncodingPipeline`.

### Open File Limit

```go
ceiling := tidesdb_go.RaiseOpenFileLimit(8192)
fmt.Println("open-file ceiling is now", ceiling)

config := tidesdb_go.DefaultConfig()
config.DBPath = "./mydb"
config.MaxOpenSSTables = 4096
db, err := tidesdb_go.Open(config)
```

TidesDB reads the process's open-file ceiling at open and lowers `MaxOpenSSTables` to fit it. `RaiseOpenFileLimit(desired)` raises the ceiling toward `desired` and returns the ceiling in effect afterwards; call it before `Open`. Passing 0 or a negative value only reports the current ceiling. A failed or partial raise is not an error.

## Statistics

### Column Family Statistics

```go
stats, err := cf.GetStats()
if err != nil {
	log.Fatal(err)
}
fmt.Println("levels:", stats.NumLevels)
fmt.Println("keys:", stats.TotalKeys, "unflushed:", stats.UnflushedKeyCount)
fmt.Println("read amp:", stats.ReadAmp)
for i, size := range stats.LevelSizes {
	fmt.Printf("L%d: %d bytes, %d sstables, %d keys\n",
		i+1, size, stats.LevelNumSSTables[i], stats.LevelKeyCounts[i])
}
```

`CfStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `NumLevels` | `int` | Deepest level that currently holds an sstable (0 for a family with nothing flushed) |
| `Config` | `ColumnFamilyConfig` | A copy of the column family configuration; `Config.Name` is the current name |
| `LevelSizes` | `[]uint64` | On-disk size of each level; index 0 is L1 |
| `LevelNumSSTables` | `[]int` | Sstable count of each level |
| `LevelKeyCounts` | `[]uint64` | Key count of each level |
| `LevelTombstoneCounts` | `[]uint64` | Tombstone count of each level |
| `TotalKeys` | `uint64` | Sum of each sstable's distinct key count |
| `TotalDataSize` | `uint64` | The family's own on-disk size (sum of its key logs); separated values are counted in `DbStats.VlogFileSize` |
| `AvgKeySize` | `float64` | Average key length in bytes |
| `AvgValueSize` | `float64` | Average value length in bytes |
| `ReadAmp` | `float64` | Point-lookup read amplification (sstables a worst-case get may probe) |
| `BtreeTotalNodes` | `uint64` | Total btree nodes |
| `BtreeMaxHeight` | `uint32` | Maximum btree height |
| `BtreeAvgHeight` | `float64` | Average btree height |
| `TotalTombstones` | `uint64` | Total tombstones across every sstable |
| `TombstoneRatio` | `float64` | `TotalTombstones / TotalKeys` |
| `MaxSSTDensity` | `float64` | Worst per-sstable tombstone density observed |
| `MaxSSTDensityLevel` | `int` | 1-based level of `MaxSSTDensity`, 0 if none |
| `WalBytesWritten` | `uint64` | This family's attributed share of write-ahead log bytes |
| `FlushBytesWritten` | `uint64` | On-disk bytes this family's flushes wrote |
| `CompactionBytesWritten` | `uint64` | On-disk bytes this family's compactions wrote |
| `CompactionBytesRead` | `uint64` | On-disk bytes this family's compactions read |
| `UserBytesWritten` | `uint64` | Logical key+value bytes committed to this family |
| `CompactionCount` | `uint64` | Compactions this family has run |
| `UnflushedKeyCount` | `uint64` | Distinct keys still only in the shared memtables |
| `FilterResidentBytes` | `uint64` | Memory held by this family's bloom filter directories outside the block cache |

The `Level*` slices all have `NumLevels` entries. Memtable figures are database-level and live in `DbStats`. `GetStats` returns `ErrLocked` when descriptor pressure kept a level from being read.

### Cardinality and Range Statistics

```go
distinct, err := cf.EstimateCardinality()

rs, err := cf.RangeStats([]byte("k000"), []byte("k100")) // [keyA, keyB)
fmt.Println(rs.SSTablesOverlapping, "sorted runs,", rs.EstimatedKeys, "keys, exact:", rs.KeysExact)
```

`RangeStats` describes the key range `[keyA, keyB)` for a query planner. The count includes what is still in the memtables. A range small enough to walk is counted exactly; a wider one is estimated from sstable metadata.

| Field | Type | Description |
|-------|------|-------------|
| `SSTablesOverlapping` | `uint64` | Sorted runs a scan of the range would merge |
| `EstimatedKeys` | `uint64` | Live keys the range holds |
| `KeysExact` | `bool` | Whether `EstimatedKeys` was counted exactly rather than estimated |

### Database Statistics

```go
s, err := db.GetDbStats()
fmt.Println("column families:", s.NumColumnFamilies)
fmt.Println("sequence:", s.GlobalSeq)
fmt.Println("commits:", s.TxnCommits, "conflicts:", s.TxnConflicts)
fmt.Println("memtable:", s.MemtableBytes, "bytes, flushing:", s.IsFlushing)
fmt.Println("vlog:", s.VlogFileSize, "bytes in", s.VlogSegmentCount, "segments")
```

`DbStats` fields:

| Field | Type | Description |
|-------|------|-------------|
| `NumColumnFamilies` | `int` | Number of column families |
| `ImmutableMemtableCount` | `int` | Immutable memtables awaiting flush (the L0 queue depth) |
| `CompactionPendingCount` | `int` | Compaction jobs queued |
| `TotalSstableCount` | `int` | Total sstables across every column family and level |
| `TotalDataSizeBytes` | `uint64` | On-disk key-log bytes across every column family |
| `NumOpenSstables` | `int` | Currently open sstable file handles |
| `GlobalSeq` | `uint64` | Current global sequence number (the MVCC clock) |
| `MinSnapshotSeq` | `uint64` | Oldest frozen snapshot any live transaction holds |
| `ActiveTxnCount` | `int` | Live registered transactions (read committed and stronger) |
| `TxnMemoryBytes` | `int64` | Bytes held by in-flight transactions |
| `TxnCommits` | `uint64` | Transactions committed since open |
| `TxnConflicts` | `uint64` | Commits and prepares refused with a conflict since open |
| `MemtableBytes` | `uint64` | Memory the active memtable occupies |
| `IsFlushing` | `bool` | Whether an immutable memtable is queued or flushing |
| `NextCFIndex` | `uint32` | Next column family id to be assigned |
| `WalGeneration` | `uint64` | Generation of the active write-ahead log |
| `FlushCount` | `uint64` | Sstables flushed across every column family |
| `CompactionCount` | `uint64` | Compactions run across every column family |
| `FlushBytesWritten` | `uint64` | Flush output bytes |
| `CompactionBytesWritten` | `uint64` | Compaction output bytes |
| `CompactionBytesRead` | `uint64` | Compaction input bytes |
| `WalBytesWritten` | `uint64` | Framed write-ahead log bytes, measured at the append |
| `UserBytesWritten` | `uint64` | Logical committed bytes |
| `VlogFileSize` | `uint64` | Total value-log file size |
| `VlogValueCount` | `uint64` | Values currently indexed in the value log |
| `VlogUsedBytes` | `uint64` | Uncompressed length the indexed values represent |
| `VlogStoredBytes` | `uint64` | On-disk length of the indexed values |
| `VlogLiveBytes` | `uint64` | Value-log bytes the live sstables still reference |
| `VlogSegmentCount` | `uint64` | Open value-log segment files |
| `VlogBytesWritten` | `uint64` | Value-log bytes ever appended, reclamation rewrites included |
| `VlogDeadBytes` | `uint64` | Value-log bytes beyond what live values account for |
| `VlogReclaimCalls` | `uint64` | Value-log reclaims attempted |
| `VlogReclaimPasses` | `uint64` | Value-log reclaim passes that drained a segment |
| `VlogSegmentsRetired` | `uint64` | Value-log segment files a reclaim has unlinked |
| `VlogSegmentsDrainable` | `uint64` | Sealed segments worth draining |
| `WritesThrottled` | `uint64` | Commits the L0 admission policy made dwell |
| `WritesBlocked` | `uint64` | Commits the L0 admission policy made wait for the flush queue |
| `WriteStallUs` | `uint64` | Total microseconds commits were held in L0 admission |
| `WriteStallCeilingHits` | `uint64` | Commits admitted only because the admission wait ceiling expired |

### Cache Statistics

```go
c, err := db.GetCacheStats()
if c.Enabled {
	fmt.Printf("%d entries, %d bytes, hit rate %.1f%%\n", c.TotalEntries, c.TotalBytes, c.HitRate*100)
}
```

| Field | Type | Description |
|-------|------|-------------|
| `Enabled` | `bool` | Whether the cache is enabled |
| `TotalEntries` | `uint64` | Number of cached entries |
| `TotalBytes` | `uint64` | Bytes used by the cache |
| `Hits` | `uint64` | Cache hits |
| `Misses` | `uint64` | Cache misses |
| `HitRate` | `float64` | `Hits / (Hits + Misses)` |
| `NumPartitions` | `uint64` | Number of cache shards |

### Stall Statistics

`GetStallStats` reports where writers have been made to wait since the database opened. `Reasons` is indexed by `StallReason`, and each entry is a `StallStat{Count, TotalUs, MaxUs}` (number of waits, summed wait in microseconds, longest single wait in microseconds):

```go
stalls, err := db.GetStallStats()
for i, s := range stalls.Reasons {
	fmt.Printf("%16s: %d waits, %d us total, %d us max\n",
		tidesdb_go.StallReason(i), s.Count, s.TotalUs, s.MaxUs)
}
fmt.Println("admission waits:", stalls.Reasons[tidesdb_go.StallAdmission].Count)
```

| `StallReason` | Description |
|---------------|-------------|
| `StallWalAppend` | Waiting on the write-ahead log (staging space or, under a syncing mode, the write) |
| `StallRotateLock` | Waiting to take the rotation lock while another committer rotated |
| `StallRotateWork` | Performing a memtable rotation on everyone's behalf |
| `StallAdmission` | Held by write admission because the unflushed backlog was too deep |
| `StallManifestCommit` | Inside a manifest commit |

`StallReason.String()` returns the library's stable short name, for logging or a stats table. `NumStallReasons` is the array length.

### I/O Statistics

`GetIoStats` reports what each class of file asked of the device since the database opened. `Classes` is indexed by `IoClass`, and each entry is an `IoStat{Ops, Bytes, TotalUs, MaxUs}` (writes issued, bytes written, summed time inside those writes, slowest single write; times in microseconds):

```go
io, err := db.GetIoStats()
for i, s := range io.Classes {
	fmt.Printf("%8s: %d writes, %d bytes, %d us max\n", tidesdb_go.IoClass(i), s.Ops, s.Bytes, s.MaxUs)
}
```

| `IoClass` | Description |
|-----------|-------------|
| `IoSSTable` | Key logs, written by flush and compaction |
| `IoWal` | The write-ahead log |
| `IoVlog` | Value log segments |

`IoClass.String()` returns the library's stable short name. `NumIoClasses` is the array length.

### Encoding Statistics

`GetKlogEncodingStats` reports what each encoding chain achieved on the key logs, one entry per chain the live sstables were written with. `GetVlogEncodingStats` does the same for the separated values in the value log.

```go
chains, err := db.GetKlogEncodingStats()
for _, e := range chains {
	fmt.Printf("%v: %d -> %d bytes over %d items, ratio %.2f\n",
		e.IDs, e.LogicalBytes, e.StoredBytes, e.ItemCount, e.Ratio())
}
```

| `EncodingStats` field | Type | Description |
|-----------------------|------|-------------|
| `IDs` | `[]uint8` | Encoding ids in the order applied; empty when stored verbatim. Ids 1 to 4 are `CompressionAlgorithm` values |
| `LogicalBytes` | `uint64` | Size of the data before encoding |
| `StoredBytes` | `uint64` | Size of the data on disk |
| `ItemCount` | `uint64` | Values for the value log, sstables for the key logs |

`Ratio()` returns `LogicalBytes / StoredBytes`, or 0 when nothing is stored.

## Configuration

### Sync Modes

The write-ahead log is shared, so durability is set once per database with `Config.MemtableSyncMode`:

```go
config.MemtableSyncMode = tidesdb_go.SyncInterval
config.MemtableSyncIntervalUs = 100_000 // 100 ms
```

| `SyncMode` | Behavior |
|------------|----------|
| `SyncNone` | Nothing at commit; fastest, a crash of the process or the machine may lose commits (default) |
| `SyncFull` | fsync every commit; slowest, no commit loss on crash |
| `SyncInterval` | fsync on a background interval (`MemtableSyncIntervalUs`); only a machine crash can lose the last interval |

Under `SyncNone` or `SyncInterval`, call `db.SyncWal()` or `db.Checkpoint()` to force durability at a point of your choosing. A clean `Close` loses nothing in any mode.

### Compression

Compression is configured per column family as an **encoding pipeline**: up to `MaxEncodingPipeline` (8) stages applied in order to key-log nodes and separated values. The default pipeline is empty, which stores data verbatim.

```go
cfConfig := tidesdb_go.DefaultColumnFamilyConfig()

cfConfig.SetCompression(tidesdb_go.LZ4Compression)                           // one stage
cfConfig.EncodingPipeline = []tidesdb_go.CompressionAlgorithm{tidesdb_go.ZstdCompression} // explicit pipeline
cfConfig.SetCompression(tidesdb_go.NoCompression)                            // clears the pipeline
```

| `CompressionAlgorithm` | CMake option |
|------------------------|--------------|
| `NoCompression` | always available |
| `SnappyCompression` | `TIDESDB_WITH_SNAPPY` |
| `LZ4Compression` | `TIDESDB_WITH_LZ4` |
| `LZ4FastCompression` | `TIDESDB_WITH_LZ4` |
| `ZstdCompression` | `TIDESDB_WITH_ZSTD` |

Every algorithm is always defined, but one is only usable when the C library was built with it. Check before choosing:

```go
algo := tidesdb_go.NoCompression
if tidesdb_go.ZstdCompression.Available() {
	algo = tidesdb_go.ZstdCompression
}
cfConfig.SetCompression(algo)
```

`NoCompression` entries in a pipeline are skipped. A pipeline of more than `MaxEncodingPipeline` stages is rejected with `ErrInvalidArgs` when the column family is created or updated.

### Key Ordering

Keys are always ordered byte-wise (`memcmp`); there is no pluggable comparator. For another order, encode keys so that byte order is the order you want: big-endian integers (`binary.BigEndian`), sign-flipped signed integers, or inverted bytes for descending order.

### Log Levels

| `LogLevel` | Emits |
|------------|-------|
| `LogNone` | Nothing |
| `LogTrace` | Highly detailed messages for technical debugging, and everything below |
| `LogInfo` | Engine status and operations, and everything below (default) |
| `LogWarn` | Non-imminent errors that require awareness, and errors |
| `LogError` | Failed operations only |

Logs go to stderr unless `LogToFile` is set, in which case they go to a file named `LOG` inside `DBPath`. Logging is process-wide: the last database opened with `LogToFile` owns the log file until it closes. `LogTruncationAt` only applies with `LogToFile`.

## Database Configuration Reference

`Config` holds the settings shared by every column family: the memtable, write-ahead log, value log, block cache and worker pool. `DefaultConfig()` takes its values from the C library and leaves `DBPath` empty.

A numeric field set to 0 is resolved to the library default at open for the thread counts, `BlockCacheSize`, `MaxOpenSSTables`, `ValueSeparationThreshold`, `VlogSegmentSize`, `MemtableWriteBufferSize` and the memtable skip-list settings.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `DBPath` | `string` | empty | Path to the database directory |
| `NumFlushThreads` | `int` | 2 | Number of flush worker threads |
| `NumCompactionThreads` | `int` | 2 | Number of compaction worker threads |
| `LogLevel` | `LogLevel` | `LogInfo` | Minimum severity to log (process-wide) |
| `BlockCacheSize` | `uint64` | 64 MiB | Size in bytes of the block cache for hot sstable blocks |
| `MaxOpenSSTables` | `uint64` | 1024 | Maximum concurrently open sstable file handles; lowered at open to fit the process's open-file ceiling (see `RaiseOpenFileLimit`) |
| `LogToFile` | `bool` | `false` | Write the log to `LOG` inside `DBPath` instead of stderr (process-wide sink) |
| `LogTruncationAt` | `uint64` | 0 | Size in bytes past which the log file is truncated (0 = never; only with `LogToFile`) |
| `MemtableWriteBufferSize` | `uint64` | 64 MiB | Memory the active memtable may occupy before it is rotated |
| `MemtableSkipListMaxLevel` | `int` | 12 | Memtable skip list max level |
| `MemtableSkipListProbability` | `float32` | 0.25 | Memtable skip list level probability |
| `MemtableSyncMode` | `SyncMode` | `SyncNone` | Durability mode for the write-ahead log |
| `MemtableSyncIntervalUs` | `uint64` | 1,000,000 (1 s) | fsync interval in microseconds for `SyncInterval` |
| `ValueSeparationThreshold` | `uint64` | 1024 | Values at or above this size go to the shared value log. Keep it at or under a quarter of a column family's `BtreeKlogBlockSize` |
| `VlogSegmentSize` | `uint64` | 256 MiB | Size at which the value log seals a segment and opens a new one |
| `MemtableL0QueueStallThreshold` | `int` | 16 | Immutable-memtable queue depth at which writes stall for backpressure (0 = never) |
| `MemtableIdleFlushSeconds` | `int` | 30 | Seconds the active memtable may sit unwritten before it is rotated (0 = never) |
| `TxnTimeoutSeconds` | `int64` | 0 | Seconds a transaction may stay active before its next operation expires it (0 = no timeout); override per transaction with `SetTimeout` |

The defaults listed are those of TidesDB 10.3.0 and are read from the library at runtime.

## Column Family Configuration Reference

`DefaultColumnFamilyConfig()` takes its values from the C library. Every field can be changed at runtime with `ColumnFamily.UpdateRuntimeConfig`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `Name` | `string` | empty | The stored name, filled when read back through `GetStats`; ignored on create and update |
| `LevelSizeRatio` | `uint64` | 10 | Target size ratio between successive levels |
| `MinLevels` | `int` | 1 | Floor on the level count |
| `DividingLevelOffset` | `int` | 1 | How far above the largest level the dividing level sits |
| `KeepValuesInline` | `bool` | `false` | Keep every value in the key log regardless of the database's `ValueSeparationThreshold` |
| `BtreeKlogBlockSize` | `uint64` | 4096 | Target btree key-log node size in bytes (0 = let the btree choose its own, larger, default) |
| `EncodingPipeline` | `[]CompressionAlgorithm` | empty | Encodings applied in order to key-log nodes and separated values, at most 8 stages; empty stores data verbatim |
| `EnableBloomFilter` | `bool` | `true` | Build bloom filters for point-get pruning |
| `BloomFPR` | `float64` | 0.01 | Target bloom filter false-positive rate |
| `DefaultIsolationLevel` | `IsolationLevel` | `IsolationReadCommitted` | Isolation level for transactions begun with `BeginTxnCF` |
| `L1FileCountTrigger` | `int` | 4 | L1 sstable count that triggers compaction |
| `TombstoneDensityTrigger` | `float64` | 0.5 | Tombstone density in `[0, 1]` above which an sstable escalates compaction (0 = disabled) |
| `TombstoneDensityMinEntries` | `uint64` | 4096 | Minimum entries for an sstable to be judged by the density trigger (0 = no minimum) |

`SetCompression(algo)` is a shorthand for a one-stage `EncodingPipeline`.

## Error Handling

Every error that comes from the C library is an `*Error`:

```go
type Error struct {
	Code    int    // one of the Err constants
	Context string // what the binding was doing
}
```

Its message is `"<context>: <library description> (code: <n>)"`, with the description from `tidesdb_strerror`.

```go
value, err := txn.Get(cf, []byte("key"))
switch tidesdb_go.ErrorCode(err) {
case tidesdb_go.ErrSuccess:
	fmt.Println(string(value))
case tidesdb_go.ErrNotFound:
	fmt.Println("not found")
case tidesdb_go.ErrLocked:
	// transient, retry
case tidesdb_go.ErrNoSpace:
	log.Println("disk full; retry once space is freed")
default:
	log.Fatal(err)
}
```

| Helper | Description |
|--------|-------------|
| `ErrorCode(err)` | The code carried by `err`, seeing through wrapping; `ErrSuccess` for `nil`, `ErrUnknown` for an error not from TidesDB |
| `IsNotFound(err)` | `ErrorCode(err) == ErrNotFound` |
| `IsConflict(err)` | `ErrorCode(err) == ErrConflict` |
| `IsLocked(err)` | `ErrorCode(err) == ErrLocked`; transient contention that should be retried |
| `StrError(code)` | The library's short description of a code |
| `errors.Is(err, &Error{Code: c})` | Matches any `*Error` carrying code `c` |

### Error Codes

| Constant | C code | Meaning |
|----------|--------|---------|
| `ErrSuccess` | 0 | Success |
| `ErrMemory` | -1 | Memory allocation failed |
| `ErrInvalidArgs` | -2 | Invalid arguments, or a call on a closed or freed handle |
| `ErrNotFound` | -3 | Key or resource not found |
| `ErrIO` | -4 | I/O error |
| `ErrCorruption` | -5 | Data corruption detected |
| `ErrExists` | -6 | Resource already exists |
| `ErrConflict` | -7 | Another transaction committed a conflicting write first; retry the transaction |
| `ErrTooLarge` | -8 | A value does not fit the space that has to hold it |
| `ErrMemoryLimit` | -9 | Memory limit exceeded |
| `ErrInvalidDB` | -10 | Invalid database handle, or the database is closing |
| `ErrUnknown` | -11 | Unknown error |
| `ErrLocked` | -12 | Transient contention: nothing was written, retry. Never means absence or data loss. Also returned when opening a directory another handle has open. A commit or a prepare that returns it behind a backup has ended its transaction, so the whole transaction is retried, while a `CommitPrepared` that returns it stays prepared |
| `ErrReadonly` | -13 | Read-only database |
| `ErrTxnExpired` | -14 | The transaction outlived its timeout and was aborted |
| `ErrNoSpace` | -15 | The device or filesystem is out of space; retrying succeeds once space is freed |
| `ErrTxnAborted` | -16 | The transaction was aborted from another goroutine with `RequestAbort` |
| `ErrTooOld` | -17 | The requested point in time is no longer reconstructable |
| `ErrRootExecution` | -18 | The database was opened by a process running as root, refused on POSIX systems |

## Complete Example

```go
package main

import (
	"bytes"
	"fmt"
	"log"
	"time"

	tidesdb_go "github.com/tidesdb/tidesdb-go"
)

func main() {
	config := tidesdb_go.DefaultConfig()
	config.DBPath = "./example_db"
	config.LogLevel = tidesdb_go.LogWarn
	config.MemtableSyncMode = tidesdb_go.SyncInterval
	config.MemtableSyncIntervalUs = 100_000

	db, err := tidesdb_go.Open(config)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	cfConfig := tidesdb_go.DefaultColumnFamilyConfig()
	if tidesdb_go.LZ4Compression.Available() {
		cfConfig.SetCompression(tidesdb_go.LZ4Compression)
	}
	if err := db.CreateColumnFamily("users", cfConfig); err != nil && tidesdb_go.ErrorCode(err) != tidesdb_go.ErrExists {
		log.Fatal(err)
	}
	cf, err := db.GetColumnFamily("users")
	if err != nil {
		log.Fatal(err)
	}

	// write
	txn, err := db.BeginTxn()
	if err != nil {
		log.Fatal(err)
	}
	txn.Put(cf, []byte("user:1"), []byte("Alice"))
	txn.Put(cf, []byte("user:2"), []byte("Bob"))
	txn.PutWithTTL(cf, []byte("session:abc"), []byte("temp"), 30*time.Second)
	if err := txn.Commit(); err != nil {
		log.Fatal(err)
	}
	txn.Free()

	// read and scan
	readTxn, err := db.BeginTxnWithIsolation(tidesdb_go.IsolationRepeatableRead)
	if err != nil {
		log.Fatal(err)
	}
	value, err := readTxn.Get(cf, []byte("user:1"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("user:1 =", string(value))

	iter, err := readTxn.NewIterator(cf)
	if err != nil {
		log.Fatal(err)
	}
	iter.Seek([]byte("user:"))
	for iter.Valid() {
		key, value, err := iter.KeyValue()
		if err != nil || !bytes.HasPrefix(key, []byte("user:")) {
			break
		}
		fmt.Printf("  %s = %s\n", key, value)
		iter.Next()
	}
	iter.Free()
	readTxn.Free()

	// maintenance and stats
	if err := db.FlushMemtable(); err != nil {
		log.Fatal(err)
	}
	stats, err := cf.GetStats()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("levels:", stats.NumLevels, "keys:", stats.TotalKeys)
	dbStats, err := db.GetDbStats()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("commits:", dbStats.TxnCommits)
}
```

## Concurrency

| Type | Safe for concurrent use | Notes |
|------|-------------------------|-------|
| `*TidesDB` | yes | Share one handle across goroutines; `Close` only once nothing else is using it |
| `*ColumnFamily` | yes | |
| `*Snapshot` | yes | Many goroutines may begin transactions at one snapshot; `Release` only after they are freed |
| `*Transaction` | no | One goroutine at a time; `RequestAbort` is the one call any goroutine may make |
| `*Iterator` | no | Use it from the goroutine that owns its transaction |

```go
var wg sync.WaitGroup
for w := 0; w < 4; w++ {
	wg.Add(1)
	go func(w int) {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			txn, err := db.BeginTxn()
			if err != nil {
				return
			}
			txn.Put(cf, []byte(fmt.Sprintf("t%d-%d", w, i)), []byte("v"))
			txn.Commit()
			txn.Free()
		}
	}(w)
}
wg.Wait()
```

## Utility Functions

### `RaiseOpenFileLimit`

`func RaiseOpenFileLimit(desired int64) int64`. See [Open File Limit](#open-file-limit).

### `CompressionAlgorithm.Available`

`func (a CompressionAlgorithm) Available() bool`. See [Compression](#compression).

### `StrError`

`func StrError(code int) string`. The library's short description of a result code.

### Limits

| Constant | Value | Description |
|----------|-------|-------------|
| `MaxColumnFamilyNameLen` | 128 | Size of the name buffer; a name holds at most 127 bytes |
| `MaxEncodingPipeline` | 8 | Most stages in an encoding pipeline |
| `MaxRangeBoundSize` | 256 | Longest bound `DeleteRange` and `DeletePrefix` accept |
| `MaxLevels` | 8 | Most sstable levels a column family keeps |
| `NoExpiry` | -1 | Expiry reported for a key that never expires |

## Migrating from 0.9.x

This release targets TidesDB 10 and is a breaking change throughout. The on-disk format is also new: **a TidesDB 9 database is not readable by TidesDB 10**, and moves across by dumping and reloading through the API (see [Upgrading from TidesDB 9](#upgrading-from-tidesdb-9-tidesdb-go-09x)).

### Removed

| Removed | Why / what to use instead |
|---|---|
| `Init()`, `Finalize()` | TidesDB 10 has no process-wide initialisation; just `Open`. |
| Object store mode: `ObjStore`, `ObjStoreConfig`, `ObjStoreDefaultConfig`, `ObjStoreFsCreate`, `ObjStoreBackend` and `BackendFS`/`BackendS3`/`BackendUnknown`, the S3 connector behind the `tidesdb_s3` build tag, `Config.ObjectStore`, `Config.ObjectStoreConfig` | Not part of the TidesDB 10 public API. |
| `PromoteToPrimary()` | Replica mode was removed with object store mode. |
| `RegisterComparator()`, `GetComparator()`, the `Comparator*` name constants, `ColumnFamilyConfig.ComparatorName` and `ComparatorCtxStr` | Keys are always ordered byte-wise; encode keys to be memcomparable instead (see [Key Ordering](#key-ordering)). |
| `CfConfigLoadFromIni()`, `CfConfigSaveToIni()` | INI configuration files are gone; configure in code. |
| `Purge()`, `ColumnFamily.PurgeCF()` | Use `FlushMemtable()` and `Compact()`. |
| `CancelBackgroundWork()` | Removed; `Close()` handles shutdown. |
| `DeleteColumnFamily(cf)` | Use `DropColumnFamily(name)`. |
| `ColumnFamily.RangeCost()` | Replaced by `RangeStats()`, which reports real figures rather than an opaque score. |
| `ErrBusy`, `ErrPrecondition` | Not TidesDB 10 codes. |
| `LogDebug`, `LogFatal` | Use `LogTrace` and `LogError`. |
| `Config.MaxMemoryUsage`, `Config.UnifiedMemtable`, `Config.MaxConcurrentFlushes`, `Config.FinishCompactionsOnClose` | Not TidesDB 10 settings; the memtable is always shared. |
| `ColumnFamilyConfig.EnableBlockIndexes`, `IndexSampleRatio`, `BlockIndexPrefixLen`, `MinDiskSpace`, `UseBtree`, `ObjectLazyCompaction`, `ObjectPrefetchCompaction` | Not TidesDB 10 settings; the btree is the only key-log format. |
| `Stats.MemtableSize`, `HitRate`, `UseBtree`, `FlushCount` | Memtable figures are database-level now (`DbStats`); cache figures are in `CacheStats`. |
| `DbStats` memory, queue, unified, object store, replica and epoch fields (`TotalMemory`, `AvailableMemory`, `ResolvedMemoryLimit`, `MemoryPressureLevel`, `FlushPendingCount`, `TotalMemtableBytes`, `TotalImmutableCount`, `CompactionQueueSize`, `FlushQueueSize`, `Unified*`, `ObjectStore*`, `LocalCache*`, `LastUploadedGeneration`, `UploadQueueDepth`, `TotalUploads`, `TotalUploadFailures`, `ReplicaMode`, `PrimaryEpoch`, `SeenEpoch`, `UwalBytesWritten`) | See the new `DbStats` fields below; `WalBytesWritten` is now the measured shared log figure. |

### Moved

The memtable and write-ahead log are now database-level, so the operations on them moved from `ColumnFamily` to `TidesDB`, and their settings from `ColumnFamilyConfig` to `Config`:

| 0.9.x | 0.10.x |
|---|---|
| `cf.FlushMemtable()` | `db.FlushMemtable()` |
| `cf.IsFlushing()` | `db.IsFlushing()` |
| `cf.SyncWal()` | `db.SyncWal()` |
| `cf.RangeCost(a, b)` | `cf.RangeStats(a, b)` |
| `cf.GetStats()` returning `*Stats` | `cf.GetStats()` returning `*CfStats`, whose `Config` is a value |
| `db.Checkpoint(dir)` | `db.Checkpoint()`, a durability barrier in the live database rather than a directory copy; use `db.Backup(dir)` for a copy |
| `ColumnFamilyConfig.WriteBufferSize` | `Config.MemtableWriteBufferSize` |
| `ColumnFamilyConfig.SyncMode`, `SyncIntervalUs` | `Config.MemtableSyncMode`, `Config.MemtableSyncIntervalUs` |
| `ColumnFamilyConfig.SkipListMaxLevel`, `SkipListProbability` | `Config.MemtableSkipListMaxLevel`, `Config.MemtableSkipListProbability` |
| `ColumnFamilyConfig.L0QueueStallThreshold` | `Config.MemtableL0QueueStallThreshold` |
| `ColumnFamilyConfig.KlogValueThreshold` | `Config.ValueSeparationThreshold`, with `ColumnFamilyConfig.KeepValuesInline` to opt a family out |
| `Config.UnifiedMemtableWriteBufferSize`, `UnifiedMemtableSkipListMaxLevel`, `UnifiedMemtableSkipListProbability`, `UnifiedMemtableSyncMode`, `UnifiedMemtableSyncInterval` | `Config.MemtableWriteBufferSize`, `MemtableSkipListMaxLevel`, `MemtableSkipListProbability`, `MemtableSyncMode`, `MemtableSyncIntervalUs` |

### Changed

- **TTL is now relative and has its own method.** `txn.Put(cf, key, value, ttl int64)` took an absolute Unix timestamp with -1 for no expiry. Now `txn.Put(cf, key, value)` never expires and `txn.PutWithTTL(cf, key, value, ttl time.Duration)` lives `ttl` from now. `CommitOp.TTL` is the absolute expiry the engine stored, `NoExpiry` (-1) when there is none.
- **Errors carry their code.** Every library error is an `*Error` with a `Code`; use `ErrorCode`, `IsNotFound`, `IsConflict`, `IsLocked` or `errors.Is` instead of matching strings. Messages now come from `tidesdb_strerror`. `GetColumnFamily` reports a missing family with `ErrNotFound`.
- **Iterator positioning no longer fails at the end of a range.** `Seek`, `SeekForPrev`, `SeekToFirst`, `SeekToLast`, `Next` and `Prev` leave the iterator invalid instead of returning a not found error. Check `Valid()`.
- **Compression is an encoding pipeline.** `ColumnFamilyConfig.CompressionAlgorithm` is replaced by `EncodingPipeline []CompressionAlgorithm`, with `SetCompression(algo)` as the one-stage shorthand.
- **`LogLevel` values changed** to `LogNone` (0), `LogTrace` (1), `LogInfo` (2), `LogWarn` (3), `LogError` (4).
- **`Compact` runs synchronously** on the calling goroutine, and both it and `CompactRange` return `ErrLocked` at once when a compaction already holds the family.
- **`Close` needs everything freed first.** Free every transaction, iterator and snapshot before closing; closing twice does nothing.
- **Calls on a closed database or a freed transaction or iterator** return `ErrInvalidArgs`.
- **`CommitOp` gained `RangeEnd`**, the exclusive upper bound of a range or prefix delete.
- **`ColumnFamily` remembers its name**, reported by `Name()`.
- **New error codes** `ErrTxnExpired`, `ErrNoSpace`, `ErrTxnAborted`, `ErrTooOld` and `ErrRootExecution`.

### Added

Snapshots (`Snapshot`, `BeginTxnAtSnapshot`) and point-in-time reads (`BeginTxnAtSeq`, `ReadSnapshot`, `OldestReadableSeq`); `BeginTxnCF`; two-phase commit (`Prepare`, `CommitPrepared`, `RollbackPrepared`, `RecoverPrepared`, `State`); range and prefix deletes (`DeleteRange`, `DeletePrefix`); non-tracking reads and existence checks (`GetNoTrack`, `Contains`); expiry reads (`GetTTL`, `Iterator.TTL`); latest-version reads with write bases (`GetLatest`, `SetWriteBase`); transaction timeouts (`SetTimeout`, `Config.TxnTimeoutSeconds`) and cross-goroutine aborts (`RequestAbort`); range iterators (`NewRangeIterator`); encoding pipelines and `CompressionAlgorithm.Available`; cardinality estimates (`EstimateCardinality`) and range statistics (`RangeStats`); the stall, I/O and encoding statistics (`GetStallStats`, `GetIoStats`, `GetKlogEncodingStats`, `GetVlogEncodingStats`); the new `CfStats` and `DbStats` fields; `StrError`; the `Error` type and its helpers; and the `Max*` limit constants.

## Testing

```bash
# Run all tests
go test -v ./...

# With the race detector
go test -race ./...

# A single test
go test -run TestOpenClose -v

# Against a TidesDB installed under a custom prefix
CGO_CFLAGS="-I/custom/prefix/include" CGO_LDFLAGS="-L/custom/prefix/lib" \
LD_LIBRARY_PATH="/custom/prefix/lib" go test ./...
```

The tests create their databases with `t.TempDir()`, which follows `TMPDIR`. Run them as an unprivileged user, since TidesDB refuses to open as root.
