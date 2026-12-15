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
#cgo LDFLAGS: -ltidesdb
#cgo darwin CFLAGS: -I/opt/homebrew/include
#cgo darwin LDFLAGS: -L/opt/homebrew/lib -L/usr/local/lib -Wl,-rpath,/usr/local/lib
#cgo linux LDFLAGS: -lpthread -lm
#cgo windows CFLAGS: -I/mingw64/include
#cgo windows LDFLAGS: -L/mingw64/lib -lws2_32 -lbcrypt -lzstd -llz4 -lsnappy -lpthread
#include <tidesdb/db.h>
#include <stdlib.h>
#include <string.h>
*/
import "C"
import (
	"errors"
	"fmt"
	"unsafe"
)

// Version is the release of this binding.
const Version = "0.10.0"

// TidesDBVersion is the TidesDB release this binding is written against.
const TidesDBVersion = "10.3.0"

// CompressionAlgorithm the compression algorithm type. A column family applies
// compression as a stage of its encoding pipeline.
type CompressionAlgorithm int

const (
	NoCompression      CompressionAlgorithm = C.TDB_COMPRESS_NONE
	SnappyCompression  CompressionAlgorithm = C.TDB_COMPRESS_SNAPPY
	LZ4Compression     CompressionAlgorithm = C.TDB_COMPRESS_LZ4
	ZstdCompression    CompressionAlgorithm = C.TDB_COMPRESS_ZSTD
	LZ4FastCompression CompressionAlgorithm = C.TDB_COMPRESS_LZ4_FAST
)

// Available reports whether the linked TidesDB library was built with this
// compression algorithm. Every algorithm is always defined, but a backend is only
// usable when the library was built with it. NoCompression is always available.
func (a CompressionAlgorithm) Available() bool {
	return C.tidesdb_compression_available(C.tidesdb_compression_algorithm_t(a)) != 0
}

// SyncMode the sync mode for durability of the write-ahead log.
type SyncMode int

const (
	// SyncNone does nothing at commit, so a crash of the process or the machine may lose commits.
	SyncNone SyncMode = C.TDB_SYNC_NONE
	// SyncFull fsyncs every commit, so no acknowledged commit is lost to a crash.
	SyncFull SyncMode = C.TDB_SYNC_FULL
	// SyncInterval fsyncs on a background interval, so only a machine crash can lose the last interval.
	SyncInterval SyncMode = C.TDB_SYNC_INTERVAL
)

// LogLevel the logging level. A message is emitted when its severity meets or
// exceeds the configured level.
type LogLevel int

const (
	LogNone  LogLevel = C.TDB_LOG_NONE
	LogTrace LogLevel = C.TDB_LOG_TRACE
	LogInfo  LogLevel = C.TDB_LOG_INFO
	LogWarn  LogLevel = C.TDB_LOG_WARN
	LogError LogLevel = C.TDB_LOG_ERROR
)

// IsolationLevel the transaction isolation level, weakest to strongest.
type IsolationLevel int

const (
	// IsolationReadUncommitted sees every version, including sequences still in progress.
	IsolationReadUncommitted IsolationLevel = C.TDB_ISOLATION_READ_UNCOMMITTED
	// IsolationReadCommitted sees the newest committed version, re-read on every operation.
	IsolationReadCommitted IsolationLevel = C.TDB_ISOLATION_READ_COMMITTED
	// IsolationRepeatableRead freezes the snapshot at begin and validates reads and scanned ranges at commit.
	IsolationRepeatableRead IsolationLevel = C.TDB_ISOLATION_REPEATABLE_READ
	// IsolationSnapshot freezes the snapshot at begin and claims written keys first-committer-wins.
	IsolationSnapshot IsolationLevel = C.TDB_ISOLATION_SNAPSHOT
	// IsolationSerializable applies both of the checks above.
	IsolationSerializable IsolationLevel = C.TDB_ISOLATION_SERIALIZABLE
)

// Error codes from TidesDB
const (
	ErrSuccess     = C.TDB_SUCCESS
	ErrMemory      = C.TDB_ERR_MEMORY
	ErrInvalidArgs = C.TDB_ERR_INVALID_ARGS
	ErrNotFound    = C.TDB_ERR_NOT_FOUND
	ErrIO          = C.TDB_ERR_IO
	ErrCorruption  = C.TDB_ERR_CORRUPTION
	ErrExists      = C.TDB_ERR_EXISTS
	ErrConflict    = C.TDB_ERR_CONFLICT
	ErrTooLarge    = C.TDB_ERR_TOO_LARGE
	ErrMemoryLimit = C.TDB_ERR_MEMORY_LIMIT
	ErrInvalidDB   = C.TDB_ERR_INVALID_DB
	ErrUnknown     = C.TDB_ERR_UNKNOWN
	// ErrLocked is transient contention. Nothing was written and the remedy is to
	// retry; it never means absence or data loss. A commit or a prepare that returns
	// it behind a backup has already aborted its transaction, so the whole
	// transaction is what is retried.
	ErrLocked   = C.TDB_ERR_LOCKED
	ErrReadonly = C.TDB_ERR_READONLY
	// ErrTxnExpired the transaction outlived its timeout and was aborted.
	ErrTxnExpired = C.TDB_ERR_TXN_EXPIRED
	// ErrNoSpace the device is out of space; the operation succeeds once space is freed.
	ErrNoSpace = C.TDB_ERR_NO_SPACE
	// ErrTxnAborted the transaction was aborted from another goroutine with RequestAbort.
	ErrTxnAborted = C.TDB_ERR_TXN_ABORTED
	// ErrTooOld the requested point in time is no longer reconstructable.
	ErrTooOld = C.TDB_ERR_TOO_OLD
	// ErrRootExecution the open was refused because the process runs as root.
	ErrRootExecution = C.TDB_ERR_ROOT_EXECUTION
)

// Limits from the TidesDB public header.
const (
	// MaxColumnFamilyNameLen is the size of the name buffer, so a name holds at most one byte less.
	MaxColumnFamilyNameLen = C.TDB_MAX_CF_NAME_LEN
	// MaxEncodingPipeline is the most stages a column family encoding pipeline may hold.
	MaxEncodingPipeline = C.TDB_ENCODING_PIPELINE_MAX
	// MaxRangeBoundSize is the longest bound DeleteRange and DeletePrefix accept.
	MaxRangeBoundSize = C.TDB_MAX_RANGE_BOUND_SIZE
	// MaxLevels is the most sstable levels a column family keeps.
	MaxLevels = C.TDB_MAX_LEVELS
)

// NoExpiry is the expiry reported for a key that never expires.
const NoExpiry int64 = -1

// Error is an error returned by the TidesDB C library.
type Error struct {
	// Code is one of the Err constants.
	Code int
	// Context says what the binding was doing when the error occurred.
	Context string
}

// Error returns the context followed by the library's description of the code.
func (e *Error) Error() string {
	if e.Context != "" {
		return fmt.Sprintf("%s: %s (code: %d)", e.Context, StrError(e.Code), e.Code)
	}
	return fmt.Sprintf("%s (code: %d)", StrError(e.Code), e.Code)
}

// Is reports whether target is an *Error carrying the same code, so
// errors.Is(err, &Error{Code: ErrNotFound}) matches any not found error.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}

// ErrorCode returns the TidesDB code carried by err. It returns ErrSuccess for a
// nil error and ErrUnknown for an error that did not come from TidesDB.
func ErrorCode(err error) int {
	if err == nil {
		return ErrSuccess
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ErrUnknown
}

// IsNotFound reports whether err carries ErrNotFound.
func IsNotFound(err error) bool { return ErrorCode(err) == ErrNotFound }

// IsConflict reports whether err carries ErrConflict.
func IsConflict(err error) bool { return ErrorCode(err) == ErrConflict }

// IsLocked reports whether err carries ErrLocked, transient contention that should be retried.
func IsLocked(err error) bool { return ErrorCode(err) == ErrLocked }

// StrError returns the library's short description of a result code. An
// unrecognised code describes itself as unknown.
func StrError(code int) string {
	return C.GoString(C.tidesdb_strerror(C.int(code)))
}

// errorFromCode converts a C error code to a GO error.
func errorFromCode(code C.int, context string) error {
	if code == C.TDB_SUCCESS {
		return nil
	}
	return &Error{Code: int(code), Context: context}
}

// errInvalid reports a call on a closed or freed handle.
func errInvalid(context string) error {
	return &Error{Code: ErrInvalidArgs, Context: context}
}

// validIsolation reports whether isolation is one of the levels the library defines. The
// library reports a level outside them as out of memory, so callers refuse one with
// ErrInvalidArgs before it gets there.
func validIsolation(isolation IsolationLevel) bool {
	return isolation >= IsolationReadUncommitted && isolation <= IsolationSerializable
}

// RaiseOpenFileLimit raises this process's open-file ceiling toward desired
// descriptors so a database can keep more sstables open. Because TidesDB sizes
// MaxOpenSSTables to fit this at open time, call it BEFORE Open. This is an
// explicit, opt-in operator action; TidesDB never raises the limit itself.
//
// A desired value <= 0 just reports the current ceiling without changing it.
// A failed or partial raise is non-fatal. The returned value is the open-file
// ceiling in effect after the attempt.
func RaiseOpenFileLimit(desired int64) int64 {
	return int64(C.tidesdb_raise_open_file_limit(C.long(desired)))
}

// TidesDB is a TidesDB instance.
type TidesDB struct {
	db *C.tidesdb_t
}

// ColumnFamily is a TidesDB column family.
type ColumnFamily struct {
	db   *C.tidesdb_t
	cf   *C.tidesdb_column_family_t
	name string
}

// Config is the configuration for opening a TidesDB instance. The memtable,
// write-ahead log, value log, block cache and worker pool are shared by every
// column family, so their settings live here.
type Config struct {
	// DBPath is the database directory.
	DBPath string
	// NumFlushThreads is the number of flush worker threads, 0 for the default.
	NumFlushThreads int
	// NumCompactionThreads is the number of compaction worker threads, 0 for the default.
	NumCompactionThreads int
	// LogLevel is the minimum severity to log. Logging is process-wide.
	LogLevel LogLevel
	// BlockCacheSize is the size in bytes of the block cache, 0 for the default.
	BlockCacheSize uint64
	// MaxOpenSSTables bounds open sstable handles, 0 for the default. It is lowered at
	// open to fit the process open-file ceiling, see RaiseOpenFileLimit.
	MaxOpenSSTables uint64
	// LogToFile writes the log to a file named LOG inside DBPath instead of stderr.
	LogToFile bool
	// LogTruncationAt is the log file size past which it is truncated, 0 for never.
	LogTruncationAt uint64
	// MemtableWriteBufferSize is the memory the active memtable may occupy before it
	// is rotated, 0 for the default.
	MemtableWriteBufferSize uint64
	// MemtableSkipListMaxLevel is the memtable skip list max level, 0 for the default.
	MemtableSkipListMaxLevel int
	// MemtableSkipListProbability is the skip list level probability, 0 for the default.
	MemtableSkipListProbability float32
	// MemtableSyncMode is the durability mode of the write-ahead log.
	MemtableSyncMode SyncMode
	// MemtableSyncIntervalUs is the fsync interval for SyncInterval in microseconds,
	// 0 for the default.
	MemtableSyncIntervalUs uint64
	// ValueSeparationThreshold is the value size at or above which values are stored
	// in the shared value log, 0 for the default.
	ValueSeparationThreshold uint64
	// VlogSegmentSize is the size at which the value log seals a segment, 0 for the default.
	VlogSegmentSize uint64
	// MemtableL0QueueStallThreshold is the immutable queue depth at which writes stall,
	// 0 to never stall.
	MemtableL0QueueStallThreshold int
	// MemtableIdleFlushSeconds is how long the active memtable may sit unwritten
	// before it is rotated, 0 to never rotate on idle.
	MemtableIdleFlushSeconds int
	// TxnTimeoutSeconds is how long a transaction may stay active before its next
	// operation expires it, 0 for no timeout.
	TxnTimeoutSeconds int64
}

// ColumnFamilyConfig is the configuration for a column family. Every field can be
// changed at runtime with UpdateRuntimeConfig.
type ColumnFamilyConfig struct {
	// Name is the family's name as stored. It is filled when a configuration is read
	// back through GetStats and ignored on create and update.
	Name string
	// LevelSizeRatio is the target size ratio between successive levels.
	LevelSizeRatio uint64
	// MinLevels is the floor on the level count.
	MinLevels int
	// DividingLevelOffset is how far above the largest level the dividing level sits.
	DividingLevelOffset int
	// KeepValuesInline holds every value in the key log whatever its size.
	KeepValuesInline bool
	// BtreeKlogBlockSize is the target btree key log node size in bytes, 0 to let the
	// btree choose its own larger default.
	BtreeKlogBlockSize uint64
	// EncodingPipeline is the encodings applied in order to key log nodes and
	// separated values, at most MaxEncodingPipeline stages. Empty stores data verbatim.
	EncodingPipeline []CompressionAlgorithm
	// EnableBloomFilter builds bloom filters for point lookups.
	EnableBloomFilter bool
	// BloomFPR is the target bloom filter false positive rate.
	BloomFPR float64
	// DefaultIsolationLevel is the isolation of transactions begun with BeginTxnCF.
	DefaultIsolationLevel IsolationLevel
	// L1FileCountTrigger is the L1 sstable count that triggers compaction.
	L1FileCountTrigger int
	// TombstoneDensityTrigger is the tombstone density in [0,1] above which an sstable
	// escalates compaction, 0 to disable.
	TombstoneDensityTrigger float64
	// TombstoneDensityMinEntries is the minimum entry count for an sstable to be judged
	// by the density trigger, 0 for no minimum.
	TombstoneDensityMinEntries uint64
}

// SetCompression sets the encoding pipeline to the single stage algo, or clears it
// for NoCompression.
func (c *ColumnFamilyConfig) SetCompression(algo CompressionAlgorithm) {
	if algo == NoCompression {
		c.EncodingPipeline = nil
		return
	}
	c.EncodingPipeline = []CompressionAlgorithm{algo}
}

// boolToInt converts a bool to C.int (0 or 1).
func boolToInt(b bool) C.int {
	if b {
		return C.int(1)
	}
	return C.int(0)
}

// bytesPtr returns a C view of a Go byte slice, nil when it is empty.
func bytesPtr(b []byte) *C.uint8_t {
	if len(b) == 0 {
		return nil
	}
	return (*C.uint8_t)(unsafe.Pointer(&b[0]))
}

// takeBytes copies a buffer the library allocated and frees it.
func takeBytes(p *C.uint8_t, n C.size_t) []byte {
	if p == nil {
		return []byte{}
	}
	out := C.GoBytes(unsafe.Pointer(p), C.int(n))
	C.tidesdb_free(unsafe.Pointer(p))
	return out
}

// DefaultConfig returns a default database configuration.
func DefaultConfig() Config {
	cConfig := C.tidesdb_default_config()
	return Config{
		DBPath:                        "",
		NumFlushThreads:               int(cConfig.num_flush_threads),
		NumCompactionThreads:          int(cConfig.num_compaction_threads),
		LogLevel:                      LogLevel(cConfig.log_level),
		BlockCacheSize:                uint64(cConfig.block_cache_size),
		MaxOpenSSTables:               uint64(cConfig.max_open_sstables),
		LogToFile:                     cConfig.log_to_file != 0,
		LogTruncationAt:               uint64(cConfig.log_truncation_at),
		MemtableWriteBufferSize:       uint64(cConfig.memtable_write_buffer_size),
		MemtableSkipListMaxLevel:      int(cConfig.memtable_skip_list_max_level),
		MemtableSkipListProbability:   float32(cConfig.memtable_skip_list_probability),
		MemtableSyncMode:              SyncMode(cConfig.memtable_sync_mode),
		MemtableSyncIntervalUs:        uint64(cConfig.memtable_sync_interval_us),
		ValueSeparationThreshold:      uint64(cConfig.value_separation_threshold),
		VlogSegmentSize:               uint64(cConfig.vlog_segment_size),
		MemtableL0QueueStallThreshold: int(cConfig.memtable_l0_queue_stall_threshold),
		MemtableIdleFlushSeconds:      int(cConfig.memtable_idle_flush_seconds),
		TxnTimeoutSeconds:             int64(cConfig.txn_timeout_seconds),
	}
}

// DefaultColumnFamilyConfig returns a default column family configuration.
func DefaultColumnFamilyConfig() ColumnFamilyConfig {
	cConfig := C.tidesdb_default_column_family_config()
	return cfConfigFromC(&cConfig)
}

// cfConfigFromC converts a C column family configuration to its Go form.
func cfConfigFromC(c *C.tidesdb_column_family_config_t) ColumnFamilyConfig {
	config := ColumnFamilyConfig{
		Name:                       C.GoString(&c.name[0]),
		LevelSizeRatio:             uint64(c.level_size_ratio),
		MinLevels:                  int(c.min_levels),
		DividingLevelOffset:        int(c.dividing_level_offset),
		KeepValuesInline:           c.keep_values_inline != 0,
		BtreeKlogBlockSize:         uint64(c.btree_klog_block_size),
		EnableBloomFilter:          c.enable_bloom_filter != 0,
		BloomFPR:                   float64(c.bloom_fpr),
		DefaultIsolationLevel:      IsolationLevel(c.default_isolation_level),
		L1FileCountTrigger:         int(c.l1_file_count_trigger),
		TombstoneDensityTrigger:    float64(c.tombstone_density_trigger),
		TombstoneDensityMinEntries: uint64(c.tombstone_density_min_entries),
	}
	n := int(c.encoding_count)
	if n > MaxEncodingPipeline {
		n = MaxEncodingPipeline
	}
	for i := 0; i < n; i++ {
		config.EncodingPipeline = append(config.EncodingPipeline, CompressionAlgorithm(c.encoding_pipeline[i]))
	}
	return config
}

// toC converts a column family configuration to its C form. NoCompression stages
// are skipped, and a pipeline longer than MaxEncodingPipeline is refused rather
// than truncated. The commit hook is left unset; it is installed with SetCommitHook.
func (config ColumnFamilyConfig) toC() (C.tidesdb_column_family_config_t, error) {
	var cConfig C.tidesdb_column_family_config_t
	cConfig.level_size_ratio = C.size_t(config.LevelSizeRatio)
	cConfig.min_levels = C.int(config.MinLevels)
	cConfig.dividing_level_offset = C.int(config.DividingLevelOffset)
	cConfig.keep_values_inline = boolToInt(config.KeepValuesInline)
	cConfig.btree_klog_block_size = C.size_t(config.BtreeKlogBlockSize)
	cConfig.enable_bloom_filter = boolToInt(config.EnableBloomFilter)
	cConfig.bloom_fpr = C.double(config.BloomFPR)
	cConfig.default_isolation_level = C.tidesdb_isolation_level_t(config.DefaultIsolationLevel)
	cConfig.l1_file_count_trigger = C.int(config.L1FileCountTrigger)
	cConfig.tombstone_density_trigger = C.double(config.TombstoneDensityTrigger)
	cConfig.tombstone_density_min_entries = C.uint64_t(config.TombstoneDensityMinEntries)

	n := 0
	for _, algo := range config.EncodingPipeline {
		if algo == NoCompression {
			continue
		}
		if n == MaxEncodingPipeline {
			return cConfig, errInvalid("encoding pipeline has more than the maximum number of stages")
		}
		cConfig.encoding_pipeline[n] = C.uint8_t(algo)
		n++
	}
	cConfig.encoding_count = C.uint8_t(n)
	return cConfig, nil
}

// Open opens a TidesDB instance with the given configuration. A directory can be
// open in only one handle at a time, so a second open of it fails with ErrLocked.
// On POSIX systems an open made as root is refused with ErrRootExecution.
func Open(config Config) (*TidesDB, error) {
	cPath := C.CString(config.DBPath)
	defer C.free(unsafe.Pointer(cPath))

	cConfig := C.tidesdb_config_t{
		db_path:                           cPath,
		num_flush_threads:                 C.int(config.NumFlushThreads),
		num_compaction_threads:            C.int(config.NumCompactionThreads),
		log_level:                         C.tidesdb_log_level_t(config.LogLevel),
		block_cache_size:                  C.size_t(config.BlockCacheSize),
		max_open_sstables:                 C.size_t(config.MaxOpenSSTables),
		log_to_file:                       boolToInt(config.LogToFile),
		log_truncation_at:                 C.size_t(config.LogTruncationAt),
		memtable_write_buffer_size:        C.size_t(config.MemtableWriteBufferSize),
		memtable_skip_list_max_level:      C.int(config.MemtableSkipListMaxLevel),
		memtable_skip_list_probability:    C.float(config.MemtableSkipListProbability),
		memtable_sync_mode:                C.int(config.MemtableSyncMode),
		memtable_sync_interval_us:         C.uint64_t(config.MemtableSyncIntervalUs),
		value_separation_threshold:        C.size_t(config.ValueSeparationThreshold),
		vlog_segment_size:                 C.size_t(config.VlogSegmentSize),
		memtable_l0_queue_stall_threshold: C.int(config.MemtableL0QueueStallThreshold),
		memtable_idle_flush_seconds:       C.int(config.MemtableIdleFlushSeconds),
		txn_timeout_seconds:               C.int64_t(config.TxnTimeoutSeconds),
	}

	var db *C.tidesdb_t
	result := C.tidesdb_open(&cConfig, &db)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to open database")
	}

	return &TidesDB{db: db}, nil
}

// Close flushes and closes a TidesDB instance. Every transaction, snapshot and
// iterator derived from it must be freed first, and no other goroutine may be
// inside a call on it. Closing an already closed instance does nothing.
func (db *TidesDB) Close() error {
	if db == nil || db.db == nil {
		return nil
	}
	forgetCommitHooks(db.db)
	result := C.tidesdb_close(db.db)
	db.db = nil
	return errorFromCode(result, "failed to close database")
}

// Backup writes a directly openable copy of the committed database state into dir,
// which must be absent or empty. Commits are held briefly while the backup drains
// in-flight writes; a commit or prepare held past the wait bound returns ErrLocked
// and has aborted its transaction.
func (db *TidesDB) Backup(dir string) error {
	if db == nil || db.db == nil {
		return errInvalid("failed to backup database")
	}
	cDir := C.CString(dir)
	defer C.free(unsafe.Pointer(cDir))

	result := C.tidesdb_backup(db.db, cDir)
	return errorFromCode(result, "failed to backup database")
}

// Checkpoint establishes a durability barrier in the live database. It flushes the
// memtable to L1, then forces the value log, the write-ahead log and the manifest to
// disk regardless of the configured sync mode. It writes no copy; use Backup for that.
func (db *TidesDB) Checkpoint() error {
	if db == nil || db.db == nil {
		return errInvalid("failed to checkpoint database")
	}
	result := C.tidesdb_checkpoint(db.db)
	return errorFromCode(result, "failed to checkpoint database")
}

// CreateColumnFamily creates a new column family with the given configuration.
// The name argument is authoritative and config.Name is ignored.
func (db *TidesDB) CreateColumnFamily(name string, config ColumnFamilyConfig) error {
	if db == nil || db.db == nil {
		return errInvalid("failed to create column family")
	}
	cConfig, err := config.toC()
	if err != nil {
		return err
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	result := C.tidesdb_create_column_family(db.db, cName, &cConfig)
	return errorFromCode(result, "failed to create column family")
}

// DropColumnFamily drops a column family and all of its data. It cannot be undone,
// and every ColumnFamily handle for the family is invalid afterwards.
func (db *TidesDB) DropColumnFamily(name string) error {
	if db == nil || db.db == nil {
		return errInvalid("failed to drop column family")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	if cf := C.tidesdb_get_column_family(db.db, cName); cf != nil {
		forgetCommitHook(cf)
	}
	result := C.tidesdb_drop_column_family(db.db, cName)
	return errorFromCode(result, "failed to drop column family")
}

// RenameColumnFamily atomically renames a column family. The shared memtable is
// flushed first. It returns ErrLocked when the family stayed under compaction for
// the whole quiesce window. Existing handles stay valid but keep reporting the old
// name from Name.
func (db *TidesDB) RenameColumnFamily(oldName, newName string) error {
	if db == nil || db.db == nil {
		return errInvalid("failed to rename column family")
	}
	cOldName := C.CString(oldName)
	defer C.free(unsafe.Pointer(cOldName))
	cNewName := C.CString(newName)
	defer C.free(unsafe.Pointer(cNewName))

	result := C.tidesdb_rename_column_family(db.db, cOldName, cNewName)
	return errorFromCode(result, "failed to rename column family")
}

// CloneColumnFamily creates a point-in-time copy of a column family under a new
// name. Everything written to the source before the call is included and later
// writes are not. A commit hook on the source is not copied.
func (db *TidesDB) CloneColumnFamily(sourceName, destName string) error {
	if db == nil || db.db == nil {
		return errInvalid("failed to clone column family")
	}
	cSourceName := C.CString(sourceName)
	defer C.free(unsafe.Pointer(cSourceName))
	cDestName := C.CString(destName)
	defer C.free(unsafe.Pointer(cDestName))

	result := C.tidesdb_clone_column_family(db.db, cSourceName, cDestName)
	return errorFromCode(result, "failed to clone column family")
}

// GetColumnFamily retrieves a column family by name. It returns an error carrying
// ErrNotFound when no family has that name.
func (db *TidesDB) GetColumnFamily(name string) (*ColumnFamily, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get column family")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))

	cf := C.tidesdb_get_column_family(db.db, cName)
	if cf == nil {
		return nil, &Error{Code: ErrNotFound, Context: "column family not found: " + name}
	}

	return &ColumnFamily{db: db.db, cf: cf, name: name}, nil
}

// ListColumnFamilies lists all column families in the database.
func (db *TidesDB) ListColumnFamilies() ([]string, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to list column families")
	}
	var names **C.char
	var count C.int

	result := C.tidesdb_list_column_families(db.db, &names, &count)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to list column families")
	}

	if count == 0 || names == nil {
		return []string{}, nil
	}

	namesSlice := unsafe.Slice(names, int(count))
	resultNames := make([]string, count)

	for i := 0; i < int(count); i++ {
		resultNames[i] = C.GoString(namesSlice[i])
		C.tidesdb_free(unsafe.Pointer(namesSlice[i]))
	}
	C.tidesdb_free(unsafe.Pointer(names))

	return resultNames, nil
}

// FlushMemtable rotates the shared memtable and flushes it to sstables, waiting a
// bounded time for the immutable queue to drain. It returns ErrLocked when the queue
// had not drained in time; the flush itself carries on.
func (db *TidesDB) FlushMemtable() error {
	if db == nil || db.db == nil {
		return errInvalid("failed to flush memtable")
	}
	result := C.tidesdb_flush_memtable(db.db)
	return errorFromCode(result, "failed to flush memtable")
}

// IsFlushing reports whether an immutable memtable is queued or being flushed.
func (db *TidesDB) IsFlushing() bool {
	if db == nil || db.db == nil {
		return false
	}
	return C.tidesdb_is_flushing(db.db) != 0
}

// SyncWal forces an fsync of the shared write-ahead log, for explicit durability
// control under SyncNone or SyncInterval.
func (db *TidesDB) SyncWal() error {
	if db == nil || db.db == nil {
		return errInvalid("failed to sync WAL")
	}
	result := C.tidesdb_sync_wal(db.db)
	return errorFromCode(result, "failed to sync WAL")
}

// OldestReadableSeq returns the oldest sequence BeginTxnAtSeq still accepts. It only
// rises while the database is open and is not persisted across a reopen.
func (db *TidesDB) OldestReadableSeq() uint64 {
	if db == nil || db.db == nil {
		return 0
	}
	return uint64(C.tidesdb_oldest_readable_seq(db.db))
}

// Name returns the name the handle was looked up by. After a rename it keeps
// reporting that name; GetStats reports the current one in Config.Name.
func (cf *ColumnFamily) Name() string {
	return cf.name
}

// Compact synchronously runs one forced compaction pass on the column family,
// merging even when no trigger is due. It returns ErrLocked at once when a
// compaction already holds the family.
func (cf *ColumnFamily) Compact() error {
	result := C.tidesdb_compact(cf.db, cf.cf)
	return errorFromCode(result, "failed to compact column family")
}

// CompactRange synchronously compacts every sstable whose key range overlaps
// [startKey, endKey), merging toward the largest level affected. A nil endpoint is
// unbounded, but both nil is rejected; use Compact for that. It returns ErrLocked
// when a compaction already holds the family or the layout moved while it planned.
func (cf *ColumnFamily) CompactRange(startKey, endKey []byte) error {
	result := C.tidesdb_compact_range(cf.db, cf.cf, bytesPtr(startKey), C.size_t(len(startKey)),
		bytesPtr(endKey), C.size_t(len(endKey)))
	return errorFromCode(result, "failed to compact range")
}

// IsCompacting reports whether the column family has a compaction in progress.
func (cf *ColumnFamily) IsCompacting() bool {
	return C.tidesdb_is_compacting(cf.cf) != 0
}

// UpdateRuntimeConfig applies a new configuration to the column family. Every field
// may change. If persistToDisk is true the configuration is saved in the manifest,
// otherwise it lasts until the database is reopened. config.Name is ignored. Start
// from GetStats().Config to change one field and keep the rest.
func (cf *ColumnFamily) UpdateRuntimeConfig(config ColumnFamilyConfig, persistToDisk bool) error {
	cConfig, err := config.toC()
	if err != nil {
		return err
	}
	result := C.tidesdb_cf_update_runtime_config(cf.db, cf.cf, &cConfig, boolToInt(persistToDisk))
	return errorFromCode(result, "failed to update runtime config")
}
