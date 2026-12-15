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

// CfStats is statistics about a column family. Memtable figures are database-level
// and live in DbStats.
type CfStats struct {
	// NumLevels is the deepest level that holds an sstable, 0 when nothing is flushed.
	NumLevels int
	// Config is a copy of the column family configuration; Config.Name is the
	// family's current name.
	Config ColumnFamilyConfig
	// LevelSizes is the on-disk size of each level; index 0 is L1.
	LevelSizes []uint64
	// LevelNumSSTables is the sstable count of each level.
	LevelNumSSTables []int
	// LevelKeyCounts is the key count of each level.
	LevelKeyCounts []uint64
	// LevelTombstoneCounts is the tombstone count of each level.
	LevelTombstoneCounts []uint64
	// TotalKeys is the distinct key count summed over every sstable.
	TotalKeys uint64
	// TotalDataSize is the family's own on-disk size, the sum of its key logs.
	// Separated values are counted in DbStats.VlogFileSize.
	TotalDataSize uint64
	// AvgKeySize is the average key length in bytes.
	AvgKeySize float64
	// AvgValueSize is the average value length in bytes.
	AvgValueSize float64
	// ReadAmp is the point lookup read amplification.
	ReadAmp float64
	// BtreeTotalNodes is the total btree node count.
	BtreeTotalNodes uint64
	// BtreeMaxHeight is the maximum btree height.
	BtreeMaxHeight uint32
	// BtreeAvgHeight is the average btree height.
	BtreeAvgHeight float64
	// TotalTombstones is the tombstone count summed over every sstable.
	TotalTombstones uint64
	// TombstoneRatio is TotalTombstones over TotalKeys.
	TombstoneRatio float64
	// MaxSSTDensity is the worst per-sstable tombstone density observed.
	MaxSSTDensity float64
	// MaxSSTDensityLevel is the 1-based level of MaxSSTDensity, 0 if none.
	MaxSSTDensityLevel int
	// WalBytesWritten is this family's attributed share of write-ahead log bytes.
	WalBytesWritten uint64
	// FlushBytesWritten is the on-disk bytes this family's flushes wrote.
	FlushBytesWritten uint64
	// CompactionBytesWritten is the on-disk bytes this family's compactions wrote.
	CompactionBytesWritten uint64
	// CompactionBytesRead is the on-disk bytes this family's compactions read.
	CompactionBytesRead uint64
	// UserBytesWritten is the logical key and value bytes committed to this family.
	UserBytesWritten uint64
	// CompactionCount is the compactions this family has run.
	CompactionCount uint64
	// UnflushedKeyCount is the distinct keys still only in the shared memtables.
	UnflushedKeyCount uint64
	// FilterResidentBytes is the memory this family's bloom filter directories hold
	// outside the block cache.
	FilterResidentBytes uint64
}

// CacheStats is statistics about the block cache.
type CacheStats struct {
	Enabled       bool
	TotalEntries  uint64
	TotalBytes    uint64
	Hits          uint64
	Misses        uint64
	HitRate       float64
	NumPartitions uint64
}

// DbStats is aggregate statistics across the entire database instance. The
// memtable, the value log and the MVCC clock are shared, so their figures live here.
type DbStats struct {
	NumColumnFamilies      int    // number of column families
	ImmutableMemtableCount int    // immutable memtables awaiting flush, the L0 queue depth
	CompactionPendingCount int    // compaction jobs queued
	TotalSstableCount      int    // sstables across every column family and level
	TotalDataSizeBytes     uint64 // on-disk key log bytes across every column family
	NumOpenSstables        int    // currently open sstable handles
	GlobalSeq              uint64 // current global sequence, the MVCC clock
	MinSnapshotSeq         uint64 // oldest frozen snapshot any live transaction holds
	ActiveTxnCount         int    // live registered transactions, read committed and stronger
	TxnMemoryBytes         int64  // bytes held by in-flight transactions
	TxnCommits             uint64 // transactions committed since open
	TxnConflicts           uint64 // commits and prepares refused with ErrConflict since open
	MemtableBytes          uint64 // memory the active memtable occupies
	IsFlushing             bool   // whether an immutable memtable is queued or flushing
	NextCFIndex            uint32 // next column family id to be assigned
	WalGeneration          uint64 // generation of the active write-ahead log

	// Write amplification counters, lifetime since open. WalBytesWritten is measured
	// at the shared log's append; the others are summed across every column family.
	FlushCount             uint64
	CompactionCount        uint64
	FlushBytesWritten      uint64
	CompactionBytesWritten uint64
	CompactionBytesRead    uint64
	WalBytesWritten        uint64
	UserBytesWritten       uint64

	// Value log figures.
	VlogFileSize          uint64 // total value log file size
	VlogValueCount        uint64 // values currently indexed in the value log
	VlogUsedBytes         uint64 // uncompressed length the indexed values represent
	VlogStoredBytes       uint64 // on-disk length of the indexed values
	VlogLiveBytes         uint64 // value log bytes the live sstables still reference
	VlogSegmentCount      uint64 // open value log segment files
	VlogBytesWritten      uint64 // value log bytes ever appended, reclamation included
	VlogDeadBytes         uint64 // value log bytes beyond what live values account for
	VlogReclaimCalls      uint64 // value log reclaims attempted
	VlogReclaimPasses     uint64 // value log reclaim passes that drained a segment
	VlogSegmentsRetired   uint64 // value log segment files a reclaim has unlinked
	VlogSegmentsDrainable uint64 // sealed segments worth draining

	// Write admission figures.
	WritesThrottled       uint64 // commits L0 admission made dwell
	WritesBlocked         uint64 // commits L0 admission made wait for the flush queue
	WriteStallUs          uint64 // total microseconds commits were held in L0 admission
	WriteStallCeilingHits uint64 // commits admitted only because the admission wait ceiling expired
}

// StallReason is a place a writer can be made to wait inside a write.
type StallReason int

const (
	// StallWalAppend is waiting on the write-ahead log.
	StallWalAppend StallReason = C.TDB_STALL_WAL_APPEND
	// StallRotateLock is waiting to take the rotation lock while another committer rotated.
	StallRotateLock StallReason = C.TDB_STALL_ROTATE_LOCK
	// StallRotateWork is performing a memtable rotation on everyone's behalf.
	StallRotateWork StallReason = C.TDB_STALL_ROTATE_WORK
	// StallAdmission is held by write admission because the unflushed backlog was too deep.
	StallAdmission StallReason = C.TDB_STALL_ADMISSION
	// StallManifestCommit is inside a manifest commit.
	StallManifestCommit StallReason = C.TDB_STALL_MANIFEST_COMMIT
	// NumStallReasons is the number of reasons, not itself a reason.
	NumStallReasons = C.TDB_STALL_COUNT
)

// String returns the library's stable short name of the reason.
func (r StallReason) String() string {
	return C.GoString(C.tidesdb_stall_reason_name(C.tidesdb_stall_reason_t(r)))
}

// StallStat is how much waiting one reason accounted for since the database opened.
type StallStat struct {
	Count   uint64 // how many times a writer waited here
	TotalUs uint64 // the summed wait in microseconds
	MaxUs   uint64 // the longest single wait in microseconds
}

// StallStats is every wait reason, indexed by StallReason.
type StallStats struct {
	Reasons [NumStallReasons]StallStat
}

// IoClass is a kind of file the engine writes.
type IoClass int

const (
	// IoSSTable is key logs, written by flush and compaction.
	IoSSTable IoClass = C.TDB_IO_SSTABLE
	// IoWal is the write-ahead log.
	IoWal IoClass = C.TDB_IO_WAL
	// IoVlog is value log segments.
	IoVlog IoClass = C.TDB_IO_VLOG
	// NumIoClasses is the number of classes, not itself a class.
	NumIoClasses = C.TDB_IO_COUNT
)

// String returns the library's stable short name of the class.
func (c IoClass) String() string {
	return C.GoString(C.tidesdb_io_class_name(C.tidesdb_io_class_t(c)))
}

// IoStat is what one class of file asked of the device since the database opened.
type IoStat struct {
	Ops     uint64 // writes issued
	Bytes   uint64 // bytes written
	TotalUs uint64 // summed time inside those writes in microseconds
	MaxUs   uint64 // the slowest single write in microseconds
}

// IoStats is every class, indexed by IoClass.
type IoStats struct {
	Classes [NumIoClasses]IoStat
}

// EncodingStats is what one encoding chain achieved on the data it wrote.
type EncodingStats struct {
	// IDs is the encoding ids in the order applied, empty when stored verbatim. Ids
	// that name a compression algorithm convert with CompressionAlgorithm(id).
	IDs []uint8
	// LogicalBytes is the size of the data before encoding.
	LogicalBytes uint64
	// StoredBytes is the size of the data on disk.
	StoredBytes uint64
	// ItemCount is values for the value log, sstables for the key logs.
	ItemCount uint64
}

// Ratio returns LogicalBytes over StoredBytes, 0 when nothing is stored.
func (e EncodingStats) Ratio() float64 {
	if e.StoredBytes == 0 {
		return 0
	}
	return float64(e.LogicalBytes) / float64(e.StoredBytes)
}

// RangeStats describes a key range for a query planner, both figures taken from
// one layout snapshot.
type RangeStats struct {
	// SSTablesOverlapping is the sorted runs a scan of the range would merge.
	SSTablesOverlapping uint64
	// EstimatedKeys is the live keys the range holds.
	EstimatedKeys uint64
	// KeysExact reports whether EstimatedKeys was counted rather than estimated.
	KeysExact bool
}

// GetStats retrieves statistics about a column family. It returns ErrLocked when
// descriptor pressure kept a level from being read.
func (cf *ColumnFamily) GetStats() (*CfStats, error) {
	var cStats C.tidesdb_cf_stats_t
	result := C.tidesdb_get_cf_stats(cf.cf, &cStats)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get stats")
	}

	stats := &CfStats{
		NumLevels:              int(cStats.num_levels),
		Config:                 cfConfigFromC(&cStats.config),
		TotalKeys:              uint64(cStats.total_keys),
		TotalDataSize:          uint64(cStats.total_data_size),
		AvgKeySize:             float64(cStats.avg_key_size),
		AvgValueSize:           float64(cStats.avg_value_size),
		ReadAmp:                float64(cStats.read_amp),
		BtreeTotalNodes:        uint64(cStats.btree_total_nodes),
		BtreeMaxHeight:         uint32(cStats.btree_max_height),
		BtreeAvgHeight:         float64(cStats.btree_avg_height),
		TotalTombstones:        uint64(cStats.total_tombstones),
		TombstoneRatio:         float64(cStats.tombstone_ratio),
		MaxSSTDensity:          float64(cStats.max_sst_density),
		MaxSSTDensityLevel:     int(cStats.max_sst_density_level),
		WalBytesWritten:        uint64(cStats.wal_bytes_written),
		FlushBytesWritten:      uint64(cStats.flush_bytes_written),
		CompactionBytesWritten: uint64(cStats.compaction_bytes_written),
		CompactionBytesRead:    uint64(cStats.compaction_bytes_read),
		UserBytesWritten:       uint64(cStats.user_bytes_written),
		CompactionCount:        uint64(cStats.compaction_count),
		UnflushedKeyCount:      uint64(cStats.unflushed_key_count),
		FilterResidentBytes:    uint64(cStats.filter_resident_bytes),
	}

	n := stats.NumLevels
	if n < 0 {
		n = 0
	}
	if n > MaxLevels {
		n = MaxLevels
	}
	stats.LevelSizes = make([]uint64, n)
	stats.LevelNumSSTables = make([]int, n)
	stats.LevelKeyCounts = make([]uint64, n)
	stats.LevelTombstoneCounts = make([]uint64, n)
	for i := 0; i < n; i++ {
		stats.LevelSizes[i] = uint64(cStats.level_sizes[i])
		stats.LevelNumSSTables[i] = int(cStats.level_num_sstables[i])
		stats.LevelKeyCounts[i] = uint64(cStats.level_key_counts[i])
		stats.LevelTombstoneCounts[i] = uint64(cStats.level_tombstone_counts[i])
	}

	return stats, nil
}

// EstimateCardinality estimates the distinct key count of the column family.
func (cf *ColumnFamily) EstimateCardinality() (uint64, error) {
	var estimate C.uint64_t
	result := C.tidesdb_cf_estimate_cardinality(cf.cf, &estimate)
	if result != C.TDB_SUCCESS {
		return 0, errorFromCode(result, "failed to estimate cardinality")
	}
	return uint64(estimate), nil
}

// RangeStats describes the key range [keyA, keyB) for a query planner, reporting
// what a scan of it would cost and how many live keys it holds. A range small
// enough to walk is counted exactly; a wider one is estimated from sstable metadata.
// It returns ErrLocked when the layout moved while it looked.
func (cf *ColumnFamily) RangeStats(keyA, keyB []byte) (*RangeStats, error) {
	var out C.tidesdb_range_stats_t
	result := C.tidesdb_range_stats(cf.db, cf.cf, bytesPtr(keyA), C.size_t(len(keyA)),
		bytesPtr(keyB), C.size_t(len(keyB)), &out)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get range stats")
	}
	return &RangeStats{
		SSTablesOverlapping: uint64(out.sstables_overlapping),
		EstimatedKeys:       uint64(out.estimated_keys),
		KeysExact:           out.keys_exact != 0,
	}, nil
}

// GetCacheStats retrieves statistics about the block cache.
func (db *TidesDB) GetCacheStats() (*CacheStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get cache stats")
	}
	var cStats C.tidesdb_cache_stats_t
	result := C.tidesdb_get_cache_stats(db.db, &cStats)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get cache stats")
	}

	return &CacheStats{
		Enabled:       cStats.enabled != 0,
		TotalEntries:  uint64(cStats.total_entries),
		TotalBytes:    uint64(cStats.total_bytes),
		Hits:          uint64(cStats.hits),
		Misses:        uint64(cStats.misses),
		HitRate:       float64(cStats.hit_rate),
		NumPartitions: uint64(cStats.num_partitions),
	}, nil
}

// GetDbStats retrieves aggregate statistics across the entire database instance.
func (db *TidesDB) GetDbStats() (*DbStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get database stats")
	}
	var s C.tidesdb_db_stats_t
	result := C.tidesdb_get_db_stats(db.db, &s)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get database stats")
	}

	return &DbStats{
		NumColumnFamilies:      int(s.num_column_families),
		ImmutableMemtableCount: int(s.immutable_memtable_count),
		CompactionPendingCount: int(s.compaction_pending_count),
		TotalSstableCount:      int(s.total_sstable_count),
		TotalDataSizeBytes:     uint64(s.total_data_size_bytes),
		NumOpenSstables:        int(s.num_open_sstables),
		GlobalSeq:              uint64(s.global_seq),
		MinSnapshotSeq:         uint64(s.min_snapshot_seq),
		ActiveTxnCount:         int(s.active_txn_count),
		TxnMemoryBytes:         int64(s.txn_memory_bytes),
		TxnCommits:             uint64(s.txn_commits),
		TxnConflicts:           uint64(s.txn_conflicts),
		MemtableBytes:          uint64(s.memtable_bytes),
		IsFlushing:             s.is_flushing != 0,
		NextCFIndex:            uint32(s.next_cf_index),
		WalGeneration:          uint64(s.wal_generation),

		FlushCount:             uint64(s.flush_count),
		CompactionCount:        uint64(s.compaction_count),
		FlushBytesWritten:      uint64(s.flush_bytes_written),
		CompactionBytesWritten: uint64(s.compaction_bytes_written),
		CompactionBytesRead:    uint64(s.compaction_bytes_read),
		WalBytesWritten:        uint64(s.wal_bytes_written),
		UserBytesWritten:       uint64(s.user_bytes_written),

		VlogFileSize:          uint64(s.vlog_file_size),
		VlogValueCount:        uint64(s.vlog_value_count),
		VlogUsedBytes:         uint64(s.vlog_used_bytes),
		VlogStoredBytes:       uint64(s.vlog_stored_bytes),
		VlogLiveBytes:         uint64(s.vlog_live_bytes),
		VlogSegmentCount:      uint64(s.vlog_segment_count),
		VlogBytesWritten:      uint64(s.vlog_bytes_written),
		VlogDeadBytes:         uint64(s.vlog_dead_bytes),
		VlogReclaimCalls:      uint64(s.vlog_reclaim_calls),
		VlogReclaimPasses:     uint64(s.vlog_reclaim_passes),
		VlogSegmentsRetired:   uint64(s.vlog_segments_retired),
		VlogSegmentsDrainable: uint64(s.vlog_segments_drainable),

		WritesThrottled:       uint64(s.writes_throttled),
		WritesBlocked:         uint64(s.writes_blocked),
		WriteStallUs:          uint64(s.write_stall_us),
		WriteStallCeilingHits: uint64(s.write_stall_ceiling_hits),
	}, nil
}

// GetStallStats reports where writers have been made to wait since the database
// opened, one StallStat per StallReason.
func (db *TidesDB) GetStallStats() (*StallStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get stall stats")
	}
	var s C.tidesdb_stall_stats_t
	result := C.tidesdb_get_stall_stats(db.db, &s)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get stall stats")
	}
	out := &StallStats{}
	for i := range out.Reasons {
		out.Reasons[i] = StallStat{
			Count:   uint64(s.reasons[i].count),
			TotalUs: uint64(s.reasons[i].total_us),
			MaxUs:   uint64(s.reasons[i].max_us),
		}
	}
	return out, nil
}

// GetIoStats reports what each class of file asked of the device since the
// database opened, one IoStat per IoClass.
func (db *TidesDB) GetIoStats() (*IoStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get io stats")
	}
	var s C.tidesdb_io_stats_t
	result := C.tidesdb_get_io_stats(db.db, &s)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get io stats")
	}
	out := &IoStats{}
	for i := range out.Classes {
		out.Classes[i] = IoStat{
			Ops:     uint64(s.classes[i].ops),
			Bytes:   uint64(s.classes[i].bytes),
			TotalUs: uint64(s.classes[i].total_us),
			MaxUs:   uint64(s.classes[i].max_us),
		}
	}
	return out, nil
}

// GetKlogEncodingStats reports what each encoding chain achieved on the key logs,
// one entry per chain the live sstables were written with.
func (db *TidesDB) GetKlogEncodingStats() ([]EncodingStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get klog encoding stats")
	}
	var out [C.TDB_MAX_ENCODING_CHAINS]C.tidesdb_encoding_stats_t
	var n C.size_t
	result := C.tidesdb_get_klog_encoding_stats(db.db, &out[0], C.TDB_MAX_ENCODING_CHAINS, &n)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get klog encoding stats")
	}
	return encodingStatsFromC(out[:], int(n)), nil
}

// GetVlogEncodingStats reports what each encoding chain achieved on the separated
// values in the value log.
func (db *TidesDB) GetVlogEncodingStats() ([]EncodingStats, error) {
	if db == nil || db.db == nil {
		return nil, errInvalid("failed to get vlog encoding stats")
	}
	var out [C.TDB_MAX_ENCODING_CHAINS]C.tidesdb_encoding_stats_t
	var n C.size_t
	result := C.tidesdb_get_vlog_encoding_stats(db.db, &out[0], C.TDB_MAX_ENCODING_CHAINS, &n)
	if result != C.TDB_SUCCESS {
		return nil, errorFromCode(result, "failed to get vlog encoding stats")
	}
	return encodingStatsFromC(out[:], int(n)), nil
}

// encodingStatsFromC converts the first n encoding stats entries to their Go form.
func encodingStatsFromC(in []C.tidesdb_encoding_stats_t, n int) []EncodingStats {
	if n > len(in) {
		n = len(in)
	}
	out := make([]EncodingStats, 0, n)
	for i := 0; i < n; i++ {
		e := EncodingStats{
			IDs:          []uint8{},
			LogicalBytes: uint64(in[i].logical_bytes),
			StoredBytes:  uint64(in[i].stored_bytes),
			ItemCount:    uint64(in[i].item_count),
		}
		count := int(in[i].id_count)
		if count > MaxEncodingPipeline {
			count = MaxEncodingPipeline
		}
		for j := 0; j < count; j++ {
			e.IDs = append(e.IDs, uint8(in[i].ids[j]))
		}
		out = append(out, e)
	}
	return out
}
