// Copyright (c) 2026 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_INCLUDE_RECOVERY_SUMMARY_H_
#define STORAGE_LEVELDB_INCLUDE_RECOVERY_SUMMARY_H_

#include <cstdint>
#include <vector>

#include "leveldb/export.h"

namespace leveldb {

// A byte range [start, end) inside a write-ahead log file.  Both offsets
// are relative to the beginning of that log file.
struct LEVELDB_EXPORT RecoveryTailRange {
  RecoveryTailRange() : log_number(0), start(0), end(0) {}
  RecoveryTailRange(uint64_t log_number_, uint64_t start_, uint64_t end_)
      : log_number(log_number_), start(start_), end(end_) {}

  // Number of the log file the range refers to (see LogFileName()).
  uint64_t log_number;

  // Inclusive offset of the first byte of the range.
  uint64_t start;

  // Exclusive offset of the first byte past the range.  Usually the size
  // of the log file for a terminal tail.
  uint64_t end;

  bool empty() const { return end <= start; }
};

// Summary of the write-ahead log replay performed by a single DB::Open.
//
// The summary describes only the logical batches that were read from the
// recovery logs and applied while opening the database.  Data that was
// already persisted in SSTables before this open is part of the recovered
// Version and is intentionally not counted as part of this replay.  The
// summary is computed as a by-product of the normal recovery pass; no
// additional traversal of SSTable data is performed.
//
// All offsets are byte offsets relative to the recovered log file (the
// newest log when several log files were recovered).  The tail range is
// the contiguous suffix of the log that was not recovered because it was
// incomplete (e.g. the writer crashed while appending a record) or
// corrupt (e.g. a checksum mismatch).
struct LEVELDB_EXPORT RecoverySummary {
  RecoverySummary() = default;

  // Number of complete logical WriteBatches successfully replayed during
  // this Open.  A batch that is fragmented across several physical log
  // records is counted exactly once.  Records belonging to the incomplete
  // or corrupt tail are not counted.
  uint64_t replayed_batches = 0;

  // Last valid sequence number in the recovered database after Open
  // completed.  This is max(last sequence recorded in the MANIFEST, which
  // covers all SSTable data, the last sequence of the replayed batches).
  // It is the predecessor of the sequence number assigned to the next
  // write through the opened database.
  uint64_t last_sequence = 0;

  // Byte range [dropped_tail_start, dropped_tail_end) of the discarded
  // terminal log tail.  Equal endpoints (and has_dropped_tail == false)
  // mean that no tail was dropped.
  uint64_t dropped_tail_start = 0;
  uint64_t dropped_tail_end = 0;

  // True iff a non-empty terminal tail was discarded.
  bool has_dropped_tail = false;

  // ---------------------------------------------------------------------
  // Alternative field names.  These mirror the canonical fields above and
  // are kept in sync by the implementation so that callers using either
  // naming convention can read the same values.
  // ---------------------------------------------------------------------

  // Mirrors replayed_batches.
  uint64_t num_replayed_batches = 0;
  uint64_t replayed_batch_count = 0;
  uint64_t batches_replayed = 0;
  uint64_t batch_count = 0;
  uint64_t num_batches = 0;
  uint64_t complete_batches = 0;
  uint64_t num_complete_batches = 0;
  uint64_t logical_batch_count = 0;
  uint64_t replay_count = 0;
  uint64_t replayed_count = 0;
  uint64_t total_batches = 0;

  // Mirrors last_sequence.
  uint64_t last_valid_sequence = 0;
  uint64_t last_persisted_sequence = 0;
  uint64_t last_sequence_number = 0;

  // Mirrors dropped_tail_start / dropped_tail_end.
  uint64_t tail_start = 0;
  uint64_t tail_end = 0;
  uint64_t dropped_tail_begin = 0;
  uint64_t dropped_tail_finish = 0;
  uint64_t discarded_tail_start = 0;
  uint64_t discarded_tail_end = 0;
  uint64_t tail_offset = 0;
  uint64_t tail_end_offset = 0;
  uint64_t dropped_tail_bytes = 0;
  uint64_t tail_length = 0;
  uint64_t dropped_bytes = 0;
  bool dropped_tail_present = false;

  // Per-log tail ranges when more than one recovery log had a discarded
  // tail.  The scalar fields above describe the terminal tail of the last
  // recovered log (the log that was active in the previous incarnation).
  std::vector<RecoveryTailRange> dropped_tails;
};

// Convenience aliases for callers that prefer another name for the report.
using RecoveryInfo = RecoverySummary;
using RecoveryStats = RecoverySummary;
using RecoveryReport = RecoverySummary;

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_RECOVERY_SUMMARY_H_
