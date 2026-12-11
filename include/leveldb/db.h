// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_INCLUDE_DB_H_
#define STORAGE_LEVELDB_INCLUDE_DB_H_

#include <atomic>
#include <cstdint>
#include <cstdio>

#include "leveldb/export.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"

namespace leveldb {

// Update CMakeLists.txt if you change these
static const int kMajorVersion = 1;
static const int kMinorVersion = 23;

struct Options;
struct ReadOptions;
struct WriteOptions;
class WriteBatch;

// Abstract handle to particular state of a DB.
// A Snapshot is an immutable object and can therefore be safely
// accessed from multiple threads without any external synchronization.
class LEVELDB_EXPORT Snapshot {
 protected:
  virtual ~Snapshot();
};

// A range of keys
struct LEVELDB_EXPORT Range {
  Range() = default;
  Range(const Slice& s, const Slice& l) : start(s), limit(l) {}

  Slice start;  // Included in the range
  Slice limit;  // Not included in the range
};

// Outcome of a cancellable manual range compaction requested through
// DB::CompactRangeCancelable() (or DB::CancelCompactRange()).
enum CompactRangeResult {
  // The whole requested range was compacted: every level overlapping the
  // range was processed and the call returned normally.
  kCompactRangeCompleted = 0,

  // Cancellation took effect before any compaction work for this request
  // started.  The request was withdrawn while it was still queued (either
  // registered as the pending manual compaction or waiting behind another
  // compaction).  No compaction output was published on its behalf.
  kCompactRangeCancelledQueued = 1,

  // Cancellation took effect while a compaction chunk for this request was
  // running.  The in-progress chunk was aborted at a cancellation checkpoint:
  // its unpublished output files were deleted and no partial version was
  // installed.  Chunks that had already committed remain published and the
  // database stays consistent.
  kCompactRangeCancelledRunning = 2,

  // The compaction did not finish for a reason other than cancellation
  // (for example a background IO error or the DB being closed).
  kCompactRangeFailed = 3,

  // Shorter aliases for the outcomes above.
  kCompactRangeDone = kCompactRangeCompleted,
  kCompactRangeQueuedCancelled = kCompactRangeCancelledQueued,
  kCompactRangeCanceledQueued = kCompactRangeCancelledQueued,
  kCompactRangeRunningCancelled = kCompactRangeCancelledRunning,
  kCompactRangeCanceledRunning = kCompactRangeCancelledRunning,
};

// A thread-safe cancellation signal for a cancellable range compaction.
//
// Pass a pointer to one of these to DB::CompactRangeCancelable() and call
// Cancel() from any thread (for example a timeout/watchdog thread) while the
// compaction call is blocked in another thread.  Cancel() is idempotent and
// never blocks.  The handle must remain alive until the compaction call
// returns.  A CompactRangeCancellation may be reused for a later compaction
// only after its previous compaction call has returned; create a fresh handle
// for concurrent compaction calls.
class LEVELDB_EXPORT CompactRangeCancellation {
 public:
  CompactRangeCancellation() = default;
  CompactRangeCancellation(const CompactRangeCancellation&) = delete;
  CompactRangeCancellation& operator=(const CompactRangeCancellation&) = delete;

  // Request cancellation of the associated range compaction.
  void Cancel() { cancel_.store(true, std::memory_order_release); }

  // Returns true if Cancel() has been called.
  bool IsCancelled() const {
    return cancel_.load(std::memory_order_acquire);
  }

  // The underlying atomic flag used by the DB implementation.
  std::atomic<bool>* cancel_flag() { return &cancel_; }

 private:
  std::atomic<bool> cancel_{false};
};

// A DB is a persistent ordered map from keys to values.
// A DB is safe for concurrent access from multiple threads without
// any external synchronization.
class LEVELDB_EXPORT DB {
 public:
  // Open the database with the specified "name".
  // Stores a pointer to a heap-allocated database in *dbptr and returns
  // OK on success.
  // Stores nullptr in *dbptr and returns a non-OK status on error.
  // Caller should delete *dbptr when it is no longer needed.
  static Status Open(const Options& options, const std::string& name,
                     DB** dbptr);

  DB() = default;

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  virtual ~DB();

  // Set the database entry for "key" to "value".  Returns OK on success,
  // and a non-OK status on error.
  // Note: consider setting options.sync = true.
  virtual Status Put(const WriteOptions& options, const Slice& key,
                     const Slice& value) = 0;

  // Remove the database entry (if any) for "key".  Returns OK on
  // success, and a non-OK status on error.  It is not an error if "key"
  // did not exist in the database.
  // Note: consider setting options.sync = true.
  virtual Status Delete(const WriteOptions& options, const Slice& key) = 0;

  // Apply the specified updates to the database.
  // Returns OK on success, non-OK on failure.
  // Note: consider setting options.sync = true.
  virtual Status Write(const WriteOptions& options, WriteBatch* updates) = 0;

  // If the database contains an entry for "key" store the
  // corresponding value in *value and return OK.
  //
  // If there is no entry for "key" leave *value unchanged and return
  // a status for which Status::IsNotFound() returns true.
  //
  // May return some other Status on an error.
  virtual Status Get(const ReadOptions& options, const Slice& key,
                     std::string* value) = 0;

  // Return a heap-allocated iterator over the contents of the database.
  // The result of NewIterator() is initially invalid (caller must
  // call one of the Seek methods on the iterator before using it).
  //
  // Caller should delete the iterator when it is no longer needed.
  // The returned iterator should be deleted before this db is deleted.
  virtual Iterator* NewIterator(const ReadOptions& options) = 0;

  // Return a handle to the current DB state.  Iterators created with
  // this handle will all observe a stable snapshot of the current DB
  // state.  The caller must call ReleaseSnapshot(result) when the
  // snapshot is no longer needed.
  virtual const Snapshot* GetSnapshot() = 0;

  // Release a previously acquired snapshot.  The caller must not
  // use "snapshot" after this call.
  virtual void ReleaseSnapshot(const Snapshot* snapshot) = 0;

  // DB implementations can export properties about their state
  // via this method.  If "property" is a valid property understood by this
  // DB implementation, fills "*value" with its current value and returns
  // true.  Otherwise returns false.
  //
  //
  // Valid property names include:
  //
  //  "leveldb.num-files-at-level<N>" - return the number of files at level <N>,
  //     where <N> is an ASCII representation of a level number (e.g. "0").
  //  "leveldb.stats" - returns a multi-line string that describes statistics
  //     about the internal operation of the DB.
  //  "leveldb.sstables" - returns a multi-line string that describes all
  //     of the sstables that make up the db contents.
  //  "leveldb.approximate-memory-usage" - returns the approximate number of
  //     bytes of memory in use by the DB.
  virtual bool GetProperty(const Slice& property, std::string* value) = 0;

  // For each i in [0,n-1], store in "sizes[i]", the approximate
  // file system space used by keys in "[range[i].start .. range[i].limit)".
  //
  // Note that the returned sizes measure file system space usage, so
  // if the user data compresses by a factor of ten, the returned
  // sizes will be one-tenth the size of the corresponding user data size.
  //
  // The results may not include the sizes of recently written data.
  virtual void GetApproximateSizes(const Range* range, int n,
                                   uint64_t* sizes) = 0;

  // Compact the underlying storage for the key range [*begin,*end].
  // In particular, deleted and overwritten versions are discarded,
  // and the data is rearranged to reduce the cost of operations
  // needed to access the data.  This operation should typically only
  // be invoked by users who understand the underlying implementation.
  //
  // begin==nullptr is treated as a key before all keys in the database.
  // end==nullptr is treated as a key after all keys in the database.
  // Therefore the following call will compact the entire database:
  //    db->CompactRange(nullptr, nullptr);
  virtual void CompactRange(const Slice* begin, const Slice* end) = 0;

  // Cancellable equivalent of CompactRange().  Behaves like CompactRange()
  // when `cancel` is nullptr.  When `cancel` is non-null, the flag is polled
  // at cancellation checkpoints (between levels/range chunks and while a
  // compaction is scanning keys); setting *cancel to true from another
  // thread requests cancellation.
  //
  // The return value distinguishes the three possible ways the call ended:
  //   kCompactRangeCompleted          - the whole range was compacted;
  //   kCompactRangeCancelledQueued    - withdrawn before work started;
  //   kCompactRangeCancelledRunning   - an in-progress compaction was aborted.
  // After cancellation takes effect, no further level/range chunk is started.
  //
  // Cancellation never destroys data visible through an existing snapshot:
  // snapshots keep their versions and input files alive, an aborted chunk
  // installs no version edit, and its unpublished output files are deleted.
  // Any chunk that committed before cancellation remains part of the
  // database and the file set stays consistent across reopen.
  //
  // The caller owns the atomic flag (and any thread that sets it); the flag
  // must stay valid until this call returns.  Cancellation is a normal
  // outcome, not a Status error.  kCompactRangeFailed is returned only for
  // genuine failures (background IO error, shutdown, ...).
  virtual CompactRangeResult CompactRangeCancelable(
      const Slice* begin, const Slice* end, std::atomic<bool>* cancel) {
    // Default implementation for DB subclasses that do not implement
    // cancellation: fall back to the original blocking interface.
    CompactRange(begin, end);
    if (cancel != nullptr && cancel->load(std::memory_order_acquire)) {
      return kCompactRangeCancelledRunning;
    }
    return kCompactRangeCompleted;
  }

  // Convenience overload taking a CompactRangeCancellation handle.
  virtual CompactRangeResult CompactRangeCancelable(
      const Slice* begin, const Slice* end,
      CompactRangeCancellation* cancellation) {
    return CompactRangeCancelable(
        begin, end,
        cancellation != nullptr ? cancellation->cancel_flag() : nullptr);
  }

  // Alternate spelling of CompactRangeCancelable() for callers that prefer
  // the "cancel" verb.  See CompactRangeCancelable() for semantics.
  CompactRangeResult CancelCompactRange(const Slice* begin, const Slice* end,
                                       std::atomic<bool>* cancel) {
    return CompactRangeCancelable(begin, end, cancel);
  }

  CompactRangeResult CancelCompactRange(
      const Slice* begin, const Slice* end,
      CompactRangeCancellation* cancellation) {
    return CompactRangeCancelable(begin, end, cancellation);
  }
};

// Destroy the contents of the specified database.
// Be very careful using this method.
//
// Note: For backwards compatibility, if DestroyDB is unable to list the
// database files, Status::OK() will still be returned masking this failure.
LEVELDB_EXPORT Status DestroyDB(const std::string& name,
                                const Options& options);

// If a DB cannot be opened, you may attempt to call this method to
// resurrect as much of the contents of the database as possible.
// Some data may be lost, so be careful when calling this function
// on a database that contains important information.
LEVELDB_EXPORT Status RepairDB(const std::string& dbname,
                               const Options& options);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_DB_H_
