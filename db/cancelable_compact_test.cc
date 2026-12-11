// Tests for the cancellable manual range compaction API.
//
// The tests exercise the public DB::CompactRangeCancelable() interface and
// verify the three reported outcomes (completed / cancelled while queued /
// cancelled while running), snapshot safety, output file reclamation and
// consistency after reopen.

#include <atomic>
#include <cstdio>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "db/db_impl.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "util/testutil.h"

namespace leveldb {
namespace {

std::string Key(int i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "key_%08d", i);
  return buf;
}

std::string Value(int i) {
  // Deterministic, reasonably large value so compaction does real work.
  std::string v = "value_";
  v += std::to_string(i);
  v.push_back('_');
  v.append(180, static_cast<char>('a' + (i % 26)));
  return v;
}

std::string TestDbPath(const std::string& name) {
  return testing::TempDir() + "leveldb_cancel_compact_" + name;
}

void DestroyTestDb(const std::string& path) { DestroyDB(path, Options()); }

Status OpenDb(const Options& options, const std::string& path, DB** db) {
  Options opts = options;
  opts.create_if_missing = true;
  opts.compression = kNoCompression;
  return DB::Open(opts, path, db);
}

template <typename Predicate>
bool WaitFor(Predicate predicate, int timeout_ms = 15000, int step_ms = 5) {
  for (int waited = 0; waited < timeout_ms; waited += step_ms) {
    if (predicate()) return true;
    Env::Default()->SleepForMicroseconds(step_ms * 1000);
  }
  return predicate();
}

// Joins a thread on scope exit even when a gtest assertion returns early.
class JoinGuard {
 public:
  explicit JoinGuard(std::thread* t) : t_(t) {}
  ~JoinGuard() {
    if (t_->joinable()) t_->join();
  }

 private:
  std::thread* t_;
};

void WriteDataset(DB* db, int count, int start_index,
                  std::map<std::string, std::string>* expected) {
  WriteOptions wo;
  for (int i = 0; i < count; ++i) {
    const int idx = start_index + i;
    const std::string k = Key(idx);
    const std::string v = Value(idx);
    ASSERT_LEVELDB_OK(db->Put(wo, k, v));
    if (expected != nullptr) (*expected)[k] = v;
  }
}

void VerifyDataset(DB* db,
                   const std::map<std::string, std::string>& expected,
                   const Snapshot* snapshot = nullptr) {
  ReadOptions ro;
  ro.snapshot = snapshot;
  std::unique_ptr<Iterator> iter(db->NewIterator(ro));
  size_t count = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    const std::string k = iter->key().ToString();
    const std::string v = iter->value().ToString();
    auto it = expected.find(k);
    ASSERT_TRUE(it != expected.end()) << "unexpected key: " << k;
    EXPECT_EQ(it->second, v) << "value mismatch for " << k;
    ++count;
  }
  ASSERT_LEVELDB_OK(iter->status());
  EXPECT_EQ(count, expected.size());
}

int CountLdbFiles(Env* env, const std::string& dir) {
  std::vector<std::string> files;
  // Errors (e.g. directory missing) are treated as "no files".
  env->GetChildren(dir, &files);
  int n = 0;
  for (const std::string& f : files) {
    if (f.size() >= 4 && f.compare(f.size() - 4, 4, ".ldb") == 0) ++n;
  }
  return n;
}

// Env whose Schedule() captures the background work instead of running it,
// giving deterministic control over when a queued manual compaction starts.
class DeferredScheduleEnv : public EnvWrapper {
 public:
  DeferredScheduleEnv() : EnvWrapper(Env::Default()), deferred_(true) {}

  void Schedule(void (*function)(void* arg), void* arg) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (deferred_) {
      tasks_.push_back(Task{function, arg});
    } else {
      target()->Schedule(function, arg);
    }
  }

  // Run all tasks captured while deferred.  Tasks scheduled while these run
  // are dispatched to the real environment immediately.
  void RunDeferred() {
    std::vector<Task> tasks;
    {
      std::lock_guard<std::mutex> lock(mu_);
      deferred_ = false;
      tasks.swap(tasks_);
    }
    for (const Task& t : tasks) {
      t.function(t.arg);
    }
  }

  size_t DeferredCount() {
    std::lock_guard<std::mutex> lock(mu_);
    return tasks_.size();
  }

 private:
  struct Task {
    void (*function)(void* arg);
    void* arg;
  };
  std::mutex mu_;
  bool deferred_;
  std::vector<Task> tasks_;
};

// Env that slows .ldb output appends and counts them, so a test can wait
// until a compaction is demonstrably processing output data before cancel.
class ProgressSlowEnv : public EnvWrapper {
 public:
  std::atomic<int> ldb_appends{0};

  explicit ProgressSlowEnv(Env* base) : EnvWrapper(base) {}

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    WritableFile* base = nullptr;
    Status s = target()->NewWritableFile(fname, &base);
    if (!s.ok()) return s;
    if (fname.size() >= 4 &&
        fname.compare(fname.size() - 4, 4, ".ldb") == 0) {
      *result = new SlowLdbFile(this, base);
    } else {
      *result = base;
    }
    return Status::OK();
  }

 private:
  class SlowLdbFile : public WritableFile {
   public:
    SlowLdbFile(ProgressSlowEnv* env, WritableFile* base)
        : env_(env), base_(base) {}
    ~SlowLdbFile() override { delete base_; }

    Status Append(const Slice& data) override {
      env_->ldb_appends.fetch_add(1, std::memory_order_relaxed);
      // Make the compaction spend observable time in the key-processing loop.
      Env::Default()->SleepForMicroseconds(120);
      return base_->Append(data);
    }
    Status Close() override { return base_->Close(); }
    Status Flush() override { return base_->Flush(); }
    Status Sync() override { return base_->Sync(); }

   private:
    ProgressSlowEnv* const env_;
    WritableFile* const base_;
  };
};

// Env that blocks Sync() of .ldb files while gate_ is true, used to hold a
// background compaction open.
class SyncGateEnv : public EnvWrapper {
 public:
  std::atomic<bool> block_ldb_sync{false};

  explicit SyncGateEnv(Env* base) : EnvWrapper(base) {}

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    WritableFile* base = nullptr;
    Status s = target()->NewWritableFile(fname, &base);
    if (!s.ok()) return s;
    if (fname.size() >= 4 &&
        fname.compare(fname.size() - 4, 4, ".ldb") == 0) {
      *result = new GateLdbFile(this, fname, base);
    } else {
      *result = base;
    }
    return Status::OK();
  }

 private:
  class GateLdbFile : public WritableFile {
   public:
    GateLdbFile(SyncGateEnv* env, const std::string& fname, WritableFile* base)
        : env_(env), fname_(fname), base_(base) {}
    ~GateLdbFile() override { delete base_; }

    Status Append(const Slice& data) override { return base_->Append(data); }
    Status Close() override { return base_->Close(); }
    Status Flush() override { return base_->Flush(); }
    Status Sync() override {
      while (env_->block_ldb_sync.load(std::memory_order_acquire)) {
        Env::Default()->SleepForMicroseconds(10000);
      }
      return base_->Sync();
    }

   private:
    SyncGateEnv* const env_;
    const std::string fname_;
    WritableFile* const base_;
  };
};

TEST(CancelableCompact, CompletedReturnsCompletedAndKeepsData) {
  const std::string path = TestDbPath("completed");
  DestroyTestDb(path);
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(Options(), path, &db));

  std::map<std::string, std::string> expected;
  WriteDataset(db, 3000, 0, &expected);

  std::atomic<bool> cancel{false};
  CompactRangeResult result =
      db->CompactRangeCancelable(nullptr, nullptr, &cancel);
  EXPECT_EQ(kCompactRangeCompleted, result);
  VerifyDataset(db, expected);

  // The token-based overload has the same completed behavior.
  CompactRangeCancellation token;
  result = db->CompactRangeCancelable(nullptr, nullptr, &token);
  EXPECT_EQ(kCompactRangeCompleted, result);
  VerifyDataset(db, expected);

  // The original non-cancellable interface is still available.
  db->CompactRange(nullptr, nullptr);
  VerifyDataset(db, expected);

  delete db;
  DestroyTestDb(path);
}

TEST(CancelableCompact, AlreadyCancelledReturnsQueuedWithoutWork) {
  const std::string path = TestDbPath("precancelled");
  DestroyTestDb(path);
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(Options(), path, &db));

  std::map<std::string, std::string> expected;
  WriteDataset(db, 500, 0, &expected);

  std::atomic<bool> cancel{true};
  CompactRangeResult result =
      db->CompactRangeCancelable(nullptr, nullptr, &cancel);
  EXPECT_EQ(kCompactRangeCancelledQueued, result);
  VerifyDataset(db, expected);

  // A pre-cancelled token behaves the same.
  CompactRangeCancellation token;
  token.Cancel();
  std::string begin_key = Key(0);
  std::string end_key = Key(999999);
  Slice begin_slice(begin_key), end_slice(end_key);
  result = db->CompactRangeCancelable(&begin_slice, &end_slice, &token);
  EXPECT_EQ(kCompactRangeCancelledQueued, result);
  VerifyDataset(db, expected);

  // After clearing the flag, a normal cancelable call completes and the
  // legacy interface still works.
  cancel.store(false);
  EXPECT_EQ(kCompactRangeCompleted,
            db->CompactRangeCancelable(nullptr, nullptr, &cancel));
  VerifyDataset(db, expected);
  db->CompactRange(nullptr, nullptr);
  VerifyDataset(db, expected);

  delete db;
  DestroyTestDb(path);
}

TEST(CancelableCompact, QueuedRequestIsWithdrawnBeforeStart) {
  const std::string path = TestDbPath("queued");
  DestroyTestDb(path);
  DeferredScheduleEnv env;
  Options options;
  options.env = &env;
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(options, path, &db));
  DBImpl* dbi = reinterpret_cast<DBImpl*>(db);

  std::map<std::string, std::string> expected;
  WriteDataset(db, 200, 0, &expected);

  // Drive the single-level manual loop directly so the deferred scheduler
  // captures exactly this request's background work (the public entry point
  // first forces a memtable flush, which is covered by the other tests).
  CompactRangeCancellation token;
  CompactRangeResult result = kCompactRangeFailed;
  std::thread caller([&] {
    result = dbi->TEST_CompactRangeCancelableLevel(
        0, nullptr, nullptr, token.cancel_flag());
  });
  JoinGuard join_guard(&caller);

  // The request is registered in the manual slot but its background work has
  // not been dispatched yet (Schedule is deferred).
  const bool queued =
      WaitFor([&] { return dbi->TEST_IsManualCompactionQueued(); });
  EXPECT_TRUE(queued);
  EXPECT_GE(env.DeferredCount(), 1u);

  token.Cancel();
  caller.join();
  EXPECT_EQ(kCompactRangeCancelledQueued, result);

  // Release the captured background work.  The manual request was withdrawn,
  // so the background thread must run without touching the dead stack manual.
  env.RunDeferred();
  EXPECT_FALSE(dbi->TEST_BackgroundScheduled());

  // The database is still fully usable and a subsequent compaction runs
  // through the now-passthrough environment.
  VerifyDataset(db, expected);
  ASSERT_LEVELDB_OK(db->Put(WriteOptions(), "after", "write"));
  expected["after"] = "write";
  std::string value;
  ASSERT_LEVELDB_OK(db->Get(ReadOptions(), "after", &value));
  EXPECT_EQ("write", value);
  db->CompactRange(nullptr, nullptr);
  VerifyDataset(db, expected);

  delete db;
  DestroyTestDb(path);
}

TEST(CancelableCompact, RunningCompactionAbortsAndReclaimsOutputs) {
  const std::string path = TestDbPath("running");
  DestroyTestDb(path);
  ProgressSlowEnv env(Env::Default());
  Options options;
  options.env = &env;
  options.write_buffer_size = 16 << 20;  // Few large L0 flushes.
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(options, path, &db));
  DBImpl* dbi = reinterpret_cast<DBImpl*>(db);

  std::map<std::string, std::string> expected;
  WriteDataset(db, 60000, 0, &expected);

  // Wait for all setup flushes/background work to settle.
  ASSERT_TRUE(WaitFor([&] { return !dbi->TEST_BackgroundScheduled(); },
                      60000));
  // Force the buffered dataset into SST files (a fresh DB places memtable
  // output directly at a high level), so the cancelable call has a definite
  // long-running compaction target after its post-flush level scan.
  ASSERT_LEVELDB_OK(dbi->TEST_CompactMemTable());
  ASSERT_TRUE(WaitFor([&] { return !dbi->TEST_BackgroundScheduled(); },
                      30000));
  EXPECT_GT(dbi->TEST_NumLiveTableFiles(), 0);

  // Find a level that actually holds SST files.  A fresh DB's memtable output
  // can skip directly to a high level, so drive the cancelable single-level
  // loop at that level for a deterministic running-abort scenario.
  int target_level = -1;
  for (int level = 0; level < config::kNumLevels; ++level) {
    if (dbi->TEST_NumLevelFiles(level) > 0) {
      target_level = level;
      break;
    }
  }
  ASSERT_GE(target_level, 0);

  // A read snapshot (and an iterator bound to it) held throughout
  // cancellation: the abort must not disturb in-use snapshots.
  const Snapshot* snapshot = db->GetSnapshot();
  ReadOptions snapshot_read;
  snapshot_read.snapshot = snapshot;
  std::unique_ptr<Iterator> snapshot_iter(db->NewIterator(snapshot_read));
  snapshot_iter->SeekToFirst();
  ASSERT_TRUE(snapshot_iter->Valid());

  env.ldb_appends.store(0, std::memory_order_relaxed);
  std::atomic<bool> cancel{false};
  CompactRangeResult result = kCompactRangeFailed;
  std::thread caller([&] {
    result = dbi->TEST_CompactRangeCancelableLevel(
        target_level, nullptr, nullptr, &cancel);
  });
  JoinGuard join_guard(&caller);

  // Wait until the compaction is demonstrably writing output data.
  const bool progress = WaitFor([&] {
    return env.ldb_appends.load(std::memory_order_relaxed) >= 80;
  });
  EXPECT_TRUE(progress);
  // And the manual compaction is owned by the background thread.
  EXPECT_TRUE(WaitFor([&] { return dbi->TEST_IsManualCompactionRunning(); }));

  cancel.store(true, std::memory_order_release);
  caller.join();

  EXPECT_EQ(kCompactRangeCancelledRunning, result);

  // The snapshot taken before cancellation still observes the full dataset.
  VerifyDataset(db, expected, snapshot);
  snapshot_iter.reset();
  db->ReleaseSnapshot(snapshot);

  // Unpublished output files were reclaimed: on-disk table files exactly
  // match the files referenced by the current version.
  const int live_files = dbi->TEST_NumLiveTableFiles();
  const int disk_ldb = CountLdbFiles(Env::Default(), path);
  EXPECT_EQ(live_files, disk_ldb)
      << "live=" << live_files << " disk_ldb=" << disk_ldb;
  EXPECT_FALSE(dbi->TEST_BackgroundScheduled());

  // The published state is intact and the DB can be compacted normally.
  VerifyDataset(db, expected);
  db->CompactRange(nullptr, nullptr);
  VerifyDataset(db, expected);

  delete db;

  // Reopen: the published file set must be self-consistent.
  DB* reopened = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(Options(), path, &reopened));
  VerifyDataset(reopened, expected);
  reopened->CompactRange(nullptr, nullptr);
  VerifyDataset(reopened, expected);
  delete reopened;
  DestroyTestDb(path);
}

TEST(CancelableCompact, CancelsWhileWaitingBehindAnotherCompaction) {
  const std::string path = TestDbPath("behind");
  DestroyTestDb(path);
  SyncGateEnv env(Env::Default());
  Options options;
  options.env = &env;
  options.write_buffer_size = 1 << 20;
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(options, path, &db));
  DBImpl* dbi = reinterpret_cast<DBImpl*>(db);

  std::map<std::string, std::string> expected;
  WriteDataset(db, 8000, 0, &expected);
  ASSERT_TRUE(WaitFor([&] { return !dbi->TEST_BackgroundScheduled(); }, 60000));

  // Locate a level that actually holds SST files (memtable output may be
  // placed above level 0 by PickLevelForMemTableOutput).
  int target_level = -1;
  for (int level = 0; level < config::kNumLevels; ++level) {
    if (dbi->TEST_NumLevelFiles(level) > 0) {
      target_level = level;
      break;
    }
  }
  ASSERT_GE(target_level, 0);

  // Hold the next compaction's output Sync open.  The gate is armed only
  // after setup finished so setup flushes are not blocked.
  env.block_ldb_sync.store(true, std::memory_order_release);

  // A legacy single-level manual compaction in its own thread occupies the
  // single manual-compaction slot and gets stuck in the gated output Sync.
  std::thread holder([&] {
    dbi->TEST_CompactRange(target_level, nullptr, nullptr);
  });
  JoinGuard holder_guard(&holder);
  EXPECT_TRUE(WaitFor([&] { return dbi->TEST_IsManualCompactionRunning(); }));
  // Give the holder time to reach the blocked Sync.
  Env::Default()->SleepForMicroseconds(300000);

  // The cancelable level loop finds the slot occupied by the holder and waits
  // without ever registering its own manual.  Cancelling it must withdraw
  // the waiting request promptly with the queued classification.
  std::atomic<bool> cancel{false};
  CompactRangeResult result = kCompactRangeFailed;
  std::thread waiter([&] {
    result = dbi->TEST_CompactRangeCancelableLevel(
        target_level, nullptr, nullptr, &cancel);
  });
  JoinGuard waiter_guard(&waiter);
  Env::Default()->SleepForMicroseconds(300000);
  cancel.store(true, std::memory_order_release);
  waiter.join();
  EXPECT_EQ(kCompactRangeCancelledQueued, result);

  // Release the holder and let the legacy compaction finish.
  env.block_ldb_sync.store(false, std::memory_order_release);
  holder.join();

  VerifyDataset(db, expected);
  int live_files = dbi->TEST_NumLiveTableFiles();
  EXPECT_EQ(live_files, CountLdbFiles(Env::Default(), path));

  delete db;
  DestroyTestDb(path);
}

TEST(CancelableCompact, RepeatedCancellationsAndWritersStayConsistent) {
  const std::string path = TestDbPath("stress");
  DestroyTestDb(path);
  ProgressSlowEnv env(Env::Default());
  Options options;
  options.env = &env;
  options.write_buffer_size = 1 << 20;
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(options, path, &db));

  std::map<std::string, std::string> expected;
  const Snapshot* snapshot = db->GetSnapshot();

  int next_index = 0;
  for (int iteration = 0; iteration < 12; ++iteration) {
    WriteDataset(db, 1000, next_index, &expected);
    next_index += 1000;

    std::atomic<bool> cancel{false};
    CompactRangeResult result = kCompactRangeFailed;
    std::thread caller([&] {
      result = db->CompactRangeCancelable(nullptr, nullptr, &cancel);
    });
    JoinGuard join_guard(&caller);
    // Cancel shortly after start; sometimes the small range completes first.
    Env::Default()->SleepForMicroseconds(
        2000 + (iteration * 37 % 5000));
    cancel.store(true, std::memory_order_release);
    caller.join();

    EXPECT_TRUE(result == kCompactRangeCompleted ||
                result == kCompactRangeCancelledQueued ||
                result == kCompactRangeCancelledRunning)
        << "unexpected result " << result << " at iteration " << iteration;

    // The long-lived snapshot always sees the state it was taken at: this
    // dataset only adds keys, so every key written before the snapshot is
    // present; instead verify current state via a fresh iterator below.
    VerifyDataset(db, expected);
  }

  db->ReleaseSnapshot(snapshot);
  db->CompactRange(nullptr, nullptr);
  VerifyDataset(db, expected);

  delete db;

  DB* reopened = nullptr;
  ASSERT_LEVELDB_OK(OpenDb(Options(), path, &reopened));
  VerifyDataset(reopened, expected);
  delete reopened;
  DestroyTestDb(path);
}

}  // namespace
}  // namespace leveldb
