#pragma once

#include "blob_file_builder.h"
#include "blob_file_manager.h"
#include "blob_file_set.h"
#include "blob_raw_size.h"
#include "rocksdb/types.h"
#include "table/table_builder.h"
#include "titan/options.h"
#include "titan_stats.h"

namespace rocksdb {
namespace titandb {

class TitanTableBuilder : public TableBuilder {
 public:
  TitanTableBuilder(const TableBuilderOptions& options,
                    const TitanDBOptions& db_options,
                    const TitanCFOptions& cf_options,
                    std::unique_ptr<TableBuilder> base_builder,
                    std::shared_ptr<BlobFileManager> blob_manager,
                    std::shared_ptr<BlobStorage> blob_storage,
                    TitanStats* stats, int merge_level,
                    Env::IOPriority backfill_priority, bool recover_sizes)
      : cf_id_(options.column_family_id),
        db_options_(db_options),
        cf_options_(cf_options),
        base_builder_(std::move(base_builder)),
        blob_manager_(blob_manager),
        blob_storage_(std::move(blob_storage)),
        stats_(stats),
        backfill_priority_(backfill_priority),
        backfill_range_(options.titan_backfill_range),
        target_level_(options.level_at_creation),
        merge_level_(merge_level) {
    if (options.reason == TableFileCreationReason::kRecovery) {
      // WAL replay precedes the Titan manifest. Keep only the current file
      // pinned by its prefetcher; release the reader on each file switch.
      recovery_cache_ = std::make_unique<BlobFileCache>(
          db_options_, cf_options_, NewLRUCache(0, 0), stats_);
    }
    const bool flush = options.reason == TableFileCreationReason::kFlush;
    if (recover_sizes && (recovery_cache_ || flush)) {
      raw_size_source_ = RawSizeSource::kRecovery;
    } else if (flush) {
      raw_size_source_ = RawSizeSource::kGCCache;
    } else if (backfill_range_) {
      raw_size_source_ = RawSizeSource::kCompaction;
    }
  }

  void Add(const Slice& key, const Slice& value) override;
  void AddWithTitanBlobRawSize(const Slice& key, const Slice& value,
                               uint64_t raw_size) override {
    AddImpl(key, value, ToBlobRawSize(raw_size));
  }

  Status status() const override;

  Status Finish() override;

  void Abandon() override;

  uint64_t NumEntries() const override;

  uint64_t FileSize() const override;

  // Tell RocksDB where to start prefetching, past the raw size block.
  uint64_t GetTailSize() const override {
    return cf_options_.enable_blob_raw_size ? base_builder_->GetTailSize()
                                            : TableBuilder::GetTailSize();
  }

  // During WAL replay preserve the plain SST builder's metadata and sizing.
  bool IsEmpty() const override {
    return recovery_cache_ ? base_builder_->IsEmpty() : TableBuilder::IsEmpty();
  }
  uint64_t EstimatedFileSize() const override {
    return recovery_cache_ ? base_builder_->EstimatedFileSize() : FileSize();
  }
  void SetSeqnoTimeTableProperties(const std::string& mapping,
                                   uint64_t oldest_ancestor_time) override {
    if (recovery_cache_)
      base_builder_->SetSeqnoTimeTableProperties(mapping, oldest_ancestor_time);
  }

  bool NeedCompact() const override;

  TableProperties GetTableProperties() const override;

  IOStatus io_status() const override;

  std::string GetFileChecksum() const override;

  const char* GetFileChecksumFuncName() const override;

 private:
  friend class TableBuilderTest;

  bool ok() const { return status().ok(); }

  bool builder_unbuffered() const {
    return !blob_builder_ || blob_builder_->GetBuilderState() ==
                                 BlobFileBuilder::BuilderState::kUnbuffered;
  }

  std::unique_ptr<BlobFileBuilder::BlobRecordContext> NewCachedRecordContext(
      const ParsedInternalKey& ikey, const Slice& value);

  void AddBlob(const ParsedInternalKey& ikey, const Slice& value);

  void AddBlobResultsToBase(const BlobFileBuilder::OutContexts& contexts);

  bool ShouldMerge(const std::shared_ptr<BlobFileMeta>& file);

  void FinishBlobFile();

  void UpdateInternalOpStats();

  Status GetBlobRecord(const BlobIndex& index, BlobRecord* record,
                       OwnedSlice* buffer);

  void AddImpl(const Slice& key, const Slice& value,
               std::optional<uint32_t> raw_size);
  void AddBase(const Slice& key, const ParsedInternalKey& parsedKey,
               const Slice& value, std::optional<uint32_t> raw_size);

  std::optional<uint32_t> ResolveRawSize(const Slice& user_key,
                                         const Slice& value);
  void AddWithRawSize(const Slice& key, const Slice& value,
                      std::optional<uint32_t> raw_size);

  Status status_;
  uint32_t cf_id_;
  TitanDBOptions db_options_;
  TitanCFOptions cf_options_;
  std::unique_ptr<TableBuilder> base_builder_;
  std::unique_ptr<BlobFileHandle> blob_handle_;
  std::shared_ptr<BlobFileManager> blob_manager_;
  std::unique_ptr<BlobFileBuilder> blob_builder_;
  // Keep storage alive during backfill. It may already be absent if the CF
  // handle was released while RocksDB still had a flush or compaction pending.
  std::shared_ptr<BlobStorage> blob_storage_;
  std::vector<
      std::pair<std::shared_ptr<BlobFileMeta>, std::unique_ptr<BlobFileHandle>>>
      finished_blobs_;
  bool raw_size_read_error_logged_ = false;
  uint64_t backfill_file_number_ = 0;
  std::unique_ptr<BlobFileCache> recovery_cache_;
  std::unique_ptr<BlobFilePrefetcher> backfill_prefetcher_;
  std::unordered_map<uint64_t, std::unique_ptr<BlobFilePrefetcher>>
      input_file_prefetchers_;
  TitanStats* stats_;
  const Env::IOPriority backfill_priority_;
  enum class RawSizeSource { kNone, kGCCache, kRecovery, kCompaction };
  RawSizeSource raw_size_source_ = RawSizeSource::kNone;
  const std::shared_ptr<const TitanBlobBackfillRange> backfill_range_;

  // target level in LSM-Tree for generated SSTs and blob files
  int target_level_;
  // with cf_options_.level_merge == true, if target_level_ is higher than or
  // equals to merge_level_, values belong to blob files which have lower level
  // than target_level_ will be merged to new blob file
  int merge_level_;

  // counters
  uint64_t bytes_read_ = 0;
  uint64_t bytes_written_ = 0;
  uint64_t io_bytes_read_ = 0;
  uint64_t io_bytes_written_ = 0;
  uint64_t gc_num_keys_relocated_ = 0;
  uint64_t gc_bytes_relocated_ = 0;
  uint64_t error_read_cnt_ = 0;
};

}  // namespace titandb
}  // namespace rocksdb
