#pragma once

#include "rocksdb/types.h"
#include "table/table_builder.h"

#include "blob_file_builder.h"
#include "blob_file_manager.h"
#include "blob_file_set.h"
#include "titan/options.h"
#include "titan_stats.h"

namespace rocksdb {
namespace titandb {

class TitanTableBuilder : public TableBuilder {
 public:
  TitanTableBuilder(uint32_t cf_id, const TitanDBOptions& db_options,
                    const TitanCFOptions& cf_options,
                    std::unique_ptr<TableBuilder> base_builder,
                    std::shared_ptr<BlobFileManager> blob_manager,
                    std::weak_ptr<BlobStorage> blob_storage, TitanStats* stats,
                    int merge_level, int target_level)
      : cf_id_(cf_id),
        db_options_(db_options),
        cf_options_(cf_options),
        base_builder_(std::move(base_builder)),
        blob_manager_(blob_manager),
        blob_storage_(blob_storage.lock()),
        stats_(stats),
        target_level_(target_level),
        merge_level_(merge_level) {
    auto storage = blob_storage_;
    if (!storage && cf_options_.blob_run_mode == TitanBlobRunMode::kNormal) {
      status_ = Status::ColumnFamilyDropped();
      return;
    }
    if (storage && storage->raw_size_cache()) {
      raw_size_cache_ = storage->raw_size_cache();
    } else if (cf_options_.enable_blob_raw_size_properties) {
      // WAL references durable blob files even before the manifest opens.
      recovery_file_cache_.reset(
          new BlobFileCache(db_options_, cf_options_, NewLRUCache(0), stats_));
    }
  }

  void Add(const Slice& key, const Slice& value) override;
  void AddWithTitanBlobRawSize(const Slice& key, const Slice& value,
                               uint64_t raw_size) override {
    AddImpl(key, value, raw_size);
  }

  Status status() const override;

  Status Finish() override;

  void Abandon() override;

  uint64_t NumEntries() const override;

  uint64_t FileSize() const override;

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

  void AddImpl(const Slice& key, const Slice& value, uint64_t raw_size);
  void AddBase(const Slice& key, const ParsedInternalKey& parsedKey,
               const Slice& value, uint64_t raw_size);

  uint64_t ResolveRawSize(const Slice& value, uint64_t raw_size);
  void AddWithRawSize(const Slice& key, const Slice& value, uint64_t raw_size);
  void DeleteUnfinishedBlobs();

  std::shared_ptr<BlobRawSizeCache> raw_size_cache_;
  Status status_;
  uint32_t cf_id_;
  TitanDBOptions db_options_;
  TitanCFOptions cf_options_;
  std::unique_ptr<TableBuilder> base_builder_;
  std::unique_ptr<BlobFileHandle> blob_handle_;
  std::shared_ptr<BlobFileManager> blob_manager_;
  std::unique_ptr<BlobFileBuilder> blob_builder_;
  // A dropped CF can still have a builder completing its current entry.
  std::shared_ptr<BlobStorage> blob_storage_;
  std::vector<
      std::pair<std::shared_ptr<BlobFileMeta>, std::unique_ptr<BlobFileHandle>>>
      finished_blobs_;
  // Must outlive prefetchers, whose cleanup releases handles in this cache.
  std::unique_ptr<BlobFileCache> recovery_file_cache_;
  bool raw_size_read_error_logged_ = false;
  std::unordered_map<uint64_t, std::unique_ptr<BlobFilePrefetcher>>
      input_file_prefetchers_;
  TitanStats* stats_;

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
