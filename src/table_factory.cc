#include "table_factory.h"

#include "db_impl.h"
#include "file/writable_file_writer.h"
#include "raw_size_iterator.h"
#include "rocksdb/rate_limiter.h"
#include "table_builder.h"

namespace rocksdb {
namespace titandb {

namespace {
// WAL recovery uses the plain SST builder before Titan opens its manifest.
// Supply an unknown size to collectors and delegate the SST lifecycle intact.
class RecoveryTableBuilder final : public TableBuilder {
 public:
  explicit RecoveryTableBuilder(std::unique_ptr<TableBuilder> base)
      : base_(std::move(base)) {}

  void Add(const Slice &key, const Slice &value) override {
    base_->AddWithTitanBlobRawSize(key, value, kUnknownBlobRawSize);
  }

  Status status() const override { return base_->status(); }
  IOStatus io_status() const override { return base_->io_status(); }
  Status Finish() override { return base_->Finish(); }
  void Abandon() override { base_->Abandon(); }
  uint64_t NumEntries() const override { return base_->NumEntries(); }
  bool IsEmpty() const override { return base_->IsEmpty(); }
  uint64_t FileSize() const override { return base_->FileSize(); }
  uint64_t EstimatedFileSize() const override {
    return base_->EstimatedFileSize();
  }
  uint64_t GetTailSize() const override { return base_->GetTailSize(); }
  bool NeedCompact() const override { return base_->NeedCompact(); }
  TableProperties GetTableProperties() const override {
    return base_->GetTableProperties();
  }
  std::string GetFileChecksum() const override {
    return base_->GetFileChecksum();
  }
  const char *GetFileChecksumFuncName() const override {
    return base_->GetFileChecksumFuncName();
  }
  void SetSeqnoTimeTableProperties(const std::string &mapping,
                                   uint64_t oldest_ancestor_time) override {
    base_->SetSeqnoTimeTableProperties(mapping, oldest_ancestor_time);
  }

 private:
  std::unique_ptr<TableBuilder> base_;
};
}  // namespace

Status TitanTableFactory::NewTableReader(
    const ReadOptions &ro, const TableReaderOptions &options,
    std::unique_ptr<RandomAccessFileReader> &&file, uint64_t file_size,
    std::unique_ptr<TableReader> *result,
    bool prefetch_index_and_filter_in_cache) const {
  return base_factory_->NewTableReader(ro, options, std::move(file), file_size,
                                       result,
                                       prefetch_index_and_filter_in_cache);
}

InternalIterator *TitanTableFactory::WrapCompactionIterator(
    InternalIterator *input, const InternalKeyComparator &comparator,
    std::shared_ptr<const TableProperties> properties, Arena *arena) const {
  // Current compaction inputs are heap allocated. Keep other allocation
  // modes unwrapped; the builder can still backfill missing sizes.
  if (!cf_options_.enable_blob_raw_size_properties || arena) return input;
  return NewRawSizeIterator(input, std::move(properties));
}

TableBuilder *TitanTableFactory::NewTableBuilder(
    const TableBuilderOptions &options, WritableFileWriter *file) const {
  std::unique_ptr<TableBuilder> base_builder(
      base_factory_->NewTableBuilder(options, file));
  if (!blob_file_set_->IsOpened()) {
    if (cf_options_.enable_blob_raw_size_properties)
      return new RecoveryTableBuilder(std::move(base_builder));
    return base_builder.release();
  }
  TitanCFOptions cf_options = cf_options_;
  cf_options.UpdateMutableOptions(mutable_cf_options_);

  std::shared_ptr<BlobStorage> blob_storage;

  // since we force use dynamic_level_bytes=true when level_merge=true, the last
  // level of a cf is always cf_options.num_levels - 1.
  int num_levels = cf_options.num_levels;

  {
    MutexLock l(db_mutex_);
    blob_storage =
        blob_file_set_->GetBlobStorage(options.column_family_id).lock();
  }

  Env::IOPriority backfill_priority = Env::IO_TOTAL;
  if (cf_options.enable_blob_raw_size_properties && db_options_.rate_limiter &&
      db_options_.rate_limiter->IsRateLimited(RateLimiter::OpType::kRead)) {
    // RocksDB sets the output file's priority for this flush or compaction.
    backfill_priority = file->writable_file()->GetIOPriority();
  }
  return new TitanTableBuilder(options.column_family_id, db_options_,
                               cf_options, std::move(base_builder),
                               blob_manager_, blob_storage, stats_,
                               std::max(1, num_levels - 2) /* merge level */,
                               options.level_at_creation, backfill_priority);
}

}  // namespace titandb
}  // namespace rocksdb
