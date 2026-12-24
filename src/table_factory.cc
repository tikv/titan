#include "table_factory.h"

#include "db_impl.h"
#include "file/writable_file_writer.h"
#include "raw_size_iterator.h"
#include "rocksdb/rate_limiter.h"
#include "table_builder.h"

namespace rocksdb {
namespace titandb {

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
    InternalIterator *input, const TableReader &reader,
    const ReadOptions &options, Arena *arena) const {
  // Current compaction inputs are heap allocated. Keep other allocation
  // modes unwrapped; the builder can still backfill missing sizes.
  if (!cf_options_.enable_blob_raw_size || arena) return input;
  return NewRawSizeIterator(input, reader, options.rate_limiter_priority);
}

TableBuilder *TitanTableFactory::NewTableBuilder(
    const TableBuilderOptions &options, WritableFileWriter *file) const {
  std::unique_ptr<TableBuilder> base_builder(
      base_factory_->NewTableBuilder(options, file));
  // Before the manifest opens, only wrap recovery flushes that need sizes.
  const bool early = !blob_file_set_->IsOpened();
  const bool recover_sizes = recovering_.load() &&
                             cf_options_.enable_blob_raw_size &&
                             cf_options_.enable_blob_raw_size_backfill;
  if (early &&
      (!recover_sizes || options.reason != TableFileCreationReason::kRecovery))
    return base_builder.release();
  TitanCFOptions cf_options = cf_options_;

  std::shared_ptr<BlobStorage> blob_storage;

  // since we force use dynamic_level_bytes=true when level_merge=true, the last
  // level of a cf is always cf_options.num_levels - 1.
  int num_levels = cf_options.num_levels;

  if (!early) {
    MutexLock l(db_mutex_);
    cf_options.UpdateMutableOptions(mutable_cf_options_);
    blob_storage =
        blob_file_set_->GetBlobStorage(options.column_family_id).lock();
  }

  Env::IOPriority backfill_priority = Env::IO_TOTAL;
  if (cf_options.enable_blob_raw_size && db_options_.rate_limiter &&
      db_options_.rate_limiter->IsRateLimited(RateLimiter::OpType::kRead)) {
    // RocksDB sets the output file's priority for this flush or compaction.
    backfill_priority = file->writable_file()->GetIOPriority();
  }
  return new TitanTableBuilder(
      options, db_options_, cf_options, std::move(base_builder), blob_manager_,
      blob_storage, stats_, std::max(1, num_levels - 2) /* merge level */,
      backfill_priority, recover_sizes);
}

}  // namespace titandb
}  // namespace rocksdb
