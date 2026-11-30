#include "table_factory.h"

#include "db_impl.h"
#include "raw_size_iterator.h"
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
  // WAL replay may flush before Titan's manifest opens. A normal Titan builder
  // could write through an uninitialized manifest, so recovery must preserve
  // the existing values/indices and restrict raw-size backfill to blob reads.
  if (!blob_file_set_->IsOpened()) {
    if (!cf_options_.enable_blob_raw_size_properties)
      return base_builder.release();
    // Recovery flush can run before blob metadata opens. Keep values and
    // indices unchanged; the builder can read durable blobs without a manifest
    // lookup.
    auto recovery_options = cf_options_;
    recovery_options.blob_run_mode = TitanBlobRunMode::kReadOnly;
    return new TitanTableBuilder(options.column_family_id, db_options_,
                                 recovery_options, std::move(base_builder),
                                 blob_manager_, {}, stats_, 0,
                                 options.level_at_creation);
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

  return new TitanTableBuilder(
      options.column_family_id, db_options_, cf_options,
      std::move(base_builder), blob_manager_, blob_storage, stats_,
      std::max(1, num_levels - 2) /* merge level */, options.level_at_creation);
}

}  // namespace titandb
}  // namespace rocksdb
