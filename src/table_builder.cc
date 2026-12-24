#include "table_builder.h"

#ifndef __STDC_FORMAT_MACROS
#define __STDC_FORMAT_MACROS
#endif

#include <cinttypes>

#include "monitoring/statistics_impl.h"
#include "titan_logging.h"

namespace rocksdb {
namespace titandb {

std::unique_ptr<BlobFileBuilder::BlobRecordContext>
TitanTableBuilder::NewCachedRecordContext(const ParsedInternalKey& ikey,
                                          const Slice& value) {
  std::unique_ptr<BlobFileBuilder::BlobRecordContext> ctx(
      new BlobFileBuilder::BlobRecordContext);
  AppendInternalKey(&ctx->key, ikey);
  ctx->has_value = true;
  ctx->value = value.ToString();
  return ctx;
}

void TitanTableBuilder::Add(const Slice& key, const Slice& value) {
  if (!recovery_cache_) return AddImpl(key, value, std::nullopt);

  // WAL replay must not create or relocate blobs before the manifest opens.
  if (raw_size_source_ == RawSizeSource::kRecovery &&
      ExtractValueType(key) == kTypeTitanBlobIndex && ok()) {
    AddWithRawSize(key, value, ResolveRawSize(ExtractUserKey(key), value));
  } else {
    base_builder_->Add(key, value);
  }
}

void TitanTableBuilder::AddImpl(const Slice& key, const Slice& value,
                                std::optional<uint32_t> raw_size) {
  if (!ok()) return;

  ParsedInternalKey ikey;
  status_ = ParseInternalKey(key, &ikey, false /*log_err_key*/);
  if (!status_.ok()) {
    return;
  }

  uint64_t prev_bytes_read = 0;
  uint64_t prev_bytes_written = 0;
  SavePrevIOBytes(&prev_bytes_read, &prev_bytes_written);

  Slice copy = value;
  if (ikey.type == kTypeTitanBlobIndex &&
      cf_options_.blob_run_mode == TitanBlobRunMode::kFallback) {
    // we ingest value from blob file
    BlobIndex index;
    status_ = index.DecodeFrom(&copy);
    if (!ok()) {
      return;
    }

    BlobRecord record;
    OwnedSlice buffer;
    Status get_status = GetBlobRecord(index, &record, &buffer);
    UpdateIOBytes(prev_bytes_read, prev_bytes_written, &io_bytes_read_,
                  &io_bytes_written_);
    if (get_status.ok()) {
      ikey.type = kTypeValue;
      std::string index_key;
      AppendInternalKey(&index_key, ikey);
      assert(blob_builder_ == nullptr);
      base_builder_->Add(index_key, record.value);
      bytes_read_ += record.size();
    } else {
      // Get blob value can fail if corresponding blob file has been GC-ed
      // deleted. In this case we write the blob index as is to compaction
      // output.
      // TODO: return error if it is indeed an error.
      assert(blob_builder_ == nullptr);
      // Retain the index and its size hint without repeating the failed read.
      AddWithRawSize(key, value, raw_size);
    }
  } else if (ikey.type == kTypeValue &&
             cf_options_.blob_run_mode == TitanBlobRunMode::kNormal) {
    bool is_small_kv = value.size() < cf_options_.min_blob_size;
    if (is_small_kv) {
      AddBase(key, ikey, copy, raw_size);
    } else {
      // We write to blob file and insert index
      AddBlob(ikey, copy);
    }
  } else if (ikey.type == kTypeTitanBlobIndex && cf_options_.level_merge &&
             target_level_ >= merge_level_ && blob_storage_ &&
             cf_options_.blob_run_mode == TitanBlobRunMode::kNormal) {
    // we merge value to new blob file
    BlobIndex index;
    status_ = index.DecodeFrom(&copy);
    if (!ok()) {
      return;
    }
    auto blob_file = blob_storage_->FindFile(index.file_number).lock();
    if (ShouldMerge(blob_file)) {
      BlobRecord record;
      OwnedSlice buffer;
      Status get_status = GetBlobRecord(index, &record, &buffer);

      // If not ok, write original blob index as compaction output without
      // doing level merge.
      if (get_status.ok()) {
        gc_num_keys_relocated_++;
        gc_bytes_relocated_ += record.value.size();
        AddBlob(ikey, record.value);
        if (ok()) return;
      } else {
        ++error_read_cnt_;
        TITAN_LOG_DEBUG(db_options_.info_log,
                        "Read file %" PRIu64 " error during level merge: %s",
                        index.file_number, get_status.ToString().c_str());
      }
    }
    Slice another_copy = value;
    AddBase(key, ikey, another_copy, raw_size);
  } else {
    // Mainly processing kTypeMerge and kTypeTitanBlobIndex in both flushing and
    // compaction.
    AddBase(key, ikey, copy, raw_size);
  }
}

void TitanTableBuilder::AddBase(const Slice& key,
                                const ParsedInternalKey& parsedKey,
                                const Slice& value,
                                std::optional<uint32_t> raw_size) {
  if (raw_size_source_ != RawSizeSource::kNone &&
      cf_options_.enable_blob_raw_size &&
      parsedKey.type == kTypeTitanBlobIndex && !raw_size && ok()) {
    raw_size = ResolveRawSize(parsedKey.user_key, value);
  }
  // "parsedKey" was parsed from "key" (i.e., an internal key).
  if (builder_unbuffered()) {
    // We can directly append this into SST safely, without disorder issue.
    // Only when base_builder_ is in unbuffered state
    AddWithRawSize(key, value, raw_size);
  } else {
    // We have to let builder to cache this KV pair, and it will be flushed to
    // base table when the state changes to unbuffered
    std::unique_ptr<BlobFileBuilder::BlobRecordContext> ctx =
        NewCachedRecordContext(parsedKey, value);
    ctx->raw_value_size = raw_size;
    blob_builder_->AddSmall(std::move(ctx));
  }
}

std::optional<uint32_t> TitanTableBuilder::ResolveRawSize(const Slice& user_key,
                                                          const Slice& value) {
  if (!blob_storage_ && !recovery_cache_) return std::nullopt;
  if (raw_size_source_ == RawSizeSource::kGCCache) {
    const auto& cache = blob_storage_->raw_size_cache();
    return cache ? cache->Get(value) : std::nullopt;
  }

  if (raw_size_source_ == RawSizeSource::kCompaction) {
    // A bottommost rewrite may include keys outside the requested Region.
    const auto* cmp = cf_options_.comparator;
    if (!blob_storage_->backfill_enabled() ||
        cmp->CompareWithoutTimestamp(user_key, backfill_range_->begin) < 0 ||
        cmp->CompareWithoutTimestamp(user_key, backfill_range_->end) >= 0)
      return std::nullopt;
  }

  BlobIndex index;
  Slice copy = value;
  if (!index.DecodeFrom(&copy).ok()) return std::nullopt;
  BlobRecord record;
  OwnedSlice buffer;
  TEST_SYNC_POINT("TitanTableBuilder::ResolveRawSize:ReadBlob");
  uint64_t prev_read = 0, prev_written = 0;
  SavePrevIOBytes(&prev_read, &prev_written);
  RecordTick(statistics(stats_), TITAN_BLOB_RAW_SIZE_BACKFILL_READS);
  Status s;
  if (!backfill_prefetcher_ || backfill_file_number_ != index.file_number) {
    // Release the previous reader before opening the next file.
    backfill_prefetcher_.reset();
    backfill_file_number_ = index.file_number;
    s = recovery_cache_ ? recovery_cache_->NewPrefetcher(index.file_number,
                                                         &backfill_prefetcher_)
                        : blob_storage_->NewPrefetcher(index.file_number,
                                                       &backfill_prefetcher_);
  }
  if (s.ok()) {
    s = backfill_prefetcher_->Get(ReadOptions(), index.blob_handle, &record,
                                  &buffer, backfill_priority_);
  }
  UpdateIOBytes(prev_read, prev_written, &io_bytes_read_, &io_bytes_written_);
  TEST_SYNC_POINT_CALLBACK("TitanTableBuilder::ResolveRawSize:Result", &s);
  if (s.ok()) {
    bytes_read_ += record.size();
    return ToBlobRawSize(record.value.size());
  }
  RecordTick(statistics(stats_), TITAN_BLOB_RAW_SIZE_BACKFILL_READ_FAILURES);
  // Size reads are auxiliary: preserve the index so statistics collection
  // cannot block flush or compaction. Missing files are expected
  // for stale indices after GC; other read errors are logged. TiKV uses the
  // encoded blob length for this output, and a later rewrite can retry.
  if (!s.IsNotFound() && !s.IsPathNotFound() && !raw_size_read_error_logged_) {
    TITAN_LOG_WARN(db_options_.info_log,
                   "Cannot backfill blob raw size for CF %u, file %" PRIu64
                   ": %s; keeping unknown sizes",
                   cf_id_, index.file_number, s.ToString().c_str());
    raw_size_read_error_logged_ = true;
  }
  return std::nullopt;
}

void TitanTableBuilder::AddWithRawSize(const Slice& key, const Slice& value,
                                       std::optional<uint32_t> raw_size) {
  if (cf_options_.enable_blob_raw_size && raw_size) {
    base_builder_->AddWithTitanBlobRawSize(key, value, *raw_size);
  } else {
    base_builder_->Add(key, value);
  }
}

void TitanTableBuilder::AddBlob(const ParsedInternalKey& ikey,
                                const Slice& value) {
  if (!ok()) return;

  BlobRecord record;
  record.key = ikey.user_key;
  record.value = value;

  uint64_t prev_bytes_read = 0;
  uint64_t prev_bytes_written = 0;
  SavePrevIOBytes(&prev_bytes_read, &prev_bytes_written);

  BlobFileBuilder::OutContexts contexts;

  StopWatch write_sw(db_options_.env->GetSystemClock().get(),
                     statistics(stats_), TITAN_BLOB_FILE_WRITE_MICROS);

  // Init blob_builder_ first
  if (!blob_builder_) {
    // Set the Flush's blob file with a high_io pri  and the Compaction's
    // blob file with a low_io pri in ratelimiter.
    status_ = blob_manager_->NewFile(
        &blob_handle_,
        target_level_ > 0 ? Env::IOPriority::IO_LOW : Env::IOPriority::IO_HIGH);
    if (!ok()) return;
    TITAN_LOG_INFO(db_options_.info_log,
                   "Titan table builder created new blob file %" PRIu64 ".",
                   blob_handle_->GetNumber());
    blob_builder_.reset(
        new BlobFileBuilder(db_options_, cf_options_, blob_handle_->GetFile()));
  }

  RecordTick(statistics(stats_), TITAN_BLOB_FILE_NUM_KEYS_WRITTEN);
  RecordInHistogram(statistics(stats_), TITAN_KEY_SIZE, record.key.size());
  RecordInHistogram(statistics(stats_), TITAN_VALUE_SIZE, record.value.size());
  bytes_written_ += record.key.size() + record.value.size();

  std::unique_ptr<BlobFileBuilder::BlobRecordContext> ctx(
      new BlobFileBuilder::BlobRecordContext);
  AppendInternalKey(&ctx->key, ikey);
  ctx->new_blob_index.file_number = blob_handle_->GetNumber();
  blob_builder_->Add(record, std::move(ctx), &contexts);

  UpdateIOBytes(prev_bytes_read, prev_bytes_written, &io_bytes_read_,
                &io_bytes_written_);

  if (blob_handle_->GetFile()->GetFileSize() >=
      cf_options_.blob_file_target_size) {
    // if blob file hit the size limit, we have to finish it
    // in this case, when calling `BlobFileBuilder::Finish`, builder will be in
    // unbuffered state, so it will not trigger another `AddBlobResultsToBase`
    // call
    FinishBlobFile();
  }

  AddBlobResultsToBase(contexts);
}

void TitanTableBuilder::AddBlobResultsToBase(
    const BlobFileBuilder::OutContexts& contexts) {
  if (contexts.empty()) return;
  for (const std::unique_ptr<BlobFileBuilder::BlobRecordContext>& ctx :
       contexts) {
    ParsedInternalKey ikey;
    status_ = ParseInternalKey(ctx->key, &ikey, false /*log_err_key*/);
    if (!status_.ok()) {
      return;
    }
    if (ctx->has_value) {
      // write directly to base table
      AddWithRawSize(ctx->key, ctx->value, ctx->raw_value_size);
    } else {
      RecordTick(statistics(stats_), TITAN_BLOB_FILE_BYTES_WRITTEN,
                 ctx->new_blob_index.blob_handle.size);
      bytes_written_ += ctx->new_blob_index.blob_handle.size;
      std::string index_value;
      ctx->new_blob_index.EncodeTo(&index_value);

      ikey.type = kTypeTitanBlobIndex;
      std::string index_key;
      AppendInternalKey(&index_key, ikey);
      // The context pairs the newly assigned address with its original value
      // length, including when dictionary buffering delays blob output.
      AddWithRawSize(index_key, index_value, ctx->raw_value_size);
    }
  }
}

void TitanTableBuilder::FinishBlobFile() {
  if (blob_builder_) {
    uint64_t prev_bytes_read = 0;
    uint64_t prev_bytes_written = 0;
    SavePrevIOBytes(&prev_bytes_read, &prev_bytes_written);
    Status s;
    BlobFileBuilder::OutContexts contexts;
    s = blob_builder_->Finish(&contexts);
    UpdateIOBytes(prev_bytes_read, prev_bytes_written, &io_bytes_read_,
                  &io_bytes_written_);
    AddBlobResultsToBase(contexts);

    if (s.ok() && ok()) {
      TITAN_LOG_INFO(db_options_.info_log,
                     "Titan table builder finish output file %" PRIu64 ".",
                     blob_handle_->GetNumber());
      std::shared_ptr<BlobFileMeta> file = std::make_shared<BlobFileMeta>(
          blob_handle_->GetNumber(), blob_handle_->GetFile()->GetFileSize(),
          blob_builder_->NumEntries(), target_level_,
          blob_builder_->GetSmallestKey(), blob_builder_->GetLargestKey(),
          /*block_size=*/0);
      file->set_live_data_size(blob_builder_->live_data_size());
      file->FileStateTransit(BlobFileMeta::FileEvent::kFlushOrCompactionOutput);
      finished_blobs_.push_back({file, std::move(blob_handle_)});
      // level merge is performed
      if (gc_num_keys_relocated_ != 0) {
        RecordTick(statistics(stats_), TITAN_GC_NUM_NEW_FILES, 1);
        RecordTick(statistics(stats_), TITAN_GC_NUM_KEYS_RELOCATED,
                   gc_num_keys_relocated_);
        RecordTick(statistics(stats_), TITAN_GC_BYTES_RELOCATED,
                   gc_bytes_relocated_);
        gc_num_keys_relocated_ = 0;
        gc_bytes_relocated_ = 0;
      }
      blob_builder_.reset();
    } else {
      TITAN_LOG_WARN(
          db_options_.info_log,
          "Titan table builder finish failed. Delete output file %" PRIu64 ".",
          blob_handle_->GetNumber());
      status_ = blob_manager_->DeleteFile(std::move(blob_handle_));
    }
  }
}

Status TitanTableBuilder::status() const {
  Status s = status_;
  if (s.ok()) {
    s = base_builder_->status();
  }
  if (s.ok() && blob_builder_) {
    s = blob_builder_->status();
  }
  return s;
}

Status TitanTableBuilder::Finish() {
  if (recovery_cache_) return base_builder_->Finish();
  FinishBlobFile();
  // `FinishBlobFile()` may transform its state from `kBuffered` to
  // `kUnbuffered`, in this case, the relative blob handles will be updated, so
  // `base_builder_->Finish()` have to be after `FinishBlobFile()`
  base_builder_->Finish();
  status_ = blob_manager_->BatchFinishFiles(cf_id_, finished_blobs_);
  if (!status_.ok()) {
    TITAN_LOG_ERROR(db_options_.info_log,
                    "Titan table builder failed on finish: %s",
                    status_.ToString().c_str());
  }
  UpdateInternalOpStats();
  if (error_read_cnt_ > 0) {
    TITAN_LOG_ERROR(db_options_.info_log,
                    "Read file error %" PRIu64 " times during level merge",
                    error_read_cnt_);
  }
  return status();
}

void TitanTableBuilder::Abandon() {
  base_builder_->Abandon();
  if (blob_builder_) {
    TITAN_LOG_INFO(db_options_.info_log,
                   "Titan table builder abandoned. Delete output file %" PRIu64
                   ".",
                   blob_handle_->GetNumber());
    blob_builder_->Abandon();
    status_ = blob_manager_->DeleteFile(std::move(blob_handle_));
  }
}

uint64_t TitanTableBuilder::NumEntries() const {
  if (builder_unbuffered()) {
    return base_builder_->NumEntries();
  } else {
    return blob_builder_->NumEntries() + blob_builder_->NumSampleEntries();
  }
}

uint64_t TitanTableBuilder::FileSize() const {
  return base_builder_->FileSize();
}

bool TitanTableBuilder::NeedCompact() const {
  return base_builder_->NeedCompact();
}

TableProperties TitanTableBuilder::GetTableProperties() const {
  return base_builder_->GetTableProperties();
}

IOStatus TitanTableBuilder::io_status() const {
  return base_builder_->io_status();
}

std::string TitanTableBuilder::GetFileChecksum() const {
  return base_builder_->GetFileChecksum();
}

const char* TitanTableBuilder::GetFileChecksumFuncName() const {
  return base_builder_->GetFileChecksumFuncName();
}

bool TitanTableBuilder::ShouldMerge(
    const std::shared_ptr<rocksdb::titandb::BlobFileMeta>& file) {
  assert(cf_options_.level_merge);
  // Values in blob file should be merged if
  // 1. Corresponding keys are being compacted to last two level from lower
  // level
  // 2. Blob file is marked by GC or range merge
  return file != nullptr &&
         (static_cast<int>(file->file_level()) < target_level_ ||
          file->file_state() == BlobFileMeta::FileState::kToMerge);
}

void TitanTableBuilder::UpdateInternalOpStats() {
  if (stats_ == nullptr) {
    return;
  }
  TitanInternalStats* internal_stats = stats_->internal_stats(cf_id_);
  if (internal_stats == nullptr) {
    return;
  }
  InternalOpType op_type = InternalOpType::COMPACTION;
  if (target_level_ == 0) {
    op_type = InternalOpType::FLUSH;
  }
  InternalOpStats* internal_op_stats =
      internal_stats->GetInternalOpStatsForType(op_type);
  assert(internal_op_stats != nullptr);
  AddStats(internal_op_stats, InternalOpStatsType::COUNT);
  AddStats(internal_op_stats, InternalOpStatsType::BYTES_READ, bytes_read_);
  AddStats(internal_op_stats, InternalOpStatsType::BYTES_WRITTEN,
           bytes_written_);
  AddStats(internal_op_stats, InternalOpStatsType::IO_BYTES_READ,
           io_bytes_read_);
  AddStats(internal_op_stats, InternalOpStatsType::IO_BYTES_WRITTEN,
           io_bytes_written_);
  if (blob_builder_ != nullptr) {
    AddStats(internal_op_stats, InternalOpStatsType::OUTPUT_FILE_NUM);
  }
}

Status TitanTableBuilder::GetBlobRecord(const BlobIndex& index,
                                        BlobRecord* record,
                                        OwnedSlice* buffer) {
  Status s;

  auto it = input_file_prefetchers_.find(index.file_number);
  if (it == input_file_prefetchers_.end()) {
    std::unique_ptr<BlobFilePrefetcher> prefetcher;
    if (!blob_storage_) return Status::ColumnFamilyDropped();
    s = blob_storage_->NewPrefetcher(index.file_number, &prefetcher);
    if (s.ok()) {
      it = input_file_prefetchers_
               .emplace(index.file_number, std::move(prefetcher))
               .first;
    }
  }

  if (s.ok()) {
    s = it->second->Get(ReadOptions(), index.blob_handle, record, buffer);
  }
  return s;
}

}  // namespace titandb
}  // namespace rocksdb
