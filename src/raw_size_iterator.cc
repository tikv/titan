#include "raw_size_iterator.h"

#include "blob_format.h"
#include "blob_raw_size.h"
#include "rocksdb/table_properties.h"
#include "table/format.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace rocksdb {
namespace titandb {
namespace {
using BlobAddress = std::pair<uint64_t, uint64_t>;
BlobAddress Address(const char* entry) {
  return {DecodeFixed64(entry), DecodeFixed64(entry + sizeof(uint64_t))};
}

// Look up the current BlobIndex by address. The lookup remains valid across
// subcompaction seeks, filter skips and multiple versions of one key.
class RawSizeIterator final : public InternalIterator {
 public:
  RawSizeIterator(InternalIterator* input, const TableReader& reader,
                  Env::IOPriority priority)
      : input_(input), pending_reader_(&reader), priority_(priority) {}
  bool Valid() const override { return input_->Valid(); }
  Slice key() const override { return input_->key(); }
  Slice value() const override { return input_->value(); }
  Status status() const override { return input_->status(); }
  bool PrepareValue() override { return input_->PrepareValue(); }
  void SetPinnedItersMgr(PinnedIteratorsManager* manager) override {
    input_->SetPinnedItersMgr(manager);
  }
  bool IsKeyPinned() const override { return input_->IsKeyPinned(); }
  bool IsValuePinned() const override { return input_->IsValuePinned(); }
  void SeekToFirst() override { input_->SeekToFirst(); }
  void Seek(const Slice& key) override { input_->Seek(key); }
  void SeekForPrev(const Slice& key) override { input_->SeekForPrev(key); }
  void SeekToLast() override { input_->SeekToLast(); }
  void Prev() override { input_->Prev(); }
  void Next() override { input_->Next(); }
  std::optional<uint32_t> GetTitanBlobRawSize() const override {
    if (!Valid() || key().size() < 8 ||
        ExtractValueType(key()) != kTypeTitanBlobIndex)
      return std::nullopt;
    BlobIndex index;
    // Decode this iterator's current value so the hint always belongs to the
    // exact BlobIndex being forwarded to CompactionIterator.
    Slice value = input_->value();
    if (!index.DecodeFrom(&value).ok()) return std::nullopt;
    if (pending_reader_) LoadBlock();
    if (raw_size_entries_.empty()) return std::nullopt;
    BlobAddress address{index.file_number, index.blob_handle.offset};
    const auto& entries = raw_size_entries_;
    size_t lo = 0, hi = entries.size() / kRawSizeEntryBytes;
    while (lo < hi) {
      size_t mid = lo + (hi - lo) / 2;
      if (Address(entries.data() + mid * kRawSizeEntryBytes) < address)
        lo = mid + 1;
      else
        hi = mid;
    }
    if (lo == entries.size() / kRawSizeEntryBytes ||
        Address(entries.data() + lo * kRawSizeEntryBytes) != address)
      return std::nullopt;
    return DecodeFixed32(entries.data() + lo * kRawSizeEntryBytes +
                         2 * sizeof(uint64_t));
  }

 private:
  // A compaction may discard every blob in this input. Read the block only
  // on the first retained BlobIndex, and try at most once even on I/O error.
  void LoadBlock() const {
    const auto* reader = pending_reader_;
    pending_reader_ = nullptr;
    auto properties = reader->GetTableProperties();
    if (!properties) return;
    ReadOptions ro(Env::IOActivity::kCompaction);
    ro.rate_limiter_priority = priority_;
    ro.fill_cache = false;
    ro.verify_checksums = true;
    BlockContents block;
    if (!reader->ReadTitanBlobRawSizes(ro, &block).ok()) return;
    auto entries = DecodeBlobRawSizeBlock(block.data, properties->num_entries);
    for (size_t i = kRawSizeEntryBytes; i < entries.size();
         i += kRawSizeEntryBytes) {
      if (Address(entries.data() + i) <=
          Address(entries.data() + i - kRawSizeEntryBytes))
        return;
    }
    raw_size_entries_ = std::move(entries);
  }

  std::unique_ptr<InternalIterator> input_;
  mutable std::string raw_size_entries_;
  mutable const TableReader* pending_reader_;
  Env::IOPriority priority_;
};
}  // namespace

InternalIterator* NewRawSizeIterator(InternalIterator* input,
                                     const TableReader& reader,
                                     Env::IOPriority priority) {
  if (!reader.HasTitanBlobRawSizes()) return input;
  TEST_SYNC_POINT("RawSizeIterator::Created");
  return new RawSizeIterator(input, reader, priority);
}
}  // namespace titandb
}  // namespace rocksdb
