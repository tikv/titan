#include "raw_size_iterator.h"

#include "blob_format.h"
#include "blob_raw_size.h"
#include "test_util/sync_point.h"
#include "util/coding.h"

namespace rocksdb {
namespace titandb {
namespace {
constexpr size_t kEntrySize = 3 * sizeof(uint64_t);
using BlobAddress = std::pair<uint64_t, uint64_t>;
BlobAddress Address(const char* entry) {
  return {DecodeFixed64(entry), DecodeFixed64(entry + sizeof(uint64_t))};
}

// Attach a size hint to the current input record. Address lookup remains valid
// across subcompaction seeks, filter skips and multiple versions of one key;
// it requires no position counter tied to how the SST is traversed.
class RawSizeIterator final : public InternalIterator {
 public:
  RawSizeIterator(InternalIterator* input,
                  std::shared_ptr<const TableProperties> properties,
                  Slice sizes)
      : input_(input), properties_(std::move(properties)), sizes_(sizes) {}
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
  uint64_t GetTitanBlobRawSize() const override {
    if (!Valid() || key().size() < 8 ||
        ExtractValueType(key()) != kTypeTitanBlobIndex)
      return kUnknownBlobRawSize;
    BlobIndex index;
    // Decode this iterator's current value so the hint always belongs to the
    // exact BlobIndex being forwarded to CompactionIterator.
    Slice value = input_->value();
    if (!index.DecodeFrom(&value).ok()) return kUnknownBlobRawSize;
    BlobAddress address{index.file_number, index.blob_handle.offset};
    size_t lo = 0, hi = sizes_.size() / kEntrySize;
    while (lo < hi) {
      size_t mid = lo + (hi - lo) / 2;
      if (Address(sizes_.data() + mid * kEntrySize) < address)
        lo = mid + 1;
      else
        hi = mid;
    }
    if (lo == sizes_.size() / kEntrySize ||
        Address(sizes_.data() + lo * kEntrySize) != address)
      return kUnknownBlobRawSize;
    return DecodeFixed64(sizes_.data() + lo * kEntrySize +
                         2 * sizeof(uint64_t));
  }

 private:
  std::unique_ptr<InternalIterator> input_;
  // Keep the table reader's map buffer alive without copying its entries.
  std::shared_ptr<const TableProperties> properties_;
  Slice sizes_;
};
}  // namespace

InternalIterator* NewRawSizeIterator(
    InternalIterator* input,
    std::shared_ptr<const TableProperties> properties) {
  if (!properties) return input;
  const auto& props = properties->user_collected_properties;
  // Plain SSTs need no wrapper. Legacy SSTs and omitted unknown entries use
  // the default unknown hint, which the output builder can backfill.
  auto sizes = props.find(kBlobRawSizeMapProperty);
  if (sizes == props.end() || sizes->second.empty() ||
      sizes->second.size() % kEntrySize != 0)
    return input;
  const auto& raw_size_entries = sizes->second;
  for (size_t i = kEntrySize; i < raw_size_entries.size(); i += kEntrySize) {
    if (Address(raw_size_entries.data() + i) <=
        Address(raw_size_entries.data() + i - kEntrySize))
      return input;
  }
  TEST_SYNC_POINT("RawSizeIterator::Created");
  return new RawSizeIterator(input, std::move(properties), raw_size_entries);
}
}  // namespace titandb
}  // namespace rocksdb
