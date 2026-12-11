#include "blob_file_size_collector.h"

#include <algorithm>

#include "base_db_listener.h"

namespace rocksdb {
namespace titandb {

TablePropertiesCollector*
BlobFileSizeCollectorFactory::CreateTablePropertiesCollector(
    rocksdb::TablePropertiesCollectorFactory::Context /* context */) {
  return new BlobFileSizeCollector(raw_sizes_);
}

const std::string BlobFileSizeCollector::kPropertiesName =
    "TitanDB.blob_discardable_size";

bool BlobFileSizeCollector::Encode(
    const std::map<uint64_t, uint64_t>& blob_files_size, std::string* result) {
  PutVarint32(result, static_cast<uint32_t>(blob_files_size.size()));
  for (const auto& bfs : blob_files_size) {
    PutVarint64(result, bfs.first);
    PutVarint64(result, bfs.second);
  }
  return true;
}
bool BlobFileSizeCollector::Decode(
    Slice* slice, std::map<uint64_t, uint64_t>* blob_files_size) {
  uint32_t num = 0;
  if (!GetVarint32(slice, &num)) {
    return false;
  }
  uint64_t file_number;
  uint64_t size;
  for (uint32_t i = 0; i < num; ++i) {
    if (!GetVarint64(slice, &file_number)) {
      return false;
    }
    if (!GetVarint64(slice, &size)) {
      return false;
    }
    (*blob_files_size)[file_number] = size;
  }
  return true;
}

Status BlobFileSizeCollector::AddUserKey(const Slice& key, const Slice& value,
                                         EntryType type, SequenceNumber seq,
                                         uint64_t file_size) {
  return AddUserKeyWithTitanBlobRawSize(key, value, type, seq, file_size,
                                        kUnknownBlobRawSize);
}

Status BlobFileSizeCollector::AddUserKeyWithTitanBlobRawSize(
    const Slice& /*key*/, const Slice& value, EntryType type,
    SequenceNumber /*seq*/, uint64_t /*file_size*/, uint64_t raw_size) {
  if (type != kEntryBlobIndex) return Status::OK();
  BlobIndex index;
  Slice copy = value;
  auto s = index.DecodeFrom(&copy);
  if (!s.ok()) return s;
  // Omit unknown lengths so a later rewrite can backfill them. These entries
  // still contribute to the GC file accounting below.
  // Titan length-prefixes blob values with varint32. Leave any larger
  // hint (including the unknown sentinel) out of the optional property.
  if (collect_raw_sizes_ && raw_size <= UINT32_MAX) {
    raw_sizes_.emplace_back(index.file_number, index.blob_handle.offset,
                            static_cast<uint32_t>(raw_size));
  }

  auto iter = blob_files_size_.find(index.file_number);
  if (iter == blob_files_size_.end()) {
    blob_files_size_[index.file_number] = index.blob_handle.size;
  } else {
    iter->second += index.blob_handle.size;
  }

  return Status::OK();
}

Status BlobFileSizeCollector::Finish(UserCollectedProperties* properties) {
  if (blob_files_size_.empty()) return Status::OK();
  if (!raw_sizes_.empty()) {
    // Entries arrive in key order, which GC can decouple from blob addresses.
    // Sort by address for binary search in the property buffer.
    std::sort(raw_sizes_.begin(), raw_sizes_.end());
    std::string encoded;
    const std::tuple<uint64_t, uint64_t, uint32_t>* previous = nullptr;
    for (const auto& entry : raw_sizes_) {
      // Multiple versions can refer to the same blob address.
      if (previous && std::get<0>(*previous) == std::get<0>(entry) &&
          std::get<1>(*previous) == std::get<1>(entry))
        continue;
      PutFixed64(&encoded, std::get<0>(entry));
      PutFixed64(&encoded, std::get<1>(entry));
      PutFixed32(&encoded, std::get<2>(entry));
      previous = &entry;
    }
    StoreBlobRawSizeEntries(std::move(encoded), properties);
  }

  std::string res;
  bool ok __attribute__((__unused__)) = Encode(blob_files_size_, &res);
  assert(ok);
  assert(!res.empty());
  properties->emplace(std::make_pair(kPropertiesName, res));
  return Status::OK();
}

}  // namespace titandb
}  // namespace rocksdb
