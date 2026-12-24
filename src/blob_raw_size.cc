#include "blob_raw_size.h"

#include <algorithm>

#ifdef ZSTD
#include <zstd.h>
#endif

#include "blob_format.h"
#include "util.h"

namespace rocksdb {
namespace titandb {

constexpr char kRawSizeBlockVersion = 1;
constexpr size_t kRawSizeHeaderBytes = 2;

std::string EncodeBlobRawSizeBlock(std::string entries) {
#if ZSTD_VERSION_NUMBER >= 10300
  std::string compressed(entries.size() + kRawSizeHeaderBytes, '\0');
  size_t n = ZSTD_compress(compressed.data() + kRawSizeHeaderBytes,
                           entries.size(), entries.data(), entries.size(), 3);
  if (!ZSTD_isError(n) && n < entries.size()) {
    compressed[0] = kRawSizeBlockVersion;
    compressed[1] = kZSTD;
    compressed.resize(n + kRawSizeHeaderBytes);
    return compressed;
  }
#endif
  entries.insert(entries.begin(), {kRawSizeBlockVersion, kNoCompression});
  return entries;
}

std::string DecodeBlobRawSizeBlock(Slice block, uint64_t num_entries) {
  // A newer entry layout can be skipped and backfilled from the blobs.
  if (block.size() < kRawSizeHeaderBytes || block[0] != kRawSizeBlockVersion)
    return {};
  const char encoding = block[1];
  block.remove_prefix(kRawSizeHeaderBytes);
  // Each address comes from at least one SST entry. Bound the decoded
  // length before allocating memory based on a Zstd frame header.
  auto valid_size = [num_entries](uint64_t size) {
    return size > 0 && size <= std::string().max_size() &&
           size % kRawSizeEntryBytes == 0 &&
           size / kRawSizeEntryBytes <= num_entries;
  };
  if (encoding == kNoCompression && valid_size(block.size()))
    return block.ToString();
#if ZSTD_VERSION_NUMBER >= 10300
  if (encoding == kZSTD) {
    auto size = ZSTD_getFrameContentSize(block.data(), block.size());
    if (!valid_size(size)) return {};
    std::string entries(size, '\0');
    if (ZSTD_decompress(entries.data(), size, block.data(), block.size()) ==
        size)
      return entries;
  }
#endif
  return {};
}

void BlobRawSizeCache::BeginJob(Batch& batch) {
  std::lock_guard<std::mutex> lock(mutex_);
  for (auto& [number, entries] : batch) {
    bytes_ += entries.capacity() * sizeof(Entry);
    files_.emplace(number, std::move(entries));
  }
}

size_t BlobRawSizeCache::FinishJob(const Batch& batch,
                                   SequenceNumber last_write) {
  std::lock_guard<std::mutex> lock(mutex_);
  for (const auto& file : batch) {
    finished_files_.emplace(last_write, file.first);
  }
  // A flush may already cover the whole job. Zero means no write succeeded.
  size_t evicted = 0;
  while (!finished_files_.empty()) {
    if (finished_files_.begin()->first <= flushed_) {
      EraseOldest();
    } else if (bytes_ > limit_bytes_) {
      evicted += EraseOldest();
    } else {
      break;
    }
  }
  return evicted;
}

size_t BlobRawSizeCache::EraseOldest() {
  auto oldest = finished_files_.begin();
  auto file = files_.find(oldest->second);
  size_t count = file->second.size();
  bytes_ -= file->second.capacity() * sizeof(Entry);
  files_.erase(file);
  finished_files_.erase(oldest);
  return count;
}

std::optional<uint32_t> BlobRawSizeCache::Get(Slice encoded) {
  BlobIndex index;
  if (!index.DecodeFrom(&encoded).ok()) return std::nullopt;
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = files_.find(index.file_number);
  if (it == files_.end()) return std::nullopt;
  const auto& entries = it->second;
  auto offset = index.blob_handle.offset;
  auto entry = std::lower_bound(
      entries.begin(), entries.end(), offset,
      [](const Entry& e, uint64_t target) { return e.offset < target; });
  if (entry == entries.end() || entry->offset != offset) return std::nullopt;
  return entry->size;
}

void BlobRawSizeCache::OnFlushCompleted(SequenceNumber seq) {
  std::lock_guard<std::mutex> lock(mutex_);
  // RocksDB installs a CF's flushed memtables in order. Notifications may
  // arrive out of order. A dropped entry can delay retirement until next flush.
  flushed_ = std::max(flushed_, seq);
  while (!finished_files_.empty() &&
         finished_files_.begin()->first <= flushed_) {
    EraseOldest();
  }
}

}  // namespace titandb
}  // namespace rocksdb
