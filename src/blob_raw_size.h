#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/types.h"

namespace rocksdb {
namespace titandb {

// Titan encodes the original value length as varint32. Never truncate a
// wider hint from the builder or cache into a valid-looking length.
inline std::optional<uint32_t> ToBlobRawSize(uint64_t size) {
  if (size > UINT32_MAX) return std::nullopt;
  return static_cast<uint32_t>(size);
}

// Block header: one format version byte followed by one compression byte.
// V1 stores plain entries or a single Zstd frame. Each entry contains a
// fixed64 file number, fixed64 offset, and fixed32 raw value length.
constexpr size_t kRawSizeEntryBytes = 2 * sizeof(uint64_t) + sizeof(uint32_t);
std::string EncodeBlobRawSizeBlock(std::string entries);
// An empty result leaves the sizes unknown for backfill.
std::string DecodeBlobRawSizeBlock(Slice block, uint64_t num_entries);

// GC writes only the new BlobIndex to the WAL and memtable. Keep its length
// until flush, subject to a per-CF soft limit on the entry arrays.
class BlobRawSizeCache {
 public:
  struct Entry {
    uint64_t offset;
    uint32_t size;
  };
  using Batch = std::map<uint64_t, std::vector<Entry>>;

  explicit BlobRawSizeCache(size_t limit_bytes = 256ULL << 20)
      : limit_bytes_(limit_bytes) {}

  // Move the entries into the cache, keeping the file numbers for FinishJob.
  void BeginJob(Batch& batch);
  // Returns the number of entries evicted before flush.
  size_t FinishJob(const Batch& batch, SequenceNumber last_write);
  std::optional<uint32_t> Get(Slice encoded);
  void OnFlushCompleted(SequenceNumber seq);

 private:
  size_t EraseOldest();

  std::mutex mutex_;
  Batch files_;
  // Only finished jobs can be evicted. Files in one job share a sequence.
  std::multimap<SequenceNumber, uint64_t> finished_files_;
  const size_t limit_bytes_;
  size_t bytes_ = 0;
  SequenceNumber flushed_ = 0;
};

}  // namespace titandb
}  // namespace rocksdb
