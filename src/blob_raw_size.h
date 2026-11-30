#pragma once

#include "rocksdb/cache.h"
#include "titan/blob_raw_size.h"

namespace rocksdb {
namespace titandb {

// This SST property stores sorted, unique fixed64 triples
// (blob file number, offset, raw value length); unknown lengths are omitted.
extern const char kBlobRawSizeMapProperty[];

// GC has the original value but writes only a BlobIndex to the
// WAL/memtable. Pass its length to flush through this bounded per-CF cache.
// Keys are encoded BlobIndices with immutable physical addresses, so entries
// need no memtable/snapshot lifetime tracking. Cache misses are backfilled
// during normal flush or compaction; early recovery flush leaves them unknown.
class BlobRawSizeCache {
 public:
  BlobRawSizeCache() : cache(NewLRUCache(8 << 20)) {}
  void Put(const Slice& index, uint64_t size);
  bool Get(const Slice& index, uint64_t* size);
  // Bounded GC-to-flush cache. Eviction only causes a blob read.
  const std::shared_ptr<Cache> cache;
};

}  // namespace titandb
}  // namespace rocksdb
