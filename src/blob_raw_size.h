#pragma once

#include "rocksdb/cache.h"
#include "titan/blob_raw_size.h"

namespace rocksdb {
namespace titandb {

// Remember value lengths across compactions without changing BlobIndex or WAL
// encoding. This SST property stores sorted, unique fixed64 triples
// (blob file number, offset, raw value length); unknown lengths are omitted.
// Compaction reads this map, while Region-size queries use the separate range
// index that TiKV rebuilds from the same per-record lengths.
extern const char kBlobRawSizeMapProperty[];

// GC already has the original value but writes only a legacy BlobIndex to the
// WAL/memtable. Pass its length to flush through this bounded per-CF cache.
// Keys are encoded BlobIndices with immutable physical addresses, so entries
// need no memtable/snapshot lifetime tracking. On eviction or restart, flush
// tries to read the durable blob; this cache owns only size hints.
class BlobRawSizeState {
 public:
  BlobRawSizeState() : cache(NewLRUCache(8 << 20)) {}
  void Put(const Slice& index, uint64_t size);
  bool Get(const Slice& index, uint64_t* size);
  // Bounded GC-to-flush cache. Eviction only causes a blob read.
  const std::shared_ptr<Cache> cache;
};

}  // namespace titandb
}  // namespace rocksdb
