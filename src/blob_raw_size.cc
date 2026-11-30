#include "blob_raw_size.h"

#include "rocksdb/advanced_cache.h"
#include "util.h"

namespace rocksdb {
namespace titandb {

const char kBlobRawSizeMapProperty[] = "TitanDB.blob_raw_size_map.v1";

void BlobRawSizeCache::Put(const Slice& index, uint64_t size) {
  static const Cache::CacheItemHelper helper(CacheEntryRole::kMisc,
                                             &DeleteCacheValue<uint64_t>);
  cache->Insert(index, new uint64_t(size), &helper, sizeof(uint64_t));
}
bool BlobRawSizeCache::Get(const Slice& index, uint64_t* size) {
  auto* handle = cache->Lookup(index);
  if (!handle) return false;
  *size = *static_cast<uint64_t*>(cache->Value(handle));
  cache->Release(handle);
  return true;
}

}  // namespace titandb
}  // namespace rocksdb
