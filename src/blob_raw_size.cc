#include "blob_raw_size.h"

#ifdef ZSTD
#include <zstd.h>
#endif

#include "rocksdb/advanced_cache.h"
#include "util.h"
#include "util/coding.h"

namespace rocksdb {
namespace titandb {

const char kBlobRawSizesProperty[] = "TitanDB.blob_raw_sizes";
const char kZstdBlobRawSizesProperty[] = "TitanDB.blob_raw_sizes.zstd";

void StoreBlobRawSizeEntries(std::string entries,
                             UserCollectedProperties* props) {
#if ZSTD_VERSION_NUMBER >= 10300
  // A short or incompressible property can be smaller in its original format.
  std::string compressed(entries.size(), '\0');
  size_t n = ZSTD_compress(compressed.data(), compressed.size(), entries.data(),
                           entries.size(), 3);
  if (!ZSTD_isError(n) && n < entries.size()) {
    props->emplace(kZstdBlobRawSizesProperty, compressed.substr(0, n));
    return;
  }
#endif
  props->emplace(kBlobRawSizesProperty, std::move(entries));
}

uint64_t BlobRawSizeEntries::RawSizeAt(size_t index) const {
  const char* size = bytes->data() + index * entry_bytes + 2 * sizeof(uint64_t);
  return entry_bytes == kRawSizeEntryBytes ? DecodeFixed32(size)
                                           : DecodeFixed64(size);
}

BlobRawSizeEntries ReadBlobRawSizeEntries(
    const std::shared_ptr<const TableProperties>& table) {
  struct Format {
    const char* plain;
    const char* zstd;
    size_t entry_bytes;
  };
  static constexpr Format formats[] = {
      {kBlobRawSizesProperty, kZstdBlobRawSizesProperty, kRawSizeEntryBytes},
      // Earlier draft builds used these names for compact and wide entries.
      {"TitanDB.blob_raw_size_map.v3", "TitanDB.blob_raw_size_map.v3.zstd",
       kRawSizeEntryBytes},
      {"TitanDB.blob_raw_size_map.v1", "TitanDB.blob_raw_size_map.v2",
       3 * sizeof(uint64_t)},
  };

  const auto& props = table->user_collected_properties;
  for (const auto& format : formats) {
    auto plain = props.find(format.plain);
    if (plain != props.end()) {
      return {std::shared_ptr<const std::string>(table, &plain->second),
              format.entry_bytes};
    }
#if ZSTD_VERSION_NUMBER >= 10300
    auto it = props.find(format.zstd);
    if (it == props.end()) continue;
    const auto& frame = it->second;
    auto size = ZSTD_getFrameContentSize(frame.data(), frame.size());
    // Each distinct address comes from at least one SST entry. Bound the
    // allocation before trusting the length from the frame header.
    if (size == 0 || size > std::string().max_size() ||
        size % format.entry_bytes != 0 ||
        size / format.entry_bytes > table->num_entries) {
      return {};
    }
    auto entries = std::make_shared<std::string>(size, '\0');
    size_t n = ZSTD_decompress(entries->data(), entries->size(), frame.data(),
                               frame.size());
    if (n == size) return {std::move(entries), format.entry_bytes};
    return {};
#endif
  }
  return {};
}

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
