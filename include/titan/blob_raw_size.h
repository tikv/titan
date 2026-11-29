#pragma once

#include <cstdint>
#include <limits>

namespace rocksdb {
namespace titandb {

// Reserved size for an obsolete index whose blob is no longer available.
constexpr uint64_t kUnknownBlobRawSize = std::numeric_limits<uint64_t>::max();

}  // namespace titandb
}  // namespace rocksdb
