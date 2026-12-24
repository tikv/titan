#pragma once

#include "table/internal_iterator.h"
#include "table/table_reader.h"

namespace rocksdb {
namespace titandb {

// TableCache keeps the reader alive until it releases the returned iterator.
InternalIterator* NewRawSizeIterator(InternalIterator* input,
                                     const TableReader& reader,
                                     Env::IOPriority priority);

}  // namespace titandb
}  // namespace rocksdb
