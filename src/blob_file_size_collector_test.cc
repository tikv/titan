#include "blob_file_size_collector.h"

#ifdef ZSTD
#include <zstd.h>
#endif

#include "raw_size_iterator.h"
#include "test_util/testharness.h"

namespace rocksdb {
namespace titandb {

class BlobFileSizeCollectorTest : public testing::Test {
 public:
  Env* env_{Env::Default()};
  EnvOptions env_options_;
  TitanDBOptions db_options_;
  TitanCFOptions cf_options_;
  // Derived options.
  ImmutableDBOptions db_ioptions_;
  MutableCFOptions cf_moptions_;
  ImmutableCFOptions cf_ioptions_;
  ImmutableOptions ioptions_;
  std::shared_ptr<const SliceTransform> prefix_extractor_ = nullptr;

  std::unique_ptr<TableFactory> table_factory_;
  std::vector<std::unique_ptr<IntTblPropCollectorFactory>> collectors_;

  std::string tmpdir_;
  std::string file_name_;

  BlobFileSizeCollectorTest()
      : table_factory_(NewBlockBasedTableFactory()),
        tmpdir_(test::TmpDir(env_)),
        file_name_(tmpdir_ + "/TEST") {
    db_options_.dirname = tmpdir_;
    auto blob_file_size_collector_factory =
        std::make_shared<BlobFileSizeCollectorFactory>();
    collectors_.emplace_back(new UserKeyTablePropertiesCollectorFactory(
        blob_file_size_collector_factory));
    // Refresh options.
    db_ioptions_ = ImmutableDBOptions(db_options_);
    cf_moptions_ = MutableCFOptions(cf_options_);
    cf_ioptions_ = ImmutableCFOptions(cf_options_);
    ioptions_ = ImmutableOptions(db_ioptions_, cf_ioptions_);
  }

  ~BlobFileSizeCollectorTest() {
    env_->DeleteFile(file_name_);
    env_->DeleteDir(tmpdir_);
  }

  void NewFileWriter(std::unique_ptr<WritableFileWriter>* result) {
    std::unique_ptr<FSWritableFile> writable_file;
    ASSERT_OK(env_->GetFileSystem()->NewWritableFile(
        file_name_, FileOptions(env_options_), &writable_file,
        nullptr /*dbg*/));
    result->reset(new WritableFileWriter(std::move(writable_file), file_name_,
                                         FileOptions(env_options_)));
    ASSERT_TRUE(*result);
  }

  void NewTableBuilder(WritableFileWriter* file,
                       std::unique_ptr<TableBuilder>* result) {
    CompressionOptions compression_opts;
    TableBuilderOptions options(
        ioptions_, cf_moptions_, cf_ioptions_.internal_comparator, &collectors_,
        kNoCompression, compression_opts, 0 /*column_family_id*/,
        kDefaultColumnFamilyName, 0 /*level*/);
    result->reset(table_factory_->NewTableBuilder(options, file));
    ASSERT_TRUE(*result);
  }

  void NewFileReader(std::unique_ptr<RandomAccessFileReader>* result) {
    std::unique_ptr<FSRandomAccessFile> file;
    ASSERT_OK(env_->GetFileSystem()->NewRandomAccessFile(
        file_name_, FileOptions(env_options_), &file, nullptr /*dbg*/));
    result->reset(new RandomAccessFileReader(std::move(file), file_name_,
                                             env_->GetSystemClock().get()));
    ASSERT_TRUE(*result);
  }

  void NewTableReader(std::unique_ptr<RandomAccessFileReader>&& file,
                      std::unique_ptr<TableReader>* result) {
    TableReaderOptions options(ioptions_, prefix_extractor_, env_options_,
                               cf_ioptions_.internal_comparator, 0);
    uint64_t file_size = 0;
    ASSERT_OK(env_->GetFileSize(file->file_name(), &file_size));
    ASSERT_TRUE(file_size > 0);
    ASSERT_OK(table_factory_->NewTableReader(options, std::move(file),
                                             file_size, result));
    ASSERT_TRUE(*result);
  }
};

TEST_F(BlobFileSizeCollectorTest, Basic) {
  std::unique_ptr<WritableFileWriter> wfile;
  NewFileWriter(&wfile);
  std::unique_ptr<TableBuilder> table_builder;
  NewTableBuilder(wfile.get(), &table_builder);

  constexpr uint64_t kFirstFileNumber = 1ULL;
  constexpr uint64_t kSecondFileNumber = 2ULL;
  const int kNumEntries = 100;
  char buf[16];
  for (int i = 0; i < kNumEntries; i++) {
    ParsedInternalKey ikey;
    snprintf(buf, sizeof(buf), "%15d", i);
    ikey.user_key = buf;
    ikey.type = kTypeTitanBlobIndex;
    std::string key;
    AppendInternalKey(&key, ikey);

    BlobIndex index;
    if (i % 2 == 0) {
      index.file_number = kFirstFileNumber;
    } else {
      index.file_number = kSecondFileNumber;
    }
    index.blob_handle.size = 10;
    std::string value;
    index.EncodeTo(&value);

    table_builder->Add(key, value);
  }
  ASSERT_OK(table_builder->status());
  ASSERT_EQ(kNumEntries, table_builder->NumEntries());
  ASSERT_OK(table_builder->Finish());
  ASSERT_OK(wfile->Flush());
  ASSERT_OK(wfile->Sync(true));

  std::unique_ptr<RandomAccessFileReader> rfile;
  NewFileReader(&rfile);
  std::unique_ptr<TableReader> table_reader;
  NewTableReader(std::move(rfile), &table_reader);

  ASSERT_FALSE(table_reader->HasTitanBlobRawSizes());
  auto table_properties = table_reader->GetTableProperties();
  ASSERT_TRUE(table_properties);
  auto iter = table_properties->user_collected_properties.find(
      BlobFileSizeCollector::kPropertiesName);
  ASSERT_TRUE(iter != table_properties->user_collected_properties.end());

  Slice raw_blob_file_size_prop(iter->second);
  std::map<uint64_t, uint64_t> result;
  BlobFileSizeCollector::Decode(&raw_blob_file_size_prop, &result);

  ASSERT_EQ(2, result.size());

  ASSERT_EQ(kNumEntries / 2 * 10, result[kFirstFileNumber]);
  ASSERT_EQ(kNumEntries / 2 * 10, result[kSecondFileNumber]);
}

TEST_F(BlobFileSizeCollectorTest, UnknownSizesDoNotAffectFileAccounting) {
  for (bool all_unknown : {false, true}) {
    BlobFileSizeCollector collector;
    const std::optional<uint64_t> lengths[] = {0, std::nullopt, UINT32_MAX,
                                               uint64_t{UINT32_MAX} + 1};
    for (uint64_t i = 0; i < 4; ++i) {
      std::string value;
      BlobIndex{1, {i * 10, 10}}.EncodeTo(&value);
      if (all_unknown || !lengths[i]) {
        ASSERT_OK(collector.AddUserKey("key", value, kEntryBlobIndex, 0, 0));
      } else {
        ASSERT_OK(collector.AddUserKeyWithTitanBlobRawSize(
            "key", value, kEntryBlobIndex, 0, 0, *lengths[i]));
      }
    }
    UserCollectedProperties properties;
    auto block = collector.FinishTitanBlobRawSizes();
    ASSERT_OK(collector.Finish(&properties));
    ASSERT_EQ(1, properties.size());
    Slice encoded(properties.at(BlobFileSizeCollector::kPropertiesName));
    std::map<uint64_t, uint64_t> file_sizes;
    ASSERT_TRUE(BlobFileSizeCollector::Decode(&encoded, &file_sizes));
    ASSERT_EQ(40, file_sizes.at(1));
    auto entries = DecodeBlobRawSizeBlock(block, 4);
    if (all_unknown) {
      ASSERT_TRUE(entries.empty());
    } else {
      ASSERT_EQ(40, entries.size());
      ASSERT_EQ(0, DecodeFixed32(entries.data() + 16));
      ASSERT_EQ(20, DecodeFixed64(entries.data() + 28));
      ASSERT_EQ(UINT32_MAX, DecodeFixed32(entries.data() + 36));
    }
  }
}

TEST_F(BlobFileSizeCollectorTest, RawSizeBlock) {
  constexpr uint64_t kNumEntries = 256;
  std::string entries;
  for (uint64_t i = 0; i < kNumEntries; ++i) {
    PutFixed64(&entries, 7);
    PutFixed64(&entries, i * 100);
    PutFixed32(&entries, 4096);
  }
  auto block = EncodeBlobRawSizeBlock(entries);
  ASSERT_EQ(entries, DecodeBlobRawSizeBlock(block, kNumEntries));
  ASSERT_TRUE(DecodeBlobRawSizeBlock(block, kNumEntries - 1).empty());
  ASSERT_EQ(1, block[0]);
#if ZSTD_VERSION_NUMBER >= 10300
  ASSERT_EQ(kZSTD, block[1]);
  ASSERT_LT(block.size(), entries.size());
#else
  ASSERT_EQ(kNoCompression, block[1]);
#endif
  block.pop_back();
  ASSERT_TRUE(DecodeBlobRawSizeBlock(block, kNumEntries).empty());
  const std::string single = "abcdefghijklmnopqrst";
  block = EncodeBlobRawSizeBlock(single);
  ASSERT_EQ(1, block[0]);
  ASSERT_EQ(kNoCompression, block[1]);
  ASSERT_EQ(single, block.substr(2));
  ASSERT_EQ(single, DecodeBlobRawSizeBlock(block, 1));
  ASSERT_TRUE(DecodeBlobRawSizeBlock(block.substr(0, 1), 1).empty());
  block[0] = 2;
  ASSERT_TRUE(DecodeBlobRawSizeBlock(block, 1).empty());
  block[0] = 1;
  block[1] = 42;
  ASSERT_TRUE(DecodeBlobRawSizeBlock(block, 1).empty());
}

TEST_F(BlobFileSizeCollectorTest, AddressMapSeek) {
  std::unique_ptr<WritableFileWriter> file;
  NewFileWriter(&file);
  std::unique_ptr<TableBuilder> builder;
  NewTableBuilder(file.get(), &builder);
  auto add = [&](const char* key, int seq, BlobIndex index,
                 std::optional<uint32_t> size) {
    std::string value;
    index.EncodeTo(&value);
    InternalKey ikey(key, seq, kTypeTitanBlobIndex);
    if (size) {
      builder->AddWithTitanBlobRawSize(ikey.Encode(), value, *size);
    } else {
      builder->Add(ikey.Encode(), value);
    }
  };
  // Key order differs from address order. Two versions share an offset
  // in different files, and a later reference lacks its own size hint.
  add("a", 2, {2, {10, 4}}, 0);
  add("a", 1, {1, {10, 4}}, UINT32_MAX);
  builder->Add(InternalKey("b", 1, kTypeValue).Encode(), "inline");
  add("c", 1, {1, {20, 4}}, std::nullopt);
  add("d", 1, {1, {30, 4}}, 303);
  add("e", 1, {2, {10, 4}}, std::nullopt);
  ASSERT_OK(builder->Finish());
  ASSERT_OK(file->Close());

  std::unique_ptr<RandomAccessFileReader> rfile;
  NewFileReader(&rfile);
  std::unique_ptr<TableReader> reader;
  NewTableReader(std::move(rfile), &reader);
  ReadOptions ro;
  auto* input = reader->NewIterator(ro, nullptr, nullptr, false,
                                    TableReaderCaller::kUncategorized);
  bool released = false;
  input->RegisterCleanup(
      [](void* flag, void*) { *static_cast<bool*>(flag) = true; }, &released,
      nullptr);
  std::unique_ptr<InternalIterator> iter(
      NewRawSizeIterator(input, *reader, Env::IO_LOW));
  iter->Seek(InternalKey("d", 1, kTypeTitanBlobIndex).Encode());
  ASSERT_TRUE(iter->Valid());
  ASSERT_EQ(303, iter->GetTitanBlobRawSize());
  iter->SeekToFirst();
  const std::optional<uint32_t> expected[] = {
      0, UINT32_MAX, std::nullopt, std::nullopt, 303, 0};
  for (auto size : expected) {
    ASSERT_TRUE(iter->Valid());
    ASSERT_EQ(size, iter->GetTitanBlobRawSize());
    iter->Next();
  }
  ASSERT_FALSE(iter->Valid());
  ASSERT_OK(iter->status());
  iter.reset();
  ASSERT_TRUE(released);
}

}  // namespace titandb
}  // namespace rocksdb

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
