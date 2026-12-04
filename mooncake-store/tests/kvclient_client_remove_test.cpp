#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <unistd.h>

#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "test_server_helpers.h"

namespace mooncake::test {
namespace {

class RecordingObjectAdapter : public ObjectStorageAdapter {
   public:
    std::map<std::string, std::string> objects;
    std::vector<std::vector<std::string>> delete_batches;
    std::map<std::string, ErrorCode> delete_errors;
    bool short_delete_result = false;

    tl::expected<void, ErrorCode> Put(const std::string& key,
                                      std::span<const char> data) override {
        objects[key] = std::string(data.begin(), data.end());
        return {};
    }

    tl::expected<void, ErrorCode> PutV(const std::string& key, const iovec* iov,
                                       int count) override {
        std::string value;
        for (int i = 0; i < count; ++i) {
            value.append(static_cast<const char*>(iov[i].iov_base),
                         iov[i].iov_len);
        }
        objects[key] = std::move(value);
        return {};
    }

    tl::expected<size_t, ErrorCode> Get(const std::string& key, void* buf,
                                        size_t len) override {
        auto it = objects.find(key);
        if (it == objects.end())
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        if (len < it->second.size())
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        std::memcpy(buf, it->second.data(), it->second.size());
        return it->second.size();
    }

    ObjectStorageIoResults DeleteBatch(
        std::span<const std::string> keys) override {
        delete_batches.emplace_back(keys.begin(), keys.end());
        ObjectStorageIoResults results;
        for (const auto& key : keys) {
            auto error = delete_errors.find(key);
            if (error != delete_errors.end()) {
                results.emplace_back(tl::make_unexpected(error->second));
                continue;
            }
            objects.erase(key);
            results.emplace_back();
        }
        if (short_delete_result && !results.empty()) results.pop_back();
        return results;
    }

    tl::expected<bool, ErrorCode> Exists(const std::string& key) override {
        return objects.contains(key);
    }

    tl::expected<void, ErrorCode> Delete(const std::string& key) override {
        objects.erase(key);
        return {};
    }

    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    tl::expected<void, ErrorCode> Init() override { return {}; }

    tl::expected<void, ErrorCode> RegisterMemory(void*, size_t, bool) override {
        return {};
    }

    tl::expected<void, ErrorCode> UnregisterMemory(void*) override {
        return {};
    }

    const char* GetName() const override { return "recording"; }
};

class KvClientRemoveTest : public ::testing::Test {
   protected:
    void SetUp() override {
        root_ = (std::filesystem::temp_directory_path() /
                 ("kvclient_remove_" + std::to_string(::getpid()) + "_" +
                  std::to_string(++next_root_)))
                    .string();
        std::filesystem::create_directories(root_);

        SetEnv("MOONCAKE_ENABLE_DFS", "1");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "kvclient");
        SetEnv("MOONCAKE_DFS_ROOT_DIR", root_);
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_default_kv_lease_ttl(60000)
                                      .build()));
        writer_ = CreateClient("127.0.0.1:18301");
        provider_ = CreateClient("127.0.0.1:18302");
        ASSERT_NE(writer_, nullptr);
        ASSERT_NE(provider_, nullptr);

        segment_size_ = 16 * 1024 * 1024;
        segment_ = allocate_buffer_allocator_memory(segment_size_);
        ASSERT_NE(segment_, nullptr);
        ASSERT_TRUE(provider_->MountSegment(segment_, segment_size_, "tcp")
                        .has_value());

        AttachBackend("kvclient");
    }

    void TearDown() override {
        if (provider_ && segment_) {
            (void)provider_->UnmountSegment(segment_, segment_size_);
        }
        writer_.reset();
        provider_.reset();
        backend_.reset();
        master_.Stop();
        if (segment_) {
            std::free(segment_);
            segment_ = nullptr;
        }
        RestoreEnv();
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

    void AttachBackend(const std::string& adapter_type) {
        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = root_;

        DistributedStorageConfig distributed_config;
        distributed_config.fsdir = root_;
        distributed_config.fs_adapter_type = adapter_type;

        auto adapter = std::make_unique<RecordingObjectAdapter>();
        adapter_ = adapter.get();
        backend_ = std::make_shared<DistributedStorageBackend>(
            file_config, distributed_config, nullptr, std::move(adapter));
        ASSERT_TRUE(backend_->Init().has_value());
        writer_->SetDfsStorageBackend(backend_);
    }

    std::shared_ptr<Client> CreateClient(const std::string& hostname) {
        auto client = Client::Create(hostname, "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        return client ? *client : nullptr;
    }

    static ReplicateConfig DfsOnlyConfig() {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        return config;
    }

    void PutDfsOnly(const std::string& key, std::string& value) {
        std::vector<Slice> slices{Slice{value.data(), value.size()}};
        ASSERT_TRUE(writer_->Put(key, slices, DfsOnlyConfig()).has_value());
    }

    bool MetadataExists(const std::string& key) {
        auto probed = writer_->ProbeKey(key);
        EXPECT_TRUE(probed.has_value());
        return probed.has_value() && *probed;
    }

    size_t DeleteBatchCalls() const { return adapter_->delete_batches.size(); }

    void SetEnv(const std::string& key, const std::string& value) {
        const char* old_value = ::getenv(key.c_str());
        saved_env_.push_back({key, old_value
                                       ? std::optional<std::string>(old_value)
                                       : std::nullopt});
        ::setenv(key.c_str(), value.c_str(), 1);
    }

    void RestoreEnv() {
        for (auto it = saved_env_.rbegin(); it != saved_env_.rend(); ++it) {
            if (it->second) {
                ::setenv(it->first.c_str(), it->second->c_str(), 1);
            } else {
                ::unsetenv(it->first.c_str());
            }
        }
        saved_env_.clear();
    }

    inline static std::atomic<int> next_root_{0};
    testing::InProcMaster master_;
    std::shared_ptr<Client> writer_;
    std::shared_ptr<Client> provider_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    RecordingObjectAdapter* adapter_ = nullptr;
    void* segment_ = nullptr;
    size_t segment_size_ = 0;
    std::string root_;
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_env_;
};

TEST_F(KvClientRemoveTest, ValueFirstDeleteOrder) {
    std::string value = "value-first";
    PutDfsOnly("k", value);
    ASSERT_TRUE(writer_->Query("k").has_value());

    auto results = writer_->BatchRemove({"k"});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_HAS_LEASE);

    ASSERT_EQ(DeleteBatchCalls(), 1u);
    EXPECT_EQ(adapter_->delete_batches[0], std::vector<std::string>{"k"});
    EXPECT_FALSE(adapter_->objects.contains("k"));
    EXPECT_TRUE(MetadataExists("k"));
}

TEST_F(KvClientRemoveTest, AbsentValueIsFoldedIntoSuccessByAdapter) {
    std::string value = "miss";
    PutDfsOnly("k", value);
    adapter_->objects.erase("k");

    auto results = writer_->BatchRemove({"k"});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_EQ(DeleteBatchCalls(), 1u);
    EXPECT_FALSE(MetadataExists("k"));
}

TEST_F(KvClientRemoveTest, ValueDeleteFailureKeepsBoth) {
    std::string value = "kept";
    PutDfsOnly("k", value);
    adapter_->delete_errors["k"] = ErrorCode::DFS_SERVICE_UNAVAILABLE;

    auto results = writer_->BatchRemove({"k"});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(adapter_->objects.contains("k"));
    EXPECT_TRUE(MetadataExists("k"));

    adapter_->delete_errors.clear();
    auto retry = writer_->BatchRemove({"k"});
    ASSERT_EQ(retry.size(), 1u);
    EXPECT_TRUE(retry[0].has_value());
    EXPECT_FALSE(MetadataExists("k"));
}

TEST_F(KvClientRemoveTest, MixedBatchRetiresOnlyDeletedKeys) {
    std::string a = "a", b = "b", c = "c";
    PutDfsOnly("a", a);
    PutDfsOnly("b", b);
    PutDfsOnly("c", c);
    adapter_->delete_errors["b"] = ErrorCode::DFS_SERVICE_UNAVAILABLE;

    auto results = writer_->BatchRemove({"a", "b", "c"});
    ASSERT_EQ(results.size(), 3u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(results[2].has_value());

    ASSERT_EQ(DeleteBatchCalls(), 1u);
    EXPECT_EQ(adapter_->delete_batches[0],
              (std::vector<std::string>{"a", "b", "c"}));
    EXPECT_FALSE(MetadataExists("a"));
    EXPECT_TRUE(MetadataExists("b"));
    EXPECT_FALSE(MetadataExists("c"));
}

TEST_F(KvClientRemoveTest, RemoveAllAndRegexAreNotSupported) {
    std::string value = "bulk";
    PutDfsOnly("k", value);
    const size_t before = DeleteBatchCalls();

    auto all = writer_->RemoveAll();
    ASSERT_FALSE(all.has_value());
    EXPECT_EQ(all.error(), ErrorCode::NOT_SUPPORTED);

    auto regex = writer_->RemoveByRegex("k.*");
    ASSERT_FALSE(regex.has_value());
    EXPECT_EQ(regex.error(), ErrorCode::NOT_SUPPORTED);

    EXPECT_EQ(DeleteBatchCalls(), before);
    EXPECT_TRUE(MetadataExists("k"));
    EXPECT_TRUE(adapter_->objects.contains("k"));
}

TEST_F(KvClientRemoveTest, DuplicateKeysKeepPerKeyResults) {
    std::string value = "dup";
    PutDfsOnly("k", value);

    auto results = writer_->BatchRemove({"k", "k", "k"});
    ASSERT_EQ(results.size(), 3u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(results[2].has_value());
    EXPECT_EQ(results[2].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(KvClientRemoveTest, EmptyBatchReturnsNoResults) {
    auto results = writer_->BatchRemove({});
    EXPECT_TRUE(results.empty());
    ASSERT_EQ(DeleteBatchCalls(), 1u);
    EXPECT_TRUE(adapter_->delete_batches[0].empty());
}

TEST_F(KvClientRemoveTest, ShortProviderResultFailsEveryKey) {
    std::string a = "a", b = "b", c = "c";
    PutDfsOnly("a", a);
    PutDfsOnly("b", b);
    PutDfsOnly("c", c);
    adapter_->short_delete_result = true;

    auto results = writer_->BatchRemove({"a", "b", "c"});
    ASSERT_EQ(results.size(), 3u);
    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_FALSE(results[i].has_value()) << i;
        EXPECT_EQ(results[i].error(), ErrorCode::INTERNAL_ERROR) << i;
    }
    EXPECT_TRUE(MetadataExists("a"));
    EXPECT_TRUE(MetadataExists("b"));
    EXPECT_TRUE(MetadataExists("c"));
}

TEST_F(KvClientRemoveTest, MissReconcileEvictsDfsReplica) {
    std::string value = "reconcile";
    PutDfsOnly("k", value);
    adapter_->objects.erase("k");

    auto query = writer_->Query("k");
    ASSERT_TRUE(query.has_value());
    std::vector<char> output(value.size(), '\0');
    std::vector<Slice> slices{Slice{output.data(), output.size()}};
    auto read = writer_->Get("k", *query, slices);
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(MetadataExists("k"));
}

TEST_F(KvClientRemoveTest, KvcsKeepsMetadataFirst) {
    AttachBackend("kvcs-lowlevel");
    std::string value = "kvcs";
    PutDfsOnly("k", value);
    ASSERT_TRUE(writer_->Query("k").has_value());

    auto results = writer_->BatchRemove({"k"});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_HAS_LEASE);

    EXPECT_EQ(DeleteBatchCalls(), 0u);
    EXPECT_TRUE(adapter_->objects.contains("k"));
}

}  // namespace
}  // namespace mooncake::test
