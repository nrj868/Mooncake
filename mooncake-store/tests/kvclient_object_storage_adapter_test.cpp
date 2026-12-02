#include "storage/distributed/kvclient/kvclient_object_storage_adapter.h"

#include <sys/uio.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

kv::Status Injected(kv::StatusCode code) {
    return kv::Status::Error(code, "injected");
}

// Records every SDK interaction so tests can assert call counts and order, and
// lets them inject submit, task and per-entry failures. RegisterRegions hands
// out one monotonic handle per region, in input order.
class FakeKvClient final : public kv::KvClient {
   public:
    kv::Status Init(const kv::KvClientConfig&) override { return {}; }

    kv::Status Shutdown() override {
        ++shutdown_calls_;
        return {};
    }

    kv::Status QueryAsync(const std::vector<kv::CacheKey>& keys,
                          kv::TaskId& task_id, const kv::IoOptions&) override {
        ++query_calls_;
        query_keys_ = keys;
        return StartTask(keys.size(), task_id, query_submit_status_);
    }

    kv::Status LoadAsync(const std::vector<kv::KVBuffer>& entries,
                         kv::TaskId& task_id, const kv::IoOptions&) override {
        ++load_calls_;
        load_entries_ = entries;
        return StartTask(entries.size(), task_id, load_submit_status_);
    }

    kv::Status StoreAsync(const std::vector<kv::KVBuffer>& entries,
                          kv::TaskId& task_id, const kv::IoOptions&) override {
        ++store_calls_;
        store_entries_ = entries;
        return StartTask(entries.size(), task_id, store_submit_status_);
    }

    kv::Status DeleteAsync(const std::vector<kv::CacheKey>& keys,
                           kv::TaskId& task_id, const kv::IoOptions&) override {
        ++delete_calls_;
        delete_keys_ = keys;
        return StartTask(keys.size(), task_id, delete_submit_status_);
    }

    bool Check(kv::TaskId) override { return true; }

    kv::Status Wait(kv::TaskId, std::uint64_t,
                    kv::TaskResult& result) override {
        ++wait_calls_;
        result.status = task_status_;
        // The adapter rejects a count mismatch, so mirror the submitted entry
        // count unless the test injected explicit per-entry statuses.
        result.entryStatus = entry_status_.empty()
                                 ? std::vector<kv::Status>(pending_entries_)
                                 : entry_status_;
        return wait_status_;
    }

    kv::Status RegisterRegions(
        const std::vector<kv::MemoryRegion>& regions,
        std::vector<kv::RegisteredMemory>& out) override {
        ++register_calls_;
        registered_regions_.insert(registered_regions_.end(), regions.begin(),
                                   regions.end());
        out.clear();
        if (!register_status_.ok()) return register_status_;
        for (const auto& region : regions) {
            out.push_back(kv::RegisteredMemory{region, next_handle_++, 1});
        }
        return {};
    }

    kv::Status UnregisterRegions(
        const std::vector<kv::MRHandle>& handles) override {
        ++unregister_calls_;
        return unregister_status_;
    }

    // Injectable results.
    kv::Status task_status_{};
    kv::Status wait_status_{};
    kv::Status register_status_{};
    kv::Status unregister_status_{};
    kv::Status query_submit_status_{};
    kv::Status load_submit_status_{};
    kv::Status store_submit_status_{};
    kv::Status delete_submit_status_{};
    std::vector<kv::Status> entry_status_;

    // Recorded calls.
    int query_calls_ = 0;
    int load_calls_ = 0;
    int store_calls_ = 0;
    int delete_calls_ = 0;
    int wait_calls_ = 0;
    int register_calls_ = 0;
    int unregister_calls_ = 0;
    int shutdown_calls_ = 0;
    std::vector<kv::CacheKey> query_keys_;
    std::vector<kv::CacheKey> delete_keys_;
    std::vector<kv::KVBuffer> load_entries_;
    std::vector<kv::KVBuffer> store_entries_;
    std::vector<kv::MemoryRegion> registered_regions_;

   private:
    kv::Status StartTask(size_t entry_count, kv::TaskId& task_id,
                         const kv::Status& submit_status) {
        pending_entries_ = entry_count;
        if (!submit_status.ok()) return submit_status;
        task_id = next_task_id_++;
        return {};
    }

    size_t pending_entries_ = 0;
    kv::MRHandle next_handle_ = 1;
    kv::TaskId next_task_id_ = 1;
};

// Owns the fake client and an adapter wired to it. The injected-client
// constructor is the adapter's test seam: Init() then only validates the
// adapter config and never calls the SDK's Init.
struct Harness {
    std::vector<char> arena;
    std::unique_ptr<KvClientObjectStorageAdapter> adapter;
    FakeKvClient* fake = nullptr;
    bool initialized = false;

    static constexpr size_t kArenaBytes = 4096;

    explicit Harness(bool init = true) : arena(kArenaBytes, '\0') {
        auto client = std::make_unique<FakeKvClient>();
        fake = client.get();
        adapter = std::make_unique<KvClientObjectStorageAdapter>(
            KvClientAdapterConfig{"/tmp/kvclient.conf"}, std::move(client));
        if (init) {
            auto result = adapter->Init();
            // An EXPECT in a constructor cannot abort the test, so publish the
            // outcome and let each test assert on it.
            initialized =
                result.has_value() &&
                adapter->RegisterMemory(arena.data(), arena.size(), true)
                    .has_value();
        }
    }

    char* At(size_t offset) { return arena.data() + offset; }
};

// Fails the current test unless the adapter reached the initialized state.
void RequireInitialized(const Harness& harness) {
    ASSERT_TRUE(harness.initialized) << "adapter Init() must succeed";
}

TEST(KvClientAdapterTest, ArenaRegisteredOnceAndReusedByPut) {
    Harness h;
    RequireInitialized(h);
    ASSERT_EQ(h.fake->register_calls_, 1);
    ASSERT_EQ(h.fake->registered_regions_.size(), 1u);
    EXPECT_EQ(h.fake->registered_regions_[0].addr,
              reinterpret_cast<uint64_t>(h.arena.data()));
    EXPECT_EQ(h.fake->registered_regions_[0].size, Harness::kArenaBytes);

    iovec first{h.At(0), 64};
    iovec second{h.At(128), 32};
    auto results = h.adapter->PutBatch({{"k1", &first, 1}, {"k2", &second, 1}});
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
    EXPECT_EQ(h.fake->register_calls_, 1);
    EXPECT_EQ(h.fake->unregister_calls_, 0);
    ASSERT_EQ(h.fake->store_entries_.size(), 2u);
    EXPECT_EQ(h.fake->store_entries_[0].buffer.handle, 1u);
    EXPECT_EQ(h.fake->store_entries_[1].buffer.handle, 1u);
    EXPECT_FALSE(h.fake->store_entries_[0].mrKey.has_value());
}

TEST(KvClientAdapterTest, UnregisteredRangeIsRejected) {
    Harness h;
    RequireInitialized(h);
    std::vector<char> outside(16, 'x');
    iovec iov{outside.data(), outside.size()};
    auto put = h.adapter->PutBatch({{"out", &iov, 1}});
    ASSERT_EQ(put.size(), 1u);
    EXPECT_EQ(put[0].error(), ErrorCode::INVALID_PARAMS);

    auto get = h.adapter->GetBatch({{"out", outside.data(), outside.size()}});
    ASSERT_EQ(get.size(), 1u);
    EXPECT_EQ(get[0].error(), ErrorCode::INVALID_PARAMS);

    auto straddle =
        h.adapter->GetBatch({{"end", h.At(Harness::kArenaBytes - 8), 16}});
    ASSERT_EQ(straddle.size(), 1u);
    EXPECT_EQ(straddle[0].error(), ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(h.fake->register_calls_, 1);
    EXPECT_EQ(h.fake->store_calls_, 0);
    EXPECT_EQ(h.fake->load_calls_, 0);
}

TEST(KvClientAdapterTest, MixedBatchSubmitsOnlyRegisteredEntries) {
    Harness h;
    RequireInitialized(h);
    std::vector<char> outside(16, 'x');
    iovec inside{h.At(0), 16};
    iovec out{outside.data(), outside.size()};
    auto results = h.adapter->PutBatch({{"in", &inside, 1}, {"out", &out, 1}});
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(h.fake->store_entries_.size(), 1u);
    EXPECT_EQ(h.fake->store_entries_[0].buffer.handle, 1u);
}

TEST(KvClientAdapterTest, ExternalRegionLifecycle) {
    Harness h;
    RequireInitialized(h);
    std::vector<char> external(64, 'x');
    ASSERT_TRUE(
        h.adapter->RegisterMemory(external.data(), external.size(), false)
            .has_value());
    EXPECT_EQ(h.fake->register_calls_, 2);

    iovec iov{external.data(), external.size()};
    EXPECT_TRUE(h.adapter->PutBatch({{"k", &iov, 1}})[0]);
    EXPECT_EQ(h.fake->register_calls_, 2);
    ASSERT_EQ(h.fake->store_entries_.size(), 1u);
    EXPECT_EQ(h.fake->store_entries_[0].buffer.handle, 2u);

    ASSERT_TRUE(h.adapter->UnregisterMemory(external.data()).has_value());
    EXPECT_EQ(h.fake->unregister_calls_, 1);
    EXPECT_EQ(h.adapter->PutBatch({{"k", &iov, 1}})[0].error(),
              ErrorCode::INVALID_PARAMS);
}

TEST(KvClientAdapterTest, ArenaIsPermanentAndUnregisterFailureIsRetryable) {
    Harness h;
    RequireInitialized(h);
    ASSERT_TRUE(h.adapter->UnregisterMemory(h.arena.data()).has_value());
    EXPECT_EQ(h.fake->unregister_calls_, 0);

    std::vector<char> external(64, 'x');
    ASSERT_TRUE(
        h.adapter->RegisterMemory(external.data(), external.size(), false)
            .has_value());
    h.fake->unregister_status_ = Injected(kv::StatusCode::CONNECTION_ERROR);
    auto failed = h.adapter->UnregisterMemory(external.data());
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    iovec iov{external.data(), external.size()};
    EXPECT_TRUE(h.adapter->PutBatch({{"k", &iov, 1}})[0])
        << "a failed unregister must keep the region usable";

    h.fake->unregister_status_ = {};
    ASSERT_TRUE(h.adapter->UnregisterMemory(external.data()).has_value());
    EXPECT_EQ(h.fake->unregister_calls_, 2);
}

}  // namespace
}  // namespace mooncake
