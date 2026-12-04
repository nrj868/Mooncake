#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include "client_service.h"
#include "device/accelerator_registry.h"
#include "embedded_master.h"
#include "storage/external/external_store_backend.h"

namespace mooncake {
namespace {
const TenantId tenant("tenant");

TEST(ExternalStoreBackendTest, OpenRequiresValidConfigurationAndFunctions) {
    EXPECT_FALSE(ExternalStoreBackend::Open("", "test", tenant));
    EXPECT_FALSE(ExternalStoreBackend::Open(
        "/missing/external-store-test-library", "test", tenant));
    EXPECT_FALSE(
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "bad", tenant));
    setenv("MC_TEST_ABI_FAULT", "incomplete", 1);
    auto missing =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant);
    unsetenv("MC_TEST_ABI_FAULT");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::NOT_SUPPORTED);
}

TEST(ExternalStoreBackendTest, PassesTypedWholeAndRangeRequestsToCPlugin) {
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
    const std::string key("a\0b", 3);
    char buffer[] = "------";
    auto get = backend->BatchGetAsync({key}, {{{buffer, 2}, {buffer + 2, 4}}});
    ASSERT_TRUE(get);
    EXPECT_EQ(backend->Wait(*get).value().at(0).value(), 4);
    EXPECT_STREQ(buffer, "abcd--");

    auto put = backend->BatchPutAsync({key}, {{{buffer, 2}, {buffer + 2, 2}}});
    ASSERT_TRUE(put);
    EXPECT_EQ(backend->Wait(*put).value().at(0).value(), 0);
    auto range_put =
        backend->BatchPutRangesAsync({key}, {{{buffer + 2, 2}}}, {{4096}});
    ASSERT_TRUE(range_put);
    EXPECT_EQ(backend->Wait(*range_put).value().at(0).value(), 0);
    EXPECT_FALSE(backend->BatchPutRangesAsync({key}, {{{buffer, 2}}}, {}));

    auto range_get =
        backend->BatchGetRangesAsync({key}, {{{buffer + 4, 2}}}, {{37}});
    ASSERT_TRUE(range_get);
    EXPECT_EQ(backend->Wait(*range_get).value().at(0).value(), 2);
    EXPECT_STREQ(buffer, "abcdef");
}

TEST(ExternalStoreBackendTest, GuardConsumesTaskBeforeShutdown) {
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
    {
        auto task = backend->BatchExistsAsync(
            {std::string("a\0b", 3), "missing", "failed"});
        ASSERT_TRUE(task);
        ExternalStoreTaskGuard guard(backend, *task);
    }
    ASSERT_TRUE(backend->Shutdown());  // Plugin checks every task was consumed.
    EXPECT_TRUE(backend->Shutdown());
    EXPECT_FALSE(backend->BatchExistsAsync({"closed"}));
}

TEST(ExternalStoreBackendTest,
     GuardKeepsInstanceAndLibraryAliveThroughPartialCompletion) {
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
    auto submitted = backend->BatchExistsAsync(
        {std::string("a\0b", 3), "missing", "failed"});
    ASSERT_TRUE(submitted);
    std::weak_ptr<ExternalStoreBackend> weak = backend;
    ExternalStoreTaskGuard guard(backend, *submitted);
    backend.reset();
    ASSERT_FALSE(weak.expired());
    auto items = guard.Wait().value();
    ASSERT_EQ(items.size(), 3);
    EXPECT_EQ(items[0].value(), 8192);
    ASSERT_FALSE(items[1]);
    EXPECT_EQ(items[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(items[2]);
    EXPECT_EQ(items[2].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_TRUE(guard.Wait().value().empty());
    EXPECT_TRUE(weak.expired());
}

std::optional<std::shared_ptr<Client>> OpenTestClient(EmbeddedMaster& master) {
    setenv("MC_EXTERNAL_STORE_PLUGIN", EXTERNAL_TEST_LIBRARY, 1);
    setenv("MC_EXTERNAL_STORE_OPTIONS", R"({"config_path":"test"})", 1);
    auto client =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                       master.master_address(), nullptr, {}, tenant.value());
    unsetenv("MC_EXTERNAL_STORE_OPTIONS");
    unsetenv("MC_EXTERNAL_STORE_PLUGIN");
    return client;
}

TEST(ExternalStoreBackendTest, QueryDistinguishesItemMissFromBatchFailure) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    auto client = OpenTestClient(master);
    ASSERT_TRUE(client);
    auto info = (*client)->BatchQueryExternal(
        {std::string("a\0b", 3), "missing", "failed", "unknown-size"});
    ASSERT_EQ(info.size(), 4);
    EXPECT_TRUE(info[0].value().exists);
    EXPECT_EQ(info[0]->size, 8192);
    EXPECT_FALSE(info[1].value().exists);
    EXPECT_FALSE(info[1]->size);
    ASSERT_FALSE(info[2]);
    EXPECT_EQ(info[2].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_TRUE(info[3].value().exists);
    EXPECT_FALSE(info[3]->size);

    auto failed = (*client)->BatchQueryExternal({"batch-missing"});
    ASSERT_EQ(failed.size(), 1);
    ASSERT_FALSE(failed.front());
    EXPECT_EQ(failed.front().error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(ExternalStoreBackendTest, GuardCanWaitAfterClientDestruction) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    auto client = OpenTestClient(master);
    ASSERT_TRUE(client);
    auto guard = (*client)->BatchRemoveExternalAsync(
        {std::string("a\0b", 3), "missing", "failed"});
    ASSERT_TRUE(guard);
    std::weak_ptr<Client> weak = *client;
    client.reset();
    ASSERT_TRUE(weak.expired());

    auto items = guard->Wait().value();
    ASSERT_EQ(items.size(), 3);
    EXPECT_EQ(items[0].value(), 0);
    ASSERT_FALSE(items[1]);
    EXPECT_EQ(items[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(items[2]);
    EXPECT_EQ(items[2].error(), ErrorCode::TRANSFER_FAIL);
}

class SimulatedDevice final : public device::AcceleratorDevice {
   public:
    device::AcceleratorVendor Vendor() const override {
        return device::AcceleratorVendor::kAscend;
    }
    bool Available(bool) const override { return true; }
    device::PointerInfo QueryPointer(const void* ptr) const override {
        return ptr == buffer.data()
                   ? device::PointerInfo{device::MemoryKind::kDevice, 0}
                   : device::PointerInfo{};
    }
    int32_t CurrentDeviceId() const override { return 0; }
    void SetContext(int32_t) const override {}
    bool Copy(void*, const void*, size_t,
              device::CopyDirection) const override {
        return false;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t) const override { return {}; }
    alignas(512) std::array<char, 2048> buffer{};
};

// The KVClient simulator config for this fixture uses
// client.namespace_value_sizes=tenant:1024.
TEST(ExternalStoreBackendTest, ProviderRoundTrip) {
    auto lib = std::getenv("MC_TEST_PROVIDER_LIBRARY");
    auto config = std::getenv("MC_TEST_PROVIDER_CONFIG");
    if (!lib || !config)
        GTEST_SKIP() << "Requires the independently built simulator SDK";
    static SimulatedDevice device;
    static device::AcceleratorDeviceRegistrar registered(device);
    auto& bytes = device.buffer;
    alignas(512) std::array<char, 2048> host;
    host.fill('-');
    auto backend = ExternalStoreBackend::Open(lib, config, tenant).value();
    ASSERT_TRUE(backend->RegisterMemory(bytes.data(), bytes.size(), "*"));
    ASSERT_TRUE(backend->RegisterMemory(host.data(), host.size(), "*"));
    memset(bytes.data(), 'a', 512);
    memset(bytes.data() + 512, 'b', 512);
    const std::string key("round\0trip", 10);
    auto put = backend->BatchPutAsync(
        {key, "invalid", "empty"},
        {{{bytes.data(), 512}, {nullptr, 0}, {bytes.data() + 512, 512}},
         {{nullptr, 512}},
         {{nullptr, 0}}});
    ASSERT_TRUE(put);
    auto writes = backend->Wait(*put).value();
    ASSERT_EQ(writes.size(), 3);
    EXPECT_EQ(writes[0].value(), 0);
    EXPECT_FALSE(writes[1]);
    EXPECT_FALSE(writes[2]);
    auto exists = backend->BatchExistsAsync({key, "missing"});
    ASSERT_TRUE(exists);
    auto queried = backend->Wait(*exists).value();
    ASSERT_EQ(queried.size(), 2);
    EXPECT_EQ(queried[0].value(), 1024);
    ASSERT_FALSE(queried[1]);
    EXPECT_EQ(queried[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    auto get = backend->BatchGetAsync(
        {key, key}, {{{host.data() + 1536, 512}},
                     {{host.data(), 512}, {host.data() + 512, 1024}}});
    ASSERT_TRUE(get);
    auto reads = backend->Wait(*get).value();
    ASSERT_EQ(reads.size(), 2);
    ASSERT_FALSE(reads[0]);
    EXPECT_EQ(reads[0].error(), ErrorCode::BUFFER_OVERFLOW);
    EXPECT_EQ(reads[1].value(), 1024);
    EXPECT_EQ(memcmp(bytes.data(), host.data(), 1024), 0);
    EXPECT_TRUE(std::all_of(host.begin() + 1024, host.end(),
                            [](char c) { return c == '-'; }));
    auto ranged =
        backend->BatchPutRangesAsync({key}, {{{bytes.data(), 512}}}, {{512}});
    ASSERT_TRUE(ranged);
    EXPECT_EQ(backend->Wait(*ranged).value().at(0).value(), 0);
    auto read = backend->BatchGetRangesAsync({key, key, key},
                                             {{{bytes.data() + 1536, 512}},
                                              {{bytes.data(), 512}},
                                              {{bytes.data() + 1024, 512}}},
                                             {{512}, {}, {0}});
    ASSERT_TRUE(read);
    auto ranges = backend->Wait(*read).value();
    ASSERT_EQ(ranges.size(), 3);
    EXPECT_EQ(ranges[0].value(), 512);
    ASSERT_FALSE(ranges[1]);
    EXPECT_EQ(ranges[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ranges[2].value(), 512);
    EXPECT_EQ(memcmp(bytes.data(), bytes.data() + 1536, 512), 0);
    auto remove = backend->BatchRemoveAsync({key});
    ASSERT_TRUE(remove);
    EXPECT_EQ(backend->Wait(*remove).value().at(0).value(), 0);
    exists = backend->BatchExistsAsync({key});
    ASSERT_TRUE(exists);
    auto missing = backend->Wait(*exists).value().at(0);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(backend->UnregisterMemory(bytes.data()));
    EXPECT_TRUE(backend->UnregisterMemory(host.data()));
}

TEST(ExternalStoreBackendTest, ProviderPublishesOnlyAfterAllRangesArrive) {
    auto lib = std::getenv("MC_TEST_PROVIDER_LIBRARY");
    auto config = std::getenv("MC_TEST_PROVIDER_CONFIG");
    if (!lib || !config)
        GTEST_SKIP() << "Requires the independently built simulator SDK";
    const std::string key("range-publication");
    alignas(512) std::array<char, 1024> data;
    alignas(512) std::array<char, 1024> target{};
    std::fill_n(data.begin(), 512, 'x');
    std::fill_n(data.begin() + 512, 512, 'y');
    auto writer = ExternalStoreBackend::Open(lib, config, tenant).value();
    auto reader = ExternalStoreBackend::Open(lib, config, tenant).value();
    ASSERT_TRUE(writer->RegisterMemory(data.data(), data.size(), "*"));
    ASSERT_TRUE(reader->RegisterMemory(target.data(), target.size(), "*"));
    auto write_half = [&](size_t offset) {
        return writer
            ->Wait(writer
                       ->BatchPutRangesAsync(
                           {key}, {{{data.data() + offset, 512}}}, {{offset}})
                       .value())
            .value()
            .at(0);
    };
    auto exists = [&] {
        return reader->Wait(reader->BatchExistsAsync({key}).value())
            .value()
            .at(0);
    };
    auto remove = [&] {
        return writer->Wait(writer->BatchRemoveAsync({key}).value())
            .value()
            .at(0);
    };
    ASSERT_TRUE(remove());
    ASSERT_TRUE(write_half(512));
    ASSERT_TRUE(write_half(512));
    auto missing_half = exists();
    ASSERT_FALSE(missing_half);
    EXPECT_EQ(missing_half.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto partial =
        reader->BatchGetAsync({key}, {{{target.data(), target.size()}}});
    ASSERT_TRUE(partial);
    auto status = reader->Wait(*partial).value().at(0);
    ASSERT_FALSE(status);
    EXPECT_EQ(status.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto invalid_range =
        writer->BatchPutRangesAsync({key}, {{{data.data(), 512}}}, {{1024}});
    ASSERT_TRUE(invalid_range);
    auto invalid = writer->Wait(*invalid_range).value().at(0);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);

    // Deletion must discard the staged second half along with its coverage.
    ASSERT_TRUE(remove());
    ASSERT_TRUE(write_half(0));
    auto missing_after_delete = exists();
    ASSERT_FALSE(missing_after_delete);
    EXPECT_EQ(missing_after_delete.error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(writer->Shutdown());
    writer = ExternalStoreBackend::Open(lib, config, tenant).value();
    ASSERT_TRUE(writer->RegisterMemory(data.data(), data.size(), "*"));
    ASSERT_TRUE(write_half(512));
    EXPECT_EQ(exists().value(), 1024);
    auto full =
        reader->BatchGetAsync({key}, {{{target.data(), target.size()}}});
    ASSERT_TRUE(full);
    EXPECT_EQ(reader->Wait(*full).value().at(0).value(), 1024);
    EXPECT_EQ(data, target);
    ASSERT_TRUE(remove());
}
}  // namespace
}  // namespace mooncake
