#include <gtest/gtest.h>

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
    ExternalStoreBackend::TaskOutput output;
    auto statuses = guard.Wait(output);
    ASSERT_EQ(statuses.size(), 3);
    EXPECT_TRUE(statuses[0]);
    EXPECT_TRUE(statuses[1]);
    ASSERT_FALSE(statuses[2]);
    EXPECT_EQ(statuses[2].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(output.exists, (std::vector<uint8_t>{1, 0, 0}));
    EXPECT_EQ(output.object_sizes, (std::vector<size_t>{8192, 0, 0}));
    EXPECT_TRUE(output.actual_sizes.empty());
    EXPECT_TRUE(weak.expired());
}

TEST(ExternalStoreBackendTest, GuardCanWaitAfterClientDestruction) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    setenv("MC_EXTERNAL_STORE_PLUGIN", EXTERNAL_TEST_LIBRARY, 1);
    setenv("MC_EXTERNAL_STORE_OPTIONS", R"({"config_path":"test"})", 1);
    auto client =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                       master.master_address(), nullptr, {}, tenant.value());
    unsetenv("MC_EXTERNAL_STORE_OPTIONS");
    unsetenv("MC_EXTERNAL_STORE_PLUGIN");
    ASSERT_TRUE(client);
    auto guard = (*client)->BatchRemoveExternalAsync(
        {std::string("a\0b", 3), "missing", "failed"});
    ASSERT_TRUE(guard);
    std::weak_ptr<Client> weak = *client;
    client.reset();
    ASSERT_TRUE(weak.expired());

    ExternalStoreBackend::TaskOutput output;
    auto statuses = guard->Wait(output);
    ASSERT_EQ(statuses.size(), 3);
    EXPECT_TRUE(statuses[0]);
    ASSERT_FALSE(statuses[2]);
    EXPECT_EQ(statuses[2].error(), ErrorCode::TRANSFER_FAIL);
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
    alignas(512) std::array<char, 1024> host{};
    auto backend = ExternalStoreBackend::Open(lib, config, tenant).value();
    ASSERT_TRUE(backend->RegisterMemory(bytes.data(), bytes.size(), "*"));
    ASSERT_TRUE(backend->RegisterMemory(host.data(), host.size(), "*"));
    memset(bytes.data(), 'a', 512);
    memset(bytes.data() + 512, 'b', 512);
    ExternalStoreBackend::TaskOutput output;
    const std::string key("round\0trip", 10);
    auto put = backend->BatchPutAsync(
        {key, "invalid", "empty"},
        {{{bytes.data(), 512}, {nullptr, 0}, {bytes.data() + 512, 512}},
         {{nullptr, 512}},
         {{nullptr, 0}}});
    ASSERT_TRUE(put);
    auto writes = backend->Wait(*put, output);
    ASSERT_EQ(writes.size(), 3);
    ASSERT_TRUE(writes[0]);
    EXPECT_FALSE(writes[1]);
    EXPECT_FALSE(writes[2]);
    auto exists = backend->BatchExistsAsync({key, "missing"});
    ASSERT_TRUE(exists);
    auto queried = backend->Wait(*exists, output);
    ASSERT_EQ(queried.size(), 2);
    EXPECT_TRUE(queried[0]);
    EXPECT_TRUE(queried[1]);
    EXPECT_EQ(output.exists, (std::vector<uint8_t>{1, 0}));
    EXPECT_EQ(output.object_sizes, (std::vector<size_t>{1024, 0}));
    auto get = backend->BatchGetAsync({key}, {{{host.data(), host.size()}}});
    ASSERT_TRUE(get);
    ASSERT_TRUE(backend->Wait(*get, output).at(0));
    EXPECT_EQ(output.actual_sizes, (std::vector<size_t>{1024}));
    EXPECT_EQ(memcmp(bytes.data(), host.data(), host.size()), 0);
    auto ranged =
        backend->BatchPutRangesAsync({key}, {{{bytes.data(), 512}}}, {{512}});
    ASSERT_TRUE(ranged);
    ASSERT_TRUE(backend->Wait(*ranged, output).at(0));
    auto read = backend->BatchGetRangesAsync({key, key, key},
                                             {{{bytes.data() + 1536, 512}},
                                              {{bytes.data(), 512}},
                                              {{bytes.data() + 1024, 512}}},
                                             {{512}, {}, {0}});
    ASSERT_TRUE(read);
    auto ranges = backend->Wait(*read, output);
    ASSERT_EQ(ranges.size(), 3);
    ASSERT_TRUE(ranges[0]);
    ASSERT_FALSE(ranges[1]);
    EXPECT_EQ(ranges[1].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(ranges[2]);
    EXPECT_EQ(output.actual_sizes, (std::vector<size_t>{512, 0, 512}));
    EXPECT_EQ(memcmp(bytes.data(), bytes.data() + 1536, 512), 0);
    auto remove = backend->BatchRemoveAsync({key});
    ASSERT_TRUE(remove);
    ASSERT_TRUE(backend->Wait(*remove, output).at(0));
    exists = backend->BatchExistsAsync({key});
    ASSERT_TRUE(exists);
    ASSERT_TRUE(backend->Wait(*exists, output).at(0));
    EXPECT_EQ(output.exists, (std::vector<uint8_t>{0}));
    EXPECT_TRUE(backend->UnregisterMemory(bytes.data()));
    EXPECT_TRUE(backend->UnregisterMemory(host.data()));
}
}  // namespace
}  // namespace mooncake
