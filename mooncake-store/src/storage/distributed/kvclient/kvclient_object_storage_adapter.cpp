#include "storage/distributed/kvclient/kvclient_object_storage_adapter.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "device/accelerator_registry.h"
#include "storage/distributed/kvclient/kvclient_adapter_factory.h"

namespace mooncake {
namespace {

template <typename T>
std::vector<tl::expected<T, ErrorCode>> Errors(size_t count, ErrorCode error) {
    std::vector<tl::expected<T, ErrorCode>> results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

}  // namespace

KvClientObjectStorageAdapter::KvClientObjectStorageAdapter(
    KvClientAdapterConfig config)
    : config_(std::move(config)) {}

KvClientObjectStorageAdapter::KvClientObjectStorageAdapter(
    KvClientAdapterConfig config, std::unique_ptr<kv::KvClient> client)
    : config_(std::move(config)), kv_client_(std::move(client)) {}

KvClientObjectStorageAdapter::~KvClientObjectStorageAdapter() {
    if (!kv_client_) return;
    std::vector<Region> regions;
    {
        std::lock_guard lock(regions_mutex_);
        regions = std::move(regions_);
    }
    std::vector<kv::MRHandle> handles;
    handles.reserve(regions.size());
    for (const auto& region : regions) handles.push_back(region.handle);
    if (!handles.empty()) {
        const auto status = kv_client_->UnregisterRegions(handles);
        if (!status.ok()) {
            LOG(WARNING) << "KVClient region unregister failed, handles="
                         << handles.size() << ", error=" << status.message;
        }
    }
    kv_client_->Shutdown();
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::Init() {
    if (initialized_) return {};
    if (!config_.Validate())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    // Injected client (test seam): only the adapter config is validated.
    if (kv_client_) {
        initialized_ = true;
        return {};
    }

    auto client = kv::CreateKvClient();
    if (!client) return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);

    kv::KvClientConfig cfg;
    // The adapter needs the generic resolver so logical keys are hashed
    // verbatim, and the batch protocol so single-key requests carry per-entry
    // results.
    if (!kv::KvClientConfig::LoadFromFile(config_.config_path, cfg).ok() ||
        cfg.keyResolution.engine != kv::InferenceEngine::GENERIC ||
        !cfg.useBatchIoForSingleKey) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Init is not idempotent; the local client is only committed to the member
    // after this succeeds, so a retry starts from a fresh client.
    if (!client->Init(cfg).ok())
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);

    kv_client_ = std::move(client);
    initialized_ = true;
    LOG(INFO) << "KVClient adapter initialized";
    return {};
}

ErrorCode KvClientObjectStorageAdapter::ToErrorCode(const kv::Status& status) {
    using kv::StatusCode;
    switch (status.code) {
        case StatusCode::TIMEOUT:
        case StatusCode::CQE_IO_TIMEOUT:
            return ErrorCode::RPC_TIMEOUT;

        // The SDK's own "refresh the view and retry" set. NOT_FOUND is a route
        // error, not a missing object: mapping it to OBJECT_NOT_FOUND would
        // make the read path evict a live DFS replica.
        case StatusCode::NOT_FOUND:
        case StatusCode::NOT_INITIALIZED:
        case StatusCode::CONNECTION_ERROR:
        case StatusCode::BUFFER_NOT_REGISTERED:
        case StatusCode::RESOURCE_BUSY:
        case StatusCode::CQE_RESOURCE_BUSY:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;

        // The only code that means the device ran out of room for a new key.
        case StatusCode::CQE_OUT_OF_CREATE_SIZE:
            return ErrorCode::NO_AVAILABLE_HANDLE;

        case StatusCode::CQE_WRITE_FAULT:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;

        case StatusCode::CQE_UNRECOVERED_READ_ERROR:
            return ErrorCode::FILE_READ_FAIL;

        // A failed delete or a retryable store/load entry error.
        case StatusCode::ENTRY_DELETE_FAILED:
        case StatusCode::ENTRY_RETRY_ADVISED:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;

        case StatusCode::ENTRY_NO_RETRY_ADVISED:
            return ErrorCode::INTERNAL_ERROR;

        case StatusCode::ENTRY_KEY_NOT_FOUND:
        case StatusCode::ENTRY_DATA_NOT_EXIST:
        case StatusCode::CQE_KEY_NOT_EXIST:
            return ErrorCode::OBJECT_NOT_FOUND;

        case StatusCode::INVALID_ARGUMENT:
            return ErrorCode::INVALID_PARAMS;

        // Protocol anomalies and the SDK's unknown-result fallbacks: none are
        // retryable, so none may look like a service outage.
        case StatusCode::IO_ERROR:
        case StatusCode::INTERNAL_ERROR:
        case StatusCode::UNSUPPORTED:
        case StatusCode::BUFFER_NOT_SUPPORTED:
        case StatusCode::CQE_INTERNAL_ERROR:
        case StatusCode::CQE_INVALID_COMMAND_OPCODE:
        case StatusCode::CQE_INVALID_FIELD_IN_COMMAND:
        case StatusCode::CQE_CHECK_RESULT_BUFFER:
        // The device may refuse an overwrite and upsert behaviour is
        // unconfirmed, so a store that may not have landed must fail loudly.
        case StatusCode::CQE_KEY_ALREADY_EXISTED:
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

KvClientObjectStorageAdapter::Completion
KvClientObjectStorageAdapter::waitForCompletion(kv::TaskId task_id,
                                                size_t entry_count) {
    kv::TaskResult result;
    const auto wait_status = kv_client_->Wait(task_id, 0, result);
    const auto code = wait_status.ok() ? result.status.code : wait_status.code;
    const kv::Status& task_status =
        wait_status.ok() ? result.status : wait_status;

    Completion completion;
    if (code == kv::StatusCode::OK || code == kv::StatusCode::PARTIAL_FAILED) {
        if (result.entryStatus.size() != entry_count) {
            completion.entryStatus.assign(
                entry_count, kv::Status::Error(kv::StatusCode::INTERNAL_ERROR,
                                               "entry count mismatch"));
            return completion;
        }
        completion.entryStatus = std::move(result.entryStatus);
        return completion;
    }

    // Wait consumes the task even on timeout, so no task-level error is
    // retryable here; report it for every entry.
    completion.entryStatus.assign(entry_count, task_status);
    return completion;
}

tl::expected<kv::MRHandle, ErrorCode> KvClientObjectStorageAdapter::FindHandle(
    void* ptr, size_t size) const {
    const auto addr = reinterpret_cast<uintptr_t>(ptr);
    std::lock_guard lock(regions_mutex_);
    for (const auto& region : regions_) {
        const auto offset = addr - region.base;
        if (offset <= region.size && size <= region.size - offset) {
            return region.handle;
        }
    }
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::RegisterMemory(
    void* ptr, size_t size, bool permanent) {
    if (!initialized_ || !kv_client_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (ptr == nullptr || size == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (device::GetAcceleratorRegistry()
            .RuntimeAccelerators()
            .FindDeviceForPointer(ptr) != nullptr) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto addr = reinterpret_cast<uintptr_t>(ptr);
    std::vector<kv::MemoryRegion> regions{
        {kv::MemoryType::HOST, reinterpret_cast<uint64_t>(ptr), size, -1, -1}};
    std::vector<kv::RegisteredMemory> registered;
    const auto status = kv_client_->RegisterRegions(regions, registered);
    // An empty view returns OK with zero registrations, so the count and the
    // handle must both be checked.
    if (!status.ok() || registered.size() != 1 ||
        registered[0].handle == kv::kInvalidMRHandle) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    std::lock_guard lock(regions_mutex_);
    regions_.push_back({addr, size, registered[0].handle, permanent});
    return {};
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::UnregisterMemory(
    void* ptr) {
    if (!kv_client_ || ptr == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    kv::MRHandle handle = kv::kInvalidMRHandle;
    {
        std::lock_guard lock(regions_mutex_);
        auto it = std::find_if(
            regions_.begin(), regions_.end(), [ptr](const Region& region) {
                return !region.permanent &&
                       region.base == reinterpret_cast<uintptr_t>(ptr);
            });
        if (it == regions_.end()) return {};
        handle = it->handle;
    }
    const auto status = kv_client_->UnregisterRegions({handle});
    if (!status.ok()) {
        // The region stays recorded so a retry can still reach the handle; the
        // caller must not free or remap the buffer while the SDK maps it.
        LOG(ERROR) << "KVClient region unregister failed, ptr=" << ptr
                   << ", error=" << status.message;
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    std::lock_guard lock(regions_mutex_);
    auto it = std::find_if(
        regions_.begin(), regions_.end(),
        [handle](const Region& region) { return region.handle == handle; });
    if (it != regions_.end()) regions_.erase(it);
    return {};
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::Delete(
    const std::string& key) {
    std::array<std::string, 1> keys{key};
    auto results = DeleteBatch(keys);
    return results.empty() ? tl::make_unexpected(ErrorCode::INVALID_PARAMS)
                           : std::move(results.front());
}

ObjectStorageIoResults KvClientObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> keys) {
    if (!initialized_ || !kv_client_) {
        return Errors<void>(keys.size(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (keys.empty()) return {};

    std::vector<kv::CacheKey> cache_keys;
    cache_keys.reserve(keys.size());
    for (const auto& key : keys) {
        if (key.empty())
            return Errors<void>(keys.size(), ErrorCode::INVALID_PARAMS);
        cache_keys.push_back(kv::CacheKey::FromString(key));
    }

    kv::TaskId task_id = kv::kInvalidTaskId;
    const auto submit = kv_client_->DeleteAsync(cache_keys, task_id);
    if (!submit.ok()) return Errors<void>(keys.size(), ToErrorCode(submit));

    const auto completion = waitForCompletion(task_id, cache_keys.size());
    ObjectStorageIoResults results(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& status = completion.entryStatus[i];
        // Deleting an absent key is success; "not exist" is the end state the
        // caller asked for.
        results[i] =
            (status.ok() || status.code == kv::StatusCode::CQE_KEY_NOT_EXIST)
                ? tl::expected<void, ErrorCode>{}
                : tl::make_unexpected(ToErrorCode(status));
    }
    return results;
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::Put(
    const std::string& logical_key, std::span<const char> data) {
    iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(logical_key, &iov, 1);
}

tl::expected<void, ErrorCode> KvClientObjectStorageAdapter::PutV(
    const std::string& logical_key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{logical_key, iov, iovcnt}});
    return results.empty() ? tl::make_unexpected(ErrorCode::INVALID_PARAMS)
                           : std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>>
KvClientObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results(requests.size());
    if (!initialized_ || !kv_client_) {
        for (auto& result : results) {
            result = tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return results;
    }

    const auto to_error = [](const kv::Status& status) {
        switch (status.code) {
            case kv::StatusCode::CQE_WRITE_FAULT:
            case kv::StatusCode::ENTRY_KEY_NOT_FOUND:
            case kv::StatusCode::ENTRY_DATA_NOT_EXIST:
                return ErrorCode::FILE_WRITE_FAIL;
            default:
                return ToErrorCode(status);
        }
    };

    std::set<std::string> seen;
    std::vector<kv::KVBuffer> entries;
    std::vector<size_t> indices;
    entries.reserve(requests.size());
    indices.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        if (requests[i].logical_key.empty() || requests[i].iov == nullptr ||
            requests[i].iovcnt <= 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        const std::string& logical_key = requests[i].logical_key;
        if (seen.find(logical_key) != seen.end()) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        // The SDK reads one contiguous range per entry, so every segment must
        // physically follow the previous one; the running total doubles as that
        // offset. Address arithmetic uses integers because comparing pointers
        // from different allocations is undefined.
        const auto base =
            reinterpret_cast<uintptr_t>(requests[i].iov[0].iov_base);
        size_t total = 0;
        bool valid = true;
        for (int j = 0; j < requests[i].iovcnt; ++j) {
            const auto& segment = requests[i].iov[j];
            if (segment.iov_base == nullptr || segment.iov_len == 0 ||
                segment.iov_len > std::numeric_limits<size_t>::max() - total) {
                valid = false;
                break;
            }
            if (reinterpret_cast<uintptr_t>(segment.iov_base) != base + total) {
                valid = false;
                break;
            }
            total += segment.iov_len;
        }
        if (!valid || total == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        auto handle = FindHandle(requests[i].iov[0].iov_base, total);
        if (!handle) {
            results[i] = tl::make_unexpected(handle.error());
            continue;
        }
        seen.insert(logical_key);

        kv::KVBuffer entry;
        entry.key = kv::CacheKey::FromString(logical_key);
        entry.buffer.region = {
            kv::MemoryType::HOST,
            reinterpret_cast<uint64_t>(requests[i].iov[0].iov_base), total, -1,
            -1};
        entry.buffer.handle = *handle;
        entry.offset = 0;
        entry.mrKey = std::nullopt;
        entries.push_back(std::move(entry));
        indices.push_back(i);
    }

    if (!entries.empty()) {
        kv::TaskId task_id = kv::kInvalidTaskId;
        const auto submit = kv_client_->StoreAsync(entries, task_id);
        if (!submit.ok()) {
            for (size_t index : indices) {
                results[index] = tl::make_unexpected(to_error(submit));
            }
        } else {
            const auto completion = waitForCompletion(task_id, entries.size());
            for (size_t j = 0; j < entries.size(); ++j) {
                const auto& status = completion.entryStatus[j];
                results[indices[j]] =
                    status.ok() ? tl::expected<void, ErrorCode>{}
                                : tl::make_unexpected(to_error(status));
            }
        }
    }
    return results;
}

tl::expected<size_t, ErrorCode> KvClientObjectStorageAdapter::Get(
    const std::string& logical_key, void* buf, size_t len) {
    auto results = GetBatch({{logical_key, buf, len}});
    return results.empty() ? tl::make_unexpected(ErrorCode::INVALID_PARAMS)
                           : std::move(results.front());
}

std::vector<tl::expected<size_t, ErrorCode>>
KvClientObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    std::vector<tl::expected<size_t, ErrorCode>> results(requests.size());
    if (!initialized_ || !kv_client_) {
        for (auto& result : results) {
            result = tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return results;
    }

    std::vector<kv::KVBuffer> entries;
    std::vector<size_t> indices;
    entries.reserve(requests.size());
    indices.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        if (requests[i].logical_key.empty() || requests[i].buffer == nullptr ||
            requests[i].size == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        auto handle = FindHandle(requests[i].buffer, requests[i].size);
        if (!handle) {
            results[i] = tl::make_unexpected(handle.error());
            continue;
        }

        kv::KVBuffer entry;
        entry.key = kv::CacheKey::FromString(requests[i].logical_key);
        entry.buffer.region = {kv::MemoryType::HOST,
                               reinterpret_cast<uint64_t>(requests[i].buffer),
                               requests[i].size, -1, -1};
        entry.buffer.handle = *handle;
        entry.offset = 0;
        entry.mrKey = std::nullopt;
        entries.push_back(std::move(entry));
        indices.push_back(i);
    }

    if (!entries.empty()) {
        kv::TaskId task_id = kv::kInvalidTaskId;
        const auto submit = kv_client_->LoadAsync(entries, task_id);
        if (!submit.ok()) {
            for (size_t index : indices) {
                results[index] = tl::make_unexpected(ToErrorCode(submit));
            }
        } else {
            const auto completion = waitForCompletion(task_id, entries.size());
            for (size_t j = 0; j < entries.size(); ++j) {
                const auto& status = completion.entryStatus[j];
                const size_t index = indices[j];
                // The SDK exposes no transferred byte count, so a truncated
                // read is left to checksum verification above.
                results[index] =
                    status.ok()
                        ? tl::expected<size_t, ErrorCode>{requests[index].size}
                        : tl::make_unexpected(ToErrorCode(status));
            }
        }
    }
    return results;
}

tl::expected<bool, ErrorCode> KvClientObjectStorageAdapter::Exists(
    const std::string& logical_key) {
    if (!initialized_ || !kv_client_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (logical_key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<kv::CacheKey> keys{kv::CacheKey::FromString(logical_key)};
    kv::TaskId task_id = kv::kInvalidTaskId;
    const auto submit = kv_client_->QueryAsync(keys, task_id);
    if (!submit.ok()) return tl::make_unexpected(ToErrorCode(submit));

    // A missing key leaves the task PARTIAL_FAILED, which still carries a
    // trustworthy per-entry result, so it must not be treated as a failure.
    const auto completion = waitForCompletion(task_id, keys.size());
    // Both outcomes are reported as Error statuses, so ok() cannot tell a hit
    // from a miss; branch on the code instead.
    switch (completion.entryStatus[0].code) {
        case kv::StatusCode::ENTRY_KEY_EXIST:
            return true;
        case kv::StatusCode::ENTRY_KEY_NOT_EXIST:
            return false;
        default:
            return tl::make_unexpected(ToErrorCode(completion.entryStatus[0]));
    }
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
KvClientObjectStorageAdapter::ListKeys() {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

tl::expected<std::unique_ptr<ObjectStorageAdapter>, ErrorCode>
CreateKvClientObjectStorageAdapter() {
    auto config = KvClientAdapterConfig::FromEnvironment();
    if (!config) return tl::make_unexpected(config.error());
    return std::make_unique<KvClientObjectStorageAdapter>(*config);
}

}  // namespace mooncake
