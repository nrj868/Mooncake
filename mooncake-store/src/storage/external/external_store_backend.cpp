#include "storage/external/external_store_backend.h"

#include <dlfcn.h>
#include <glog/logging.h>

#include <limits>
#include <type_traits>
#include <utility>

#include "device/accelerator_registry.h"

namespace mooncake {
namespace {

ErrorCode ToError(int32_t status) {
    switch (status) {
        case MC_STORE_OK:
            return ErrorCode::OK;
        case MC_STORE_MISSING:
            return ErrorCode::OBJECT_NOT_FOUND;
        case MC_STORE_INVALID:
            return ErrorCode::INVALID_PARAMS;
        case MC_STORE_BUFFER_TOO_SMALL:
            return ErrorCode::BUFFER_OVERFLOW;
        case MC_STORE_UNSUPPORTED:
            return ErrorCode::NOT_SUPPORTED;
        case MC_STORE_UNAVAILABLE:
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        case MC_STORE_INTERNAL:
            return ErrorCode::INTERNAL_ERROR;
        default:
            return ErrorCode::TRANSFER_FAIL;
    }
}

tl::expected<void, ErrorCode> Checked(int32_t status) {
    if (auto error = ToError(status); error != ErrorCode::OK)
        return tl::unexpected(error);
    return {};
}
mc_store_string View(const std::string& value) {
    return {value.data(), value.size()};
}

using KeyBatch = decltype(mc_store_plugin::exists_async);
int32_t SubmitKeys(void* instance, KeyBatch submit,
                   const std::vector<ObjectKey>& keys, void** task) {
    if (keys.empty()) return MC_STORE_OK;
    std::vector<mc_store_string> views;
    views.reserve(keys.size());
    for (const auto& key : keys) views.push_back(View(key));
    return submit(instance, views.data(), views.size(), task);
}

template <class Request, class MakeDescriptor>
int32_t SubmitBuffers(void* instance,
                      int32_t (*submit)(void*, const Request*, size_t, void**),
                      const std::vector<ObjectKey>& keys,
                      const std::vector<std::vector<Slice>>& groups,
                      const std::vector<std::vector<size_t>>* offsets,
                      MakeDescriptor make_descriptor, void** task) {
    if (groups.size() != keys.size() ||
        (offsets && offsets->size() != keys.size()))
        return MC_STORE_INVALID;
    if (keys.empty()) return MC_STORE_OK;

    using Descriptor =
        std::invoke_result_t<MakeDescriptor, const Slice&, size_t>;
    std::vector<Descriptor> descriptors;
    size_t count = 0;
    for (const auto& group : groups) count += group.size();
    descriptors.reserve(count);  // Requests borrow pointers into this array.
    std::vector<Request> requests;
    requests.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& group = groups[i];
        const auto start = descriptors.size();
        if (!offsets || (*offsets)[i].size() == group.size()) {
            for (size_t j = 0; j < group.size(); ++j)
                descriptors.push_back(
                    make_descriptor(group[j], offsets ? (*offsets)[i][j] : 0));
        }
        // An invalid range list is an empty descriptor for just this key.
        const auto length = descriptors.size() - start;
        const auto* first = length ? descriptors.data() + start : nullptr;
        requests.push_back({View(keys[i]), first, length});
    }
    return submit(instance, requests.data(), requests.size(), task);
}
}  // namespace

struct ExternalStoreBackend::Task {
    explicit Task(size_t count)
        : entries(count, mc_store_result{MC_STORE_INTERNAL, 0}) {}
    void* handle = nullptr;
    std::vector<mc_store_result> entries;
};

ExternalStoreBackend::~ExternalStoreBackend() { (void)Shutdown(); }

tl::expected<std::shared_ptr<ExternalStoreBackend>, ErrorCode>
ExternalStoreBackend::Open(const std::string& plugin_path,
                           const std::string& config_path,
                           const TenantId& tenant) {
    if (plugin_path.find('/') == std::string::npos ||
        plugin_path.find('\0') != std::string::npos || config_path.empty() ||
        config_path.find('\0') != std::string::npos) {
        LOG(ERROR) << "External store requires a plugin path and config_path";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto backend =
        std::shared_ptr<ExternalStoreBackend>(new ExternalStoreBackend);
    backend->library_ = dlopen(plugin_path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!backend->library_) {
        LOG(ERROR) << "Cannot load " << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto get_api = reinterpret_cast<decltype(&mooncake_external_store_get_api)>(
        dlsym(backend->library_, "mooncake_external_store_get_api"));
    if (!get_api) {
        LOG(ERROR) << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto* api = get_api();
    if (!api || !api->plugin_version || !api->create || !api->destroy ||
        !api->get_async || !api->get_ranges_async || !api->put_async ||
        !api->put_ranges_async || !api->exists_async || !api->remove_async ||
        !api->wait || !api->register_memory || !api->unregister_memory) {
        LOG(ERROR) << plugin_path << " has an incomplete external store API";
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    backend->api_ = api;
    char detail[512]{};
    const auto status =
        api->create(View(tenant.value()), config_path.c_str(),
                    &backend->instance_, detail, sizeof(detail));
    detail[sizeof(detail) - 1] = '\0';
    if (status != MC_STORE_OK || !backend->instance_) {
        LOG(ERROR) << "External store initialization failed: " << plugin_path
                   << " version=" << api->plugin_version << " status=" << status
                   << " " << detail;
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    }
    LOG(INFO) << "Initialized external store: " << plugin_path
              << " version=" << api->plugin_version;
    return backend;
}

tl::expected<void, ErrorCode> ExternalStoreBackend::Shutdown() {
    if (!library_) return {};
    const auto status = instance_ ? api_->destroy(instance_) : MC_STORE_OK;
    instance_ = nullptr;
    dlclose(library_);
    library_ = nullptr;
    api_ = nullptr;
    if (status != MC_STORE_OK)
        LOG(ERROR) << "External store shutdown failed: " << status;
    return Checked(status);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchExistsAsync(const std::vector<ObjectKey>& keys) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitKeys(instance_, api_->exists_async, keys, task);
    });
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchRemoveAsync(const std::vector<ObjectKey>& keys) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitKeys(instance_, api_->remove_async, keys, task);
    });
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchGetAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitBuffers(
            instance_, api_->get_async, keys, slices, nullptr,
            [](const Slice& s, size_t) {
                return mc_store_target{s.ptr, s.size};
            },
            task);
    });
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchPutAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitBuffers(
            instance_, api_->put_async, keys, sources, nullptr,
            [](const Slice& s, size_t) {
                return mc_store_source{s.ptr, s.size};
            },
            task);
    });
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchGetRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<size_t>>& offsets) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitBuffers(
            instance_, api_->get_ranges_async, keys, slices, &offsets,
            [](const Slice& s, size_t offset) {
                return mc_store_read_range{s.ptr, offset, s.size};
            },
            task);
    });
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchPutRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources,
    const std::vector<std::vector<size_t>>& target_offsets) {
    return Submit(keys.size(), [&](void** task) {
        return SubmitBuffers(
            instance_, api_->put_ranges_async, keys, sources, &target_offsets,
            [](const Slice& s, size_t offset) {
                return mc_store_write_range{s.ptr, offset, s.size};
            },
            task);
    });
}

tl::expected<void, ErrorCode> ExternalStoreBackend::RegisterMemory(
    void* addr, size_t size, const std::string& /*location*/) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    device::PointerInfo info;
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    auto device = runtime.FindDeviceForPointer(addr, &info);
    return Checked(api_->register_memory(
        instance_, addr, size, device ? MC_STORE_DEVICE : MC_STORE_HOST,
        info.device_id));
}

tl::expected<void, ErrorCode> ExternalStoreBackend::UnregisterMemory(
    void* addr) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    return Checked(api_->unregister_memory(instance_, addr));
}

template <class SubmitBatch>
tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::Submit(size_t count, SubmitBatch submit_batch) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto task = std::make_unique<Task>(count);
    const auto status = submit_batch(&task->handle);
    if (status != MC_STORE_OK || (count && !task->handle))
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    return task.release();
}

ExternalStoreBackend::BatchResult ExternalStoreBackend::Wait(
    TaskHandle handle) {
    std::unique_ptr<Task> task(static_cast<Task*>(handle));
    if (task->handle) {
        const auto status =
            api_->wait(instance_, task->handle, task->entries.data(),
                       task->entries.size());
        if (status != MC_STORE_OK) return tl::unexpected(ToError(status));
    }
    std::vector<ItemResult> results;
    results.reserve(task->entries.size());
    for (const auto& entry : task->entries) {
        if (entry.status != MC_STORE_OK)
            results.emplace_back(tl::unexpected(ToError(entry.status)));
        else if (entry.actual_size > std::numeric_limits<size_t>::max())
            results.emplace_back(tl::unexpected(ErrorCode::INTERNAL_ERROR));
        else
            results.emplace_back(static_cast<size_t>(entry.actual_size));
    }
    return results;
}
}  // namespace mooncake
