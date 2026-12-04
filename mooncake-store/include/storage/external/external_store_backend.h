#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "storage/external/external_store_plugin.h"
#include "types.h"

namespace mooncake {

/**
 * @brief Keyed storage accessed independently of Master replicas.
 *
 * Async submissions return a task handle on acceptance, not completion.
 * Consume each accepted handle once with Wait. Source and target memory must
 * remain valid until Wait returns.
 */
class ExternalStoreBackend final {
   public:
    using TaskHandle = void*;

    using ItemResult = tl::expected<size_t, ErrorCode>;
    using BatchResult = tl::expected<std::vector<ItemResult>, ErrorCode>;

    // Opens one external store plugin and binds it to the specified tenant.
    static tl::expected<std::shared_ptr<ExternalStoreBackend>, ErrorCode> Open(
        const std::string& plugin_path, const std::string& config_path,
        const TenantId& tenant);
    ~ExternalStoreBackend();

    /**
     * @brief Releases backend resources, including registered memory.
     * Call after client operations stop and all accepted tasks have been
     * consumed. Repeated shutdown is safe.
     * @return Success or a shutdown ErrorCode.
     */
    tl::expected<void, ErrorCode> Shutdown();

    /**
     * @brief Submits complete-object writes in slice order.
     * @param keys Object keys to write.
     * @param sources Source slices per key, in object-byte order.
     * Source memory stays valid and unchanged until Wait returns.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchPutAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources);

    /**
     * @brief Submits writes at the specified object-byte offsets.
     * @param keys Object keys to write.
     * @param sources Source slices per key; lifetimes follow BatchPutAsync.
     * @param target_offsets Object-byte offsets per source slice.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchPutRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources,
        const std::vector<std::vector<size_t>>& target_offsets);

    /**
     * @brief Submits object deletion independently of native replica leases.
     * @param keys Object keys to remove.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchRemoveAsync(
        const std::vector<ObjectKey>& keys);

    /**
     * @brief Submits object existence queries. A hit returns its logical size
     * (zero if unknown). A miss returns OBJECT_NOT_FOUND for that key.
     * @param keys Object keys to query.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchExistsAsync(
        const std::vector<ObjectKey>& keys);

    /**
     * @brief Submits complete-object reads. Wait returns the bytes read per
     * key.
     * @param keys Object keys to read.
     * @param targets Destination slices per key, in object-byte order. Sizes
     * are writable capacities.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchGetAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets);

    /**
     * @brief Submits exact byte-range reads into the corresponding slices.
     * Wait returns the total bytes read per key.
     * @param keys Object keys to read.
     * @param targets Destination slices per key; sizes are exact read lengths.
     * @param source_offsets Object-byte offsets matching each target slice.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchGetRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets,
        const std::vector<std::vector<size_t>>& source_offsets);

    /**
     * @brief Waits for completion and consumes the task handle. All task access
     * to memory and registrations ends before return, including on timeout.
     * @param task Handle consumed on entry, including if Wait throws.
     * @return A batch error, or one result per key in input order. A successful
     * item contains bytes read, the size of a query hit (zero if unknown), or
     * zero for a write or removal.
     */
    BatchResult Wait(TaskHandle task);

    /**
     * @brief Registers a transfer region. Unsupported memory is skipped.
     * @param addr Region start address.
     * @param length Region length in bytes.
     * @param location Memory location or topology hint.
     * @return Success if registered or skipped, otherwise an ErrorCode.
     */
    tl::expected<void, ErrorCode> RegisterMemory(void* addr, size_t length,
                                                 const std::string& location);

    /**
     * @brief Unregisters a region. Keep it alive until this call succeeds.
     * @param addr Start address supplied to RegisterMemory.
     * @return Success or an unregistration ErrorCode.
     */
    tl::expected<void, ErrorCode> UnregisterMemory(void* addr);

   private:
    ExternalStoreBackend() = default;
    struct Task;
    void* library_ = nullptr;
    const mc_store_plugin* api_ = nullptr;
    void* instance_ = nullptr;
    template <class SubmitBatch>
    tl::expected<TaskHandle, ErrorCode> Submit(size_t count,
                                               SubmitBatch submit_batch);
};

/**
 * @brief Owns an accepted backend task and waits on destruction if still
 * pending.
 */
class ExternalStoreTaskGuard {
   public:
    ExternalStoreTaskGuard() = default;

    /**
     * @brief Keeps the backend object alive until the task is consumed.
     * @param backend Backend that accepted the task.
     * @param task Handle consumed by Wait or destruction.
     */
    ExternalStoreTaskGuard(std::shared_ptr<ExternalStoreBackend> backend,
                           ExternalStoreBackend::TaskHandle task);
    ~ExternalStoreTaskGuard();

    ExternalStoreTaskGuard(const ExternalStoreTaskGuard&) = delete;
    ExternalStoreTaskGuard& operator=(const ExternalStoreTaskGuard&) = delete;
    ExternalStoreTaskGuard(ExternalStoreTaskGuard&& other) noexcept;
    ExternalStoreTaskGuard& operator=(ExternalStoreTaskGuard&& other);

    explicit operator bool() const { return task_.has_value(); }

    /**
     * @brief Waits for completion and consumes the task.
     * @return The backend completion, or an empty batch for an empty or
     * moved-from guard.
     */
    ExternalStoreBackend::BatchResult Wait();

   private:
    std::shared_ptr<ExternalStoreBackend> backend_;
    std::optional<ExternalStoreBackend::TaskHandle> task_;
};

}  // namespace mooncake
