#include "storage/external/external_store_plugin.h"
#include <stdlib.h>
#include <string.h>

static int32_t create(mc_store_string tenant, const char* config_path,
                      void** instance, char* error, size_t capacity) {
    if (tenant.size != 6 || memcmp(tenant.data, "tenant", 6) ||
        strcmp(config_path, "test"))
        return MC_STORE_INVALID;
    *instance = calloc(1, sizeof(int));
    return *instance ? MC_STORE_OK : MC_STORE_INTERNAL;
}
static int32_t reg(void* instance, void* addr, size_t size, uint32_t kind,
                   int32_t device) {
    return MC_STORE_OK;
}
static int32_t unreg(void* instance, void* addr) { return MC_STORE_OK; }
struct batch {
    size_t count;
    mc_store_result results[];
};
static int32_t submit_results(void* instance, const mc_store_result* results,
                              size_t count, void** task) {
    struct batch* batch = malloc(sizeof(*batch) + count * sizeof(*results));
    if (!batch) return MC_STORE_INTERNAL;
    batch->count = count;
    memcpy(batch->results, results, count * sizeof(*results));
    ++*(int*)instance;
    *task = batch;
    return MC_STORE_OK;
}
static int32_t submit_one(void* instance, uint64_t size, void** task) {
    mc_store_result result = {MC_STORE_OK, size};
    return submit_results(instance, &result, 1, task);
}
static int key_matches(mc_store_string key) {
    return key.size == 3 && !memcmp(key.data, "a\0b", 3);
}
static int32_t get(void* instance, const mc_store_get_request* requests,
                   size_t count, void** task) {
    if (count != 1 || !key_matches(requests[0].key) ||
        requests[0].target_count != 2 || requests[0].targets[0].capacity != 2 ||
        requests[0].targets[1].capacity != 4)
        return MC_STORE_INVALID;
    memcpy(requests[0].targets[0].dst, "ab", 2);
    memcpy(requests[0].targets[1].dst, "cd", 2);
    return submit_one(instance, 4, task);
}
static int32_t get_ranges(void* instance,
                          const mc_store_get_ranges_request* requests,
                          size_t count, void** task) {
    if (count != 1 || !key_matches(requests[0].key) ||
        requests[0].range_count != 1 ||
        requests[0].ranges[0].object_offset != 37 ||
        requests[0].ranges[0].length != 2)
        return MC_STORE_INVALID;
    memcpy(requests[0].ranges[0].dst, "ef", 2);
    return submit_one(instance, 2, task);
}
static int32_t put(void* instance, const mc_store_put_request* requests,
                   size_t count, void** task) {
    if (count != 1 || !key_matches(requests[0].key) ||
        requests[0].source_count != 2 || requests[0].sources[0].length != 2 ||
        requests[0].sources[1].length != 2 ||
        memcmp(requests[0].sources[0].src, "ab", 2) ||
        memcmp(requests[0].sources[1].src, "cd", 2))
        return MC_STORE_INVALID;
    return submit_one(instance, 0, task);
}
static int32_t put_ranges(void* instance,
                          const mc_store_put_ranges_request* requests,
                          size_t count, void** task) {
    if (count != 1 || !key_matches(requests[0].key) ||
        requests[0].range_count != 1 ||
        requests[0].ranges[0].object_offset != 4096 ||
        requests[0].ranges[0].length != 2 ||
        memcmp(requests[0].ranges[0].src, "cd", 2))
        return MC_STORE_INVALID;
    return submit_one(instance, 0, task);
}
static int32_t submit_keys(void* instance, const mc_store_string* keys,
                           size_t count, uint64_t hit_size, void** task) {
    if ((count != 3 && count != 4) || !key_matches(keys[0]))
        return MC_STORE_INVALID;
    const mc_store_result results[] = {{MC_STORE_OK, hit_size},
                                       {MC_STORE_MISSING, 8192},
                                       {MC_STORE_IO_ERROR, 8192},
                                       {MC_STORE_OK, 0}};
    return submit_results(instance, results, count, task);
}
static int32_t exists(void* instance, const mc_store_string* keys, size_t count,
                      void** task) {
    if (count == 1 && keys[0].size == sizeof("batch-missing") - 1 &&
        !memcmp(keys[0].data, "batch-missing", keys[0].size)) {
        ++*(int*)instance;
        *task = instance;
        return MC_STORE_OK;
    }
    return submit_keys(instance, keys, count, 8192, task);
}
static int32_t remove_keys(void* instance, const mc_store_string* keys,
                           size_t count, void** task) {
    return submit_keys(instance, keys, count, 0, task);
}
static int32_t wait_task(void* instance, void* task, mc_store_result* results,
                         size_t count) {
    --*(int*)instance;
    if (task == instance) return MC_STORE_MISSING;
    struct batch* batch = task;
    int32_t status = batch->count == count ? MC_STORE_OK : MC_STORE_INVALID;
    if (status == MC_STORE_OK)
        memcpy(results, batch->results, count * sizeof(*results));
    free(batch);
    return status;
}
static int32_t destroy(void* instance) {
    int pending = *(int*)instance;
    free(instance);
    return pending ? MC_STORE_INTERNAL : MC_STORE_OK;
}
const mc_store_plugin* mooncake_external_store_get_api(void) {
    static const mc_store_plugin valid = {.plugin_version = "test",
                                          .create = create,
                                          .destroy = destroy,
                                          .register_memory = reg,
                                          .unregister_memory = unreg,
                                          .get_async = get,
                                          .get_ranges_async = get_ranges,
                                          .put_async = put,
                                          .put_ranges_async = put_ranges,
                                          .exists_async = exists,
                                          .remove_async = remove_keys,
                                          .wait = wait_task};
    static const mc_store_plugin incomplete = {.plugin_version = "test"};
    return getenv("MC_TEST_ABI_FAULT") ? &incomplete : &valid;
}
