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
static int32_t submit(void* instance, uint32_t op,
                      const mc_store_object* objects, size_t count,
                      void** task) {
    if ((op != MC_STORE_EXISTS && op != MC_STORE_REMOVE) || count != 3 ||
        objects[0].key.size != 3 || memcmp(objects[0].key.data, "a\0b", 3))
        return MC_STORE_INVALID;
    ++*(int*)instance;
    *task = instance;
    return MC_STORE_OK;
}
static int32_t wait_task(void* instance, void* task, mc_store_result* results,
                         size_t count) {
    if (task != instance || count != 3) return MC_STORE_INVALID;
    --*(int*)instance;
    results[0] = (mc_store_result){.status = MC_STORE_OK, .actual_size = 8192};
    results[1] =
        (mc_store_result){.status = MC_STORE_MISSING, .actual_size = 8192};
    results[2] =
        (mc_store_result){.status = MC_STORE_IO_ERROR, .actual_size = 8192};
    return MC_STORE_OK;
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
                                          .submit = submit,
                                          .wait = wait_task};
    static const mc_store_plugin incomplete = {.plugin_version = "test"};
    return getenv("MC_TEST_ABI_FAULT") ? &incomplete : &valid;
}
