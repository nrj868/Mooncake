// Public Mooncake external store plugin ABI. C99, same process and
// architecture.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

enum {
    MC_STORE_OK = 0,
    MC_STORE_MISSING,
    MC_STORE_INVALID,
    MC_STORE_UNSUPPORTED,
    MC_STORE_UNAVAILABLE,
    MC_STORE_INTERNAL,
    MC_STORE_IO_ERROR,
    MC_STORE_BUFFER_TOO_SMALL
};
enum { MC_STORE_HOST = 0, MC_STORE_DEVICE = 1 };

typedef struct {
    const char* data;
    size_t size;
} mc_store_string;
typedef struct {
    void* dst;
    size_t capacity;
} mc_store_target;
typedef struct {
    mc_store_string key;
    const mc_store_target* targets;
    size_t target_count;
} mc_store_get_request;

typedef struct {
    const void* src;
    size_t length;
} mc_store_source;
typedef struct {
    mc_store_string key;
    const mc_store_source* sources;
    size_t source_count;
} mc_store_put_request;

typedef struct {
    void* dst;
    uint64_t object_offset;
    size_t length;
} mc_store_read_range;
typedef struct {
    mc_store_string key;
    const mc_store_read_range* ranges;
    size_t range_count;
} mc_store_get_ranges_request;

typedef struct {
    const void* src;
    uint64_t object_offset;
    size_t length;
} mc_store_write_range;
typedef struct {
    mc_store_string key;
    const mc_store_write_range* ranges;
    size_t range_count;
} mc_store_put_ranges_request;

typedef struct {
    int32_t status;
    // Successful exists: logical size (zero if unknown). Successful reads:
    // bytes actually read. Zero for other operations and failed items.
    uint64_t actual_size;
} mc_store_result;

// Tables and version strings live until dlclose. All callbacks must contain
// exceptions. Successful create/submit transfer one non-null handle. On error
// they retain no handles, descriptors, or payloads. plugin_version is a
// NUL-terminated string. create may write a NUL-terminated diagnostic to error.
// config_path is NUL-terminated. Inputs are borrowed for the call.
// Calls on an instance can be concurrent. The caller keeps payloads and their
// registrations valid until wait returns. wait consumes the task on every
// outcome, after all access has ended, even on timeout. On success it fills
// exactly one result per input object, in order. A global wait error applies
// to every object. The host calls destroy after all other calls have returned
// and all accepted tasks have been consumed. It releases the instance and its
// remaining registrations.
typedef struct {
    const char* plugin_version;
    int32_t (*create)(mc_store_string tenant, const char* config_path,
                      void** instance, char* error, size_t error_capacity);
    int32_t (*destroy)(void* instance);
    int32_t (*register_memory)(void* instance, void* addr, size_t size,
                               uint32_t kind, int32_t device_id);
    int32_t (*unregister_memory)(void* instance, void* addr);
    // Every plugin provides all six batch operations. An empty descriptor
    // list for a read/write object reports MC_STORE_INVALID for that item.
    // Read the complete object into successive targets, leaving spare capacity
    // untouched. Insufficient capacity reports MC_STORE_BUFFER_TOO_SMALL for
    // that object.
    int32_t (*get_async)(void* instance, const mc_store_get_request* requests,
                         size_t count, void** out_task);
    // Each range reads exactly length bytes starting at object_offset.
    int32_t (*get_ranges_async)(void* instance,
                                const mc_store_get_ranges_request* requests,
                                size_t count, void** out_task);
    // Concatenate sources in order to write a complete object.
    int32_t (*put_async)(void* instance, const mc_store_put_request* requests,
                         size_t count, void** out_task);
    // Write these ranges. The provider determines when the object is complete.
    int32_t (*put_ranges_async)(void* instance,
                                const mc_store_put_ranges_request* requests,
                                size_t count, void** out_task);
    // OK denotes a completely readable object. Absent or incomplete objects
    // return MC_STORE_MISSING.
    int32_t (*exists_async)(void* instance, const mc_store_string* keys,
                            size_t count, void** out_task);
    int32_t (*remove_async)(void* instance, const mc_store_string* keys,
                            size_t count, void** out_task);
    int32_t (*wait)(void* instance, void* task, mc_store_result* results,
                    size_t count);
} mc_store_plugin;

// This symbol has a fixed table layout. Incompatible ABIs use a new symbol.
const mc_store_plugin* mooncake_external_store_get_api(void);
#ifdef __cplusplus
}
#endif
