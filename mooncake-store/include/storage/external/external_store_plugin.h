// Public Mooncake external store plugin ABI. C99, same process and
// architecture.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Every plugin implements all six batch operations.
enum {
    MC_STORE_EXISTS = 0,
    MC_STORE_GET,
    MC_STORE_GET_RANGES,
    MC_STORE_PUT,
    MC_STORE_PUT_RANGES,
    MC_STORE_REMOVE
};
enum {
    MC_STORE_OK = 0,
    MC_STORE_MISSING,
    MC_STORE_INVALID,
    MC_STORE_UNSUPPORTED,
    MC_STORE_UNAVAILABLE,
    MC_STORE_INTERNAL,
    MC_STORE_IO_ERROR
};
enum { MC_STORE_HOST = 0, MC_STORE_DEVICE = 1 };

typedef struct {
    const char* data;
    size_t size;
} mc_store_string;
typedef struct {
    void* data;
    size_t size;             // Get capacity or exact range length.
    uint64_t object_offset;  // Used only for range operations.
} mc_store_slice;
typedef struct {
    mc_store_string key;
    // Read/write requests without slices return MC_STORE_INVALID for this key.
    const mc_store_slice* slices;
    size_t slice_count;
} mc_store_object;
typedef struct {
    int32_t status;  // EXISTS returns OK for present, MISSING for absent.
    // EXISTS hit: logical object size (0 if unknown). GET/GET_RANGES: bytes
    // read.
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
    int32_t (*submit)(void* instance, uint32_t op,
                      const mc_store_object* objects, size_t count,
                      void** task);
    int32_t (*wait)(void* instance, void* task, mc_store_result* results,
                    size_t count);
} mc_store_plugin;

// This symbol has a fixed table layout. Incompatible ABIs use a new symbol.
const mc_store_plugin* mooncake_external_store_get_api(void);
#ifdef __cplusplus
}
#endif
