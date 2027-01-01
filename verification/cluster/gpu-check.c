// Build with cc -O2 -o gpu-check gpu-check.c -ldl. Run only inside the job.
// The CUDA driver comes from Podman's CDI device. No CUDA toolkit is needed.
#include <dlfcn.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#define DRIVER(fn, ...)                                                        \
    int (*fn)(__VA_ARGS__) = dlsym(driver, #fn);                               \
    if (!fn) { fprintf(stderr, "%s\n", dlerror()); return 1; }

#define CHECK(call) do {                                                       \
    int status = (call);                                                       \
    if (status) {                                                              \
        const char *error = "unknown error";                                   \
        cuGetErrorString(status, &error);                                      \
        fprintf(stderr, "%s failed (%d): %s\n", #call, status, error);          \
        return 1;                                                              \
    }                                                                          \
} while (0)

// One block of 256 threads. Thread i writes i*i+7 to output[i].
static const char kernel[] =
    ".version 7.0\n.target sm_75\n.address_size 64\n"
    ".visible .entry squares(.param .u64 out) {\n"
    "  .reg .u32 i, value; .reg .u64 base, address;\n"
    "  ld.param.u64 base, [out];\n"
    "  mov.u32 i, %tid.x;\n"
    "  mad.lo.u32 value, i, i, 7;\n"
    "  mad.wide.u32 address, i, 4, base;\n"
    "  st.global.u32 [address], value;\n"
    "  ret;\n}\n";

int main(void) {
    void *driver = dlopen("libcuda.so.1", RTLD_NOW);
    if (!driver) {
        fprintf(stderr, "Cannot load the CUDA driver in the job: %s\n", dlerror());
        return 1;
    }
    DRIVER(cuGetErrorString, int, const char **)
    DRIVER(cuInit, unsigned)
    DRIVER(cuDeviceGetCount, int *)
    DRIVER(cuDeviceGet, int *, int)
    DRIVER(cuDeviceGetUuid, void *, int)
    DRIVER(cuDevicePrimaryCtxRetain, void **, int)
    DRIVER(cuCtxSetCurrent, void *)
    DRIVER(cuMemAlloc_v2, uint64_t *, size_t)
    DRIVER(cuModuleLoadData, void **, const void *)
    DRIVER(cuModuleGetFunction, void **, void *, const char *)
    DRIVER(cuLaunchKernel, void *, unsigned, unsigned, unsigned, unsigned,
           unsigned, unsigned, unsigned, void *, void **, void **)
    DRIVER(cuMemcpyDtoH_v2, void *, uint64_t, size_t)

    int count, device;
    unsigned char uuid[16];
    CHECK(cuInit(0));
    CHECK(cuDeviceGetCount(&count));
    if (count != 1) {
        fprintf(stderr, "CUDA reported %d devices, expected one\n", count);
        return 1;
    }
    CHECK(cuDeviceGet(&device, 0));
    CHECK(cuDeviceGetUuid(uuid, device));

    void *context, *module, *function;
    uint32_t output[256];
    uint64_t buffer;
    void *args[] = {&buffer};
    CHECK(cuDevicePrimaryCtxRetain(&context, device));
    CHECK(cuCtxSetCurrent(context));
    CHECK(cuMemAlloc_v2(&buffer, sizeof(output)));
    CHECK(cuModuleLoadData(&module, kernel));
    CHECK(cuModuleGetFunction(&function, module, "squares"));
    CHECK(cuLaunchKernel(function, 1, 1, 1, 256, 1, 1, 0, NULL, args, NULL));
    CHECK(cuMemcpyDtoH_v2(output, buffer, sizeof(output)));
    for (unsigned i = 0; i < 256; ++i) {
        if (output[i] != i*i + 7) {
            fprintf(stderr, "Wrong CUDA result for thread %u: %u\n", i, output[i]);
            return 1;
        }
    }
    // The test compares the collected UUID with the host, without logging it.
    printf("GPU-");
    for (int i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) putchar('-');
        printf("%02x", uuid[i]);
    }
    putchar('\n');
    return 0;
}
