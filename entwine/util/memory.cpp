/******************************************************************************
* Entwine -- Point cloud indexing
*
* Entwine is available under the terms of the LGPL2 license. See COPYING
* for specific license text and more information.
*
******************************************************************************/

#include <entwine/util/memory.hpp>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <unistd.h>
#include <algorithm>
#include <fstream>
#include <string>
#endif

namespace entwine
{

namespace
{
#ifndef _WIN32
// Return 0 if file is missing or has no value
uint64_t readLimit(const char* path)
{
    std::ifstream file(path);
    std::string value;
    if (!(file >> value)) return 0;
    try { return std::stoull(value); }
    catch (...) { return 0; }
}
#endif
}

uint64_t getPhysicalMemory()
{
#ifdef _WIN32
    MEMORYSTATUSEX status;
    status.dwLength = sizeof(status);
    if (!GlobalMemoryStatusEx(&status)) return 0;
    return status.ullTotalPhys;
#else
    const long pages = sysconf(_SC_PHYS_PAGES);
    const long pageSize = sysconf(_SC_PAGE_SIZE);
    uint64_t memory = (pages > 0 && pageSize > 0)
        ? uint64_t(pages) * uint64_t(pageSize)
        : 0;

    // Containers should see host's memory, but override if there's a cgroup limit.
    for (const char* path : {
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes" })
    {
        const uint64_t limit = readLimit(path);
        if (limit) memory = memory ? std::min(memory, limit) : limit;
    }

    return memory;
#endif
}

} // namespace entwine
