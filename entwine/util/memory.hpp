/******************************************************************************
* Entwine -- Point cloud indexing
*
* Entwine is available under the terms of the LGPL2 license. See COPYING
* for specific license text and more information.
*
******************************************************************************/

#pragma once

#include <cstdint>

namespace entwine
{

// Physical memory available, in bytes. On Linux, includes cgroup limits from
// containers, if any. Returns 0 if unknown.
uint64_t getPhysicalMemory();

} // namespace entwine
