/******************************************************************************
* Copyright (c) 2016, Connor Manning (connor@hobu.co)
*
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
namespace heuristics
{

// After this many points (per thread), we'll clip - which involves reference-
// decrementing the chunks that haven't been used in the past two sleepCount
// windows, which will trigger their serialization.
const uint64_t sleepCount(65536 * 32);

// How many unreferenced chunks to keep alive in our chunk cache, if neither
// the point count nor the available memory is known.
const uint64_t cacheSize(64);

// Otherwise the default cache size is set to hold every chunk, so none are
// evicted and reloaded, capped at a specified fraction of physical memory.
//
// From limited testing on two point clouds (62.5M points in 1,450 chunks
// and 537M points in 12,203 chunks), average is about 44,000 points per
// chunk.  Using 30,000 instead conservatively sizes the cache to about
// 1.5 times the expected chunk count, leaving a margin for denser clouds. The
// same clouds used about 11 MB of memory per chunk.
const uint64_t pointsPerCachedChunk(30000);
const uint64_t bytesPerCachedChunk(11 * 1024 * 1024);
const double cacheMemoryFraction(0.5);

// When building, we are given a total thread count.  Because serialization is
// more expensive than actually doing tree work, we'll allocate more threads to
// the "clip" task than to the "work" task.  This parameter tunes the ratio of
// work threads to clip threads.
const float defaultWorkToClipRatio(0.33f);

// Max number of nodes to store in a single hierarchy file.
const uint64_t maxHierarchyNodesPerFile(32768);

} // namespace heuristics
} // namespace entwine

