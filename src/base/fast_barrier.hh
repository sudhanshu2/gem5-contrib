/*
 * Copyright (c) 2026 The Board of Trustees of the University of Illinois
 * All rights reserved
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met: redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer;
 * redistributions in binary form must reproduce the above copyright
 * notice, this list of conditions and the following disclaimer in the
 * documentation and/or other materials provided with the distribution;
 * neither the name of the copyright holders nor the names of its
 * contributors may be used to endorse or promote products derived from
 * this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

#ifndef __BASE_FAST_BARRIER_HH__
#define __BASE_FAST_BARRIER_HH__

#include <atomic>
#include <bit>
#include <cassert>
#include <cstdint>
#include <thread>
#include <vector>

#include "base/compiler.hh"

namespace gem5
{

/**
 * This is a dissemination barrier based on the following work:
 * Hensgen, Debra, Raphael Finkel, and Udi Manber. "Two algorithms for
 * barrier synchronization." International Journal of Parallel Programming.
 * 1988.
 */
class FastBarrier
{
  private:
    const uint32_t spinLimit = 1024;

    struct GEM5_CACHE_ALIGN ThreadState
    {
        std::vector<CacheAlignedData<std::atomic<uint32_t>>> episodeFlag;
        std::vector<std::atomic<uint32_t> *> partnerFlag;
        GEM5_CACHE_ALIGN uint32_t episode = 0;
    };

    uint32_t numThreads;
    uint32_t numRounds;
    std::vector<ThreadState> threadData;

  public:
    explicit FastBarrier(uint32_t num_threads)
        : numThreads(num_threads),
          numRounds(std::bit_width(num_threads - 1)),
          threadData(num_threads)
    {
        assert(numThreads > 1);
        for (uint32_t tid = 0; tid < numThreads; tid++) {
            threadData[tid].episodeFlag =
                std::vector<CacheAlignedData<std::atomic<uint32_t>>>(
                    numRounds);
        }
        for (uint32_t tid = 0; tid < numThreads; tid++) {
            for (uint32_t round = 0; round < numRounds; round++) {
                uint32_t partner = (tid + (1u << round)) % num_threads;
                threadData[tid].partnerFlag.push_back(
                    &threadData[partner].episodeFlag[round].data);
            }
        }
    }

    FastBarrier(const FastBarrier &) = delete;
    FastBarrier &operator=(const FastBarrier &) = delete;

    GEM5_NO_INLINE void
    wait(uint32_t tid)
    {
        assert(tid < numThreads);
        const uint32_t previous_episode = threadData[tid].episode;
        const uint32_t current_episode = previous_episode + 1;
        threadData[tid].episode = current_episode;
        for (uint32_t round = 0; round < numRounds; round++) {
            threadData[tid].partnerFlag[round]->store(
                current_episode, std::memory_order_release);
            uint32_t spin = 0;
            while (threadData[tid].episodeFlag[round].data.load(
                       std::memory_order_acquire) == previous_episode) {
                if (spin < spinLimit) {
                    cpuRelax();
                    spin++;
                } else {
                    std::this_thread::yield();
                }
            }
        }
    }
};

} // namespace gem5

#endif // __BASE_FAST_BARRIER_HH__
