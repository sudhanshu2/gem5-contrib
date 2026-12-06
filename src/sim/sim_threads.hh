/*
 * Copyright (c) 2026 Google LLC
 * All rights reserved.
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

#ifndef __SIM_SIM_THREADS_HH__
#define __SIM_SIM_THREADS_HH__

#include <atomic>
#include <barrier>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#include "base/compiler.hh"
#include "base/fast_barrier.hh"
#include "sim/eventq.hh"
#include "sim/global_event.hh"

namespace gem5
{

Event *doSimLoop(EventQueue *eventq);

/**
 * Coordinates simulation execution across M main event queues using a pool of
 * N <= M host worker threads (the calling thread as worker 0 plus N - 1
 * subordinate worker threads).
 *
 * When N == M (the default when Root.num_threads is 0 or >= M), worker w
 * statically services mainEventQueue[w] in every phase, preserving the fixed
 * thread-to-queue affinity required by KVM CPUs and host cache locality.
 * When N < M, workers dynamically self-schedule queues from [0, M) off the
 * shared atomic index nextQueue in each phase. In both modes, all workers
 * synchronize at phaseBarrier whenever the queues reach a global event
 * (quantum sync, stat dump, debug break, or simulation loop exit), and
 * finishPhase() dispatches the global event once on mainEventQueue[0].
 */
class SimulatorThreads
{
  public:
    SimulatorThreads(const SimulatorThreads &) = delete;
    SimulatorThreads &operator=(SimulatorThreads &) = delete;

    GEM5_NO_INLINE SimulatorThreads();
    GEM5_NO_INLINE ~SimulatorThreads();

    GEM5_NO_INLINE Event *runUntilLocalExit();
    GEM5_NO_INLINE void terminateThreads();

  protected:
    struct FinishPhase
    {
        SimulatorThreads *simThreads;
        void
        operator()() const noexcept
        {
            simThreads->finishPhase();
        }
    };

    GEM5_NO_INLINE uint32_t selectNumThreads();
    GEM5_NO_INLINE void runPhases(uint32_t worker_id);
    GEM5_NO_INLINE void finishPhase() noexcept;
    GEM5_NO_INLINE void thread_main(uint32_t worker_id);
    GEM5_NO_INLINE void serviceEventQueue(uint32_t eventq_idx);
    GEM5_NO_INLINE void descheduleSimQuantum();

    GEM5_CACHE_ALIGN uint32_t numThreads;
    bool phaseExit;
    std::vector<CacheAlignedData<Event *>> phaseEvents;
    std::unique_ptr<GlobalFastSyncEvent> simQuantumEvent;
    GEM5_CACHE_ALIGN std::atomic<uint32_t> nextQueue;
    std::barrier<FinishPhase> phaseBarrier;
    FastBarrier quantumBarrier;
    std::atomic<bool> terminate;
    Event *phaseExitEvent;
    std::vector<std::thread> threads;
    std::barrier<> barrier;
};

} // namespace gem5

#endif // __SIM_SIM_THREADS_HH__
