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

#include "sim/sim_threads.hh"

#include <cassert>
#include <cstdint>
#include <mutex>

#include "base/logging.hh"
#include "base/thread.hh"
#include "sim/eventq.hh"
#include "sim/global_event.hh"

namespace gem5
{

SimulatorThreads::SimulatorThreads()
    : numThreads(selectNumThreads()),
      phaseExit(false),
      phaseEvents(numMainEventQueues, {nullptr}),
      simQuantumEvent(
          std::make_unique<GlobalFastSyncEvent>(EventBase::Minimum_Pri, 0)),
      nextQueue(0),
      phaseBarrier(numThreads, FinishPhase{this}),
      quantumBarrier(numThreads),
      terminate(false),
      phaseExitEvent(nullptr),
      barrier(numThreads)
{
    threads.reserve(numThreads - 1);
}

SimulatorThreads::~SimulatorThreads()
{
    // This should only happen after exit has been
    // called. Subordinate event queues should normally (assuming
    // exit is called from Python) be waiting on the barrier when
    // this happens.
    //
    // N.B.: Not terminating here would make it impossible to
    // safely destroy the barrier.
    terminateThreads();
}

Event *
SimulatorThreads::runUntilLocalExit()
{
    assert(!terminate);

    if (numMainEventQueues > 1) {
        assert(simQuantum > 0);
        Tick firstSimQuantum = curTick() + simQuantum;
        for (uint32_t i = 0; i < numMainEventQueues; i++) {
            EventQueue *eventq = mainEventQueue[i];
            Event *simQuantumBarrier = simQuantumEvent->getBarrierEvent(i);
            curEventQueue(eventq);
            eventq->setNextSimQuantum(firstSimQuantum);
            eventq->schedule(simQuantumBarrier, firstSimQuantum);
        }
        curEventQueue(mainEventQueue[0]);
    }

    for (uint32_t i = 0; i < numMainEventQueues; i++) {
        phaseEvents[i].data = nullptr;
    }

    // Start subordinate threads if needed.
    if (threads.empty() && numThreads > 1) {
        // The main thread (the one running Python) is worker 0 and
        // participates alongside numThreads - 1 subordinate workers.
        for (uint32_t i = 1; i < numThreads; i++) {
            threads.emplace_back([this, i]() { thread_main(i); });
        }
    }

    nextQueue.store(0, std::memory_order_relaxed);
    phaseExitEvent = nullptr;
    phaseExit = false;

    // This method is called from the main thread. All subordinate
    // threads are waiting on the barrier when the function is called.
    // The arrival of the main thread here satisfies the barrier and
    // starts another simulation pass across the worker pool.
    barrier.arrive_and_wait();
    runPhases(0);
    barrier.arrive_and_wait();

    // Do not leave quantum barriers scheduled between simulate()
    // calls; the next call schedules a fresh quantum from its own
    // curTick().
    descheduleSimQuantum();

    curEventQueue(mainEventQueue[0]);
    return phaseExitEvent;
}

void
SimulatorThreads::terminateThreads()
{
    assert(!terminate);
    if (threads.empty()) {
        return;
    }

    /* This function should only be called when the simulator is
     * handling a global exit event (typically from Python). This
     * means that the helper threads will be waiting on the
     * barrier. Tell the helper threads to exit and release them from
     * their barrier. */
    terminate = true;
    barrier.arrive_and_wait();

    /* Wait for all of the threads to terminate */
    for (auto &t : threads) {
        t.join();
    }

    terminate = false;
    threads.clear();
}

uint32_t
SimulatorThreads::selectNumThreads()
{
    assert(numMainEventQueues >= 1);
    if (numSimThreads > numMainEventQueues) {
        warn("Requested %u simulator threads for %u main event queues; "
             "clamping to %u\n",
             numSimThreads, numMainEventQueues, numMainEventQueues);
        return numMainEventQueues;
    }
    if (numSimThreads == 0) {
        return numMainEventQueues;
    }
    return numSimThreads;
}

/**
 * Advance all main event queues through one or more global-event
 * phases (quanta, stat dumps, debug breaks, or exits) until a global
 * exit event or async_exception terminates the simulation pass.
 *
 * When numThreads == numMainEventQueues, worker_id statically services
 * mainEventQueue[worker_id] in every phase. When numThreads <
 * numMainEventQueues, the N worker threads dynamically self-schedule queues
 * from [0, numMainEventQueues) off the shared atomic counter nextQueue. For
 * each queue q, doSimLoop() processes events until EventQueue::serviceOne()
 * encounters a BaseGlobalEvent::BarrierEvent and returns it unprocessed,
 * storing that barrier event in phaseEvents[q]. Once all numMainEventQueues
 * queues have stopped at their barrier event for the phase, all N
 * worker threads synchronize at phaseBarrier, which invokes
 * finishPhase() on the last arriving thread before releasing the
 * workers into the next phase (or exiting the loop if phaseExit is
 * set).
 */
void
SimulatorThreads::runPhases(uint32_t worker_id)
{
    // We use the fact that unsigned values wrap around to 0 after overflow
    // to assign nextQueue without ever requiring a synchronization mechanism.
    // Essentially, nextQueue keeps increasing and base_queues tracks number
    // of phases of execution we have seen. Subtracting base_queues from
    // nextQueue essentially results in a 0 value for all practical purposes.
    uint32_t base_queues = 0;
    do {
        // Static 1:1 thread-to-queue mapping when numThreads ==
        // numMainEventQueues. This is required for KVM CPUs (which bind vCPU
        // signal delivery, per-thread perf counters, and timers to the host OS
        // thread that services the CPU's event queue) to always keep the same
        // thread on the same queue across phases.
        if (numThreads == numMainEventQueues) {
            serviceEventQueue(worker_id);
        } else {
            // Each thread should service at least one event queue, and so we
            // dynamically assign only event queues > number of worker threads
            uint32_t eventq_idx = worker_id;
            do {
                serviceEventQueue(eventq_idx);
                uint32_t queue_diff =
                    nextQueue.fetch_add(1, std::memory_order_relaxed) -
                    base_queues;
                assert(queue_diff < numMainEventQueues);
                eventq_idx = numThreads + queue_diff;
            } while (eventq_idx < numMainEventQueues);
            base_queues += numMainEventQueues;
        }
        if (phaseEvents[worker_id].data ==
            simQuantumEvent->getBarrierEvent(worker_id)) {
            quantumBarrier.wait(worker_id);
        } else {
            phaseBarrier.arrive_and_wait();
        }
    } while (!phaseExit);
}

/**
 * Completion function for phaseBarrier. Runs single-threaded on the
 * last worker thread to arrive at the end of a phase while all other
 * worker threads are blocked at phaseBarrier.
 */
void
SimulatorThreads::finishPhase() noexcept
{
    // doSimLoop() only returns nullptr when mainEventQueue[0] exits
    // early due to an async_exception (e.g., a Python exception).
    // Signal all workers to exit runPhases() and return nullptr to
    // simulate().
    Event *first = phaseEvents[0].data;
    if (!first) {
        phaseExitEvent = nullptr;
        phaseExit = true;
        return;
    }

    // Global events are scheduled across all queues under
    // BaseGlobalEvent::globalQMutex, so every queue must have stopped
    // at its local BarrierEvent for the exact same BaseGlobalEvent.
    BaseGlobalEvent *global_event = first->globalEvent();
    panic_if(!global_event, "Queue 0 stopped at non-global event '%s' (%s)",
             first->name().c_str(), first->description());
    for (uint32_t i = 1; i < numMainEventQueues; ++i) {
        Event *ev = phaseEvents[i].data;
        panic_if(!ev || ev->globalEvent() != global_event,
                 "Queue %u stopped at '%s' (%s) instead of global event "
                 "'%s'",
                 i, ev ? ev->name().c_str() : "null",
                 ev ? ev->description() : "null", global_event->description());
    }

    // Execute the global event action (e.g., GlobalSyncEvent::process()
    // to advance the quantum, or GlobalSimLoopExitEvent::process())
    // once on mainEventQueue[0]. Acquire mainEventQueue[0]'s service
    // lock because global event process() implementations (such as
    // DistIface::SyncEvent::process()) may construct
    // EventQueue::ScopedRelease(curEventQueue()).
    curEventQueue(mainEventQueue[0]);
    {
        std::lock_guard<EventQueue> lock(*mainEventQueue[0]);
        global_event->process();
    }

    if (first->isExitEvent()) {
        // Retain the exit event for simulate() to inspect and return;
        // simulate() cleans it up on the next entry.
        phaseExitEvent = first;
        phaseExit = true;
    } else {
        // Release each queue's local BarrierEvent in reverse order so
        // slot 0 (whose BarrierEvent::~BarrierEvent deletes an
        // AutoDelete BaseGlobalEvent) runs after slots 1..numMainEventQueues-1
        // have finished accessing their BarrierEvents.
        for (uint32_t i = numMainEventQueues; i-- > 0;) {
            BaseGlobalEvent::releaseBarrierEvent(phaseEvents[i].data);
        }
    }
}

/**
 * The main function for all subordinate worker threads (workers
 * 1..numThreads-1). Each pass waits on barrier, services event queues
 * phase-by-phase alongside worker 0 until a global exit event is
 * reached, and synchronizes at barrier before returning to idle.
 */
void
SimulatorThreads::thread_main(uint32_t worker_id)
{
    blockSignal(SIGINT);
    while (true) {
        barrier.arrive_and_wait();
        if (terminate) {
            break;
        }
        runPhases(worker_id);
        barrier.arrive_and_wait();
    }
}

/**
 * Schedules a sim quantum on an event queue, if needed, and then calls
 * doSimLoop().
 */
void
SimulatorThreads::serviceEventQueue(uint32_t eventq_idx)
{
    Event *simQuantumBarrier = simQuantumEvent->getBarrierEvent(eventq_idx);
    EventQueue *eventq = mainEventQueue[eventq_idx];

    if (phaseEvents[eventq_idx].data == simQuantumBarrier) {
        eventq->setNextSimQuantum(eventq->getCurTick() + simQuantum);
    }

    phaseEvents[eventq_idx].data = doSimLoop(eventq);

    if (phaseEvents[eventq_idx].data == simQuantumBarrier) {
        std::lock_guard<EventQueue> lock(*eventq);
        curEventQueue(eventq);
        eventq->schedule(simQuantumBarrier, eventq->getCurTick() + simQuantum);
    }
}

void
SimulatorThreads::descheduleSimQuantum()
{
    for (uint32_t i = 0; i < numMainEventQueues; i++) {
        Event *simQuantumBarrier = simQuantumEvent->getBarrierEvent(i);
        // Descheduling simQuantumBarrier event preserves a clean state
        if (simQuantumBarrier->scheduled()) {
            EventQueue *eventq = mainEventQueue[i];
            curEventQueue(eventq);
            std::lock_guard<EventQueue> lock(*eventq);
            eventq->deschedule(simQuantumBarrier);
        }
    }
}

} // namespace gem5
