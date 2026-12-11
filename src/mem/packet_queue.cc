/*
 * Copyright (c) 2012,2015,2018-2020 ARM Limited
 * All rights reserved.
 *
 * The license below extends only to copyright in the software and shall
 * not be construed as granting a license to any other intellectual
 * property including but not limited to intellectual property relating
 * to a hardware implementation of the functionality of the software
 * licensed hereunder.  You may use the software subject to the license
 * terms below provided that you ensure that this notice is replicated
 * unmodified and in its entirety in all distributions of the software,
 * modified or unmodified, in source code or in binary form.
 *
 * Copyright (c) 2006 The Regents of The University of Michigan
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

#include "mem/packet_queue.hh"

#include "base/trace.hh"
#include "debug/Drain.hh"
#include "debug/PacketQueue.hh"

namespace gem5
{

PacketQueue::PacketQueue(EventManager &_em, const std::string &_label,
                         const std::string &_sendEventName, bool force_order,
                         bool disable_sanity_check)
    : em(_em),
      _disableSanityCheck(disable_sanity_check),
      forceOrder(force_order),
      sendEventName(_sendEventName),
      numPendingPackets(0),
      earliestEvent(MaxTick),
      label(_label),
      waitingOnRetry(false)
{
}

PacketQueue::~PacketQueue()
{
}

void
PacketQueue::retry()
{
    EventQueue::ScopedMigration migrate(em.eventQueue(), inParallelMode);
    DPRINTF(PacketQueue, "Queue %s received retry\n", name());
    assert(waitingOnRetry.load(std::memory_order_relaxed));
    waitingOnRetry.store(false, std::memory_order_relaxed);
    sendDeferredPacket();
}

bool
PacketQueue::checkConflict(const PacketPtr pkt, const int blk_size)
{
    EventQueue::ScopedMigration migrate(em.eventQueue(), inParallelMode);
    drainPendingPackets();

    // caller is responsible for ensuring that all packets have the
    // same alignment
    for (const auto& p : transmitList) {
        if (p.pkt->matchBlockAddr(pkt, blk_size))
            return true;
    }
    return false;
}

bool
PacketQueue::trySatisfyFunctional(PacketPtr pkt)
{
    EventQueue::ScopedMigration migrate(em.eventQueue(), inParallelMode);
    drainPendingPackets();

    pkt->pushLabel(label);

    auto i = transmitList.begin();
    bool found = false;

    while (!found && i != transmitList.end()) {
        // If the buffered packet contains data, and it overlaps the
        // current packet, then update data
        found = pkt->trySatisfyFunctional(i->pkt);
        ++i;
    }

    pkt->popLabel();

    return found;
}

void
PacketQueue::schedSendTiming(PacketPtr pkt, Tick when)
{
    DPRINTF(PacketQueue, "%s for %s address %x size %d when %lu ord: %i\n",
            __func__, pkt->cmdString(), pkt->getAddr(), pkt->getSize(), when,
            forceOrder);

    // we can still send a packet before the end of this tick
    assert(when >= curTick());

    // express snoops should never be queued
    assert(!pkt->isExpressSnoop());

    if (forceOrder) {
        EventQueue::ScopedMigration migrate(em.eventQueue(), inParallelMode);
        when = addPacketToTransmitList(DeferredPacket(when, pkt));
        schedSendEvent(when);
        return;
    } else if (em.eventQueue() == curEventQueue()) {
        addPacketToTransmitList(DeferredPacket(when, pkt));
    } else {
        numPendingPackets.fetch_add(1, std::memory_order_relaxed);
        pendingPackets.push(DeferredPacket(when, pkt));
        std::atomic_thread_fence(std::memory_order_seq_cst);
    }

    schedSendEvent(when);
}

void
PacketQueue::schedSendEvent(Tick when)
{
    if (when != MaxTick) {
        // we cannot go back in time, and to be consistent we stick to
        // one tick in the future
        when = std::max(when, curTick() + 1);
        // @todo Revisit the +1

        Tick curr_tick = earliestEvent.load(std::memory_order_relaxed);
        while (when < curr_tick) {
            if (earliestEvent.compare_exchange_weak(
                    curr_tick, when, std::memory_order_relaxed)) {
                em.schedule(new EventFunctionWrapper(
                                [this, when] { processSendEvent(when); },
                                sendEventName, true),
                            when);
                return;
            }
        }
    } else {
        // we get a MaxTick when there is no more to send, so if we're
        // draining, we may be done at this point
        if (drainState() == DrainState::Draining && size() == 0) {
            DPRINTF(Drain, "PacketQueue done draining,"
                    "processing drain event\n");
            signalDrainDone();
        }
    }
}

void
PacketQueue::sendDeferredPacket()
{
    if (!forceOrder) {
        drainPendingPackets();
    }

    if (transmitList.empty() || transmitList.front().tick > curTick()) {
        return;
    }

    // sanity checks
    assert(deferredPacketReady());

    DeferredPacket dp = transmitList.front();

    // take the packet of the list before sending it, as sending of
    // the packet in some cases causes a new packet to be enqueued
    // (most notaly when responding to the timing CPU, leading to a
    // new request hitting in the L1 icache, leading to a new
    // response)
    transmitList.pop_front();

    // use the appropriate implementation of sendTiming based on the
    // type of queue
    bool success = sendTiming(dp.pkt);

    // set waiting on retry
    waitingOnRetry.store(!success, std::memory_order_relaxed);

    // if we succeeded and are not waiting for a retry, schedule the
    // next send
    if (success) {
        schedSendEvent(deferredPacketReadyTime());
    } else {
        // put the packet back at the front of the list
        transmitList.emplace_front(dp);
    }
}

void
PacketQueue::processSendEvent(Tick when)
{
    // reset earliestEvent to the maximum possible value
    if (!earliestEvent.compare_exchange_strong(when, MaxTick,
                                               std::memory_order_relaxed)) {
        return;
    }
    std::atomic_thread_fence(std::memory_order_seq_cst);

    if (waitingOnRetry.load(std::memory_order_relaxed)) {
        return;
    }

    sendDeferredPacket();
}

Tick
PacketQueue::addPacketToTransmitList(DeferredPacket defPkt)
{
    // add a very basic sanity check on the port to ensure the
    // invisible buffer is not growing beyond reasonable limits
    if (!_disableSanityCheck && transmitList.size() > 1024) {
        panic("Packet queue %s has grown beyond 1024 packets\n", name());
    }

    if (forceOrder) {
        // this ensures that the packet for the same address is executed in the
        // order they are received, even if the newly received packet is meant
        // to be scheduled earlier. We schedule the packet of the same address
        // at the last
        for (DeferredPacketList::reverse_iterator it = transmitList.rbegin();
             it != transmitList.rend(); it++) {
            if (it->pkt->matchAddr(defPkt.pkt)) {
                defPkt.tick = std::max(defPkt.tick, it->tick + 1);
                break;
            }
        }
    }
    DeferredPacketList::iterator pkt_pos = transmitList.end();
    while (pkt_pos != transmitList.begin() &&
           std::prev(pkt_pos)->tick > defPkt.tick) {
        pkt_pos--;
    }
    transmitList.insert(pkt_pos, defPkt);
    return defPkt.tick;
}

void
PacketQueue::drainPendingPackets()
{
    if (!forceOrder) {
        uint32_t num_drained = 0;
        while (!pendingPackets.empty()) {
            addPacketToTransmitList(pendingPackets.pop());
            num_drained++;
        }
        if (num_drained != 0) {
            numPendingPackets.fetch_sub(num_drained,
                                        std::memory_order_relaxed);
        }
    }
}

DrainState
PacketQueue::drain()
{
    if (size() == 0) {
        return DrainState::Drained;
    } else {
        DPRINTF(Drain, "PacketQueue not drained\n");
        return DrainState::Draining;
    }
}

ReqPacketQueue::ReqPacketQueue(EventManager& _em, RequestPort& _mem_side_port,
                               const std::string _label)
    : PacketQueue(_em, _label, name(_mem_side_port, _label)),
      memSidePort(_mem_side_port)
{
}

bool
ReqPacketQueue::sendTiming(PacketPtr pkt)
{
    return memSidePort.sendTimingReq(pkt);
}

SnoopRespPacketQueue::SnoopRespPacketQueue(EventManager& _em,
                                           RequestPort& _mem_side_port,
                                           bool force_order,
                                           const std::string _label)
    : PacketQueue(_em, _label, name(_mem_side_port, _label), force_order),
      memSidePort(_mem_side_port)
{
}

bool
SnoopRespPacketQueue::sendTiming(PacketPtr pkt)
{
    return memSidePort.sendTimingSnoopResp(pkt);
}

RespPacketQueue::RespPacketQueue(EventManager& _em,
                                 ResponsePort& _cpu_side_port,
                                 bool force_order,
                                 const std::string _label)
    : PacketQueue(_em, _label, name(_cpu_side_port, _label), force_order),
      cpuSidePort(_cpu_side_port)
{
}

bool
RespPacketQueue::sendTiming(PacketPtr pkt)
{
    return cpuSidePort.sendTimingResp(pkt);
}

} // namespace gem5
