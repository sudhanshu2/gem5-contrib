#ifndef __MEM_XBAR_TEST_PORTS_HH__
#define __MEM_XBAR_TEST_PORTS_HH__

#include <gtest/gtest.h>

#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>

#include "base/addr_range.hh"
#include "mem/packet.hh"
#include "mem/packet_access.hh"
#include "mem/port.hh"
#include "mem/request.hh"
#include "params/ClockDomain.hh"
#include "sim/clock_domain.hh"
#include "sim/core.hh"
#include "sim/cur_tick.hh"
#include "sim/eventq.hh"

namespace gem5
{

namespace xbar_test
{

/** Size of every access, which must not cross a cache line. */
constexpr unsigned accessSize = 8;

/** Clock domain with a fixed period, as there is no Python config. */
class FixedClockDomain : public ClockDomain
{
  public:
    explicit FixedClockDomain(Tick period)
        : ClockDomain(*new ClockDomainParams{}, nullptr)
    {
        _clockPeriod = period;
    }
};

/** Set up the single event queue the tests run on. */
inline EventQueue *
setUpEventQueue()
{
    fixClockFrequency();
    EventQueue *eq = getEventQueue(0);
    curEventQueue(eq);
    return eq;
}

/** Run until there are no more events, or until a tick limit. */
inline void
runUntilEmpty(EventQueue *eq, Tick limit)
{
    while (!eq->empty() && eq->nextTick() <= limit) {
        eq->serviceOne();
    }
}

/** Call a function after a delay. */
inline void
scheduleIn(Tick delay, std::function<void()> fn)
{
    curEventQueue()->schedule(
        new EventFunctionWrapper(std::move(fn), "xbar_test", true),
        curTick() + delay);
}

/** Small deterministic random number generator. */
class Random
{
  public:
    explicit Random(uint64_t seed) : state(seed) {}

    uint64_t
    next()
    {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        return state >> 33;
    }

  private:
    uint64_t state;
};

/** Memory contents shared by all memories of a test. */
using Store = std::map<Addr, uint64_t>;

inline uint64_t
load(const Store &store, Addr addr)
{
    auto it = store.find(addr);
    return it == store.end() ? 0 : it->second;
}

/** Sender state naming the port that sent a packet and the request. */
struct Tag : public Packet::SenderState
{
    const Port *owner;
    const uint64_t seq;

    /** Number of tags not yet deleted, to check that none leak. */
    static inline int live = 0;

    Tag(const Port *_owner, uint64_t _seq) : owner(_owner), seq(_seq)
    {
        ++live;
    }

    ~Tag() override { --live; }
};

/**
 * Requestor that writes and reads its own addresses, and checks that
 * each response comes back to it with the data last written. It may
 * snoop, and if so it may also respond to snooped reads, like a cache
 * holding the line, by making its response as a copy of the snooped
 * packet.
 */
class TestRequestor : public RequestPort
{
  public:
    /**
     * @param base First address, the others are base + i * stride.
     * @param store Memory contents, used to answer snoops.
     * @param snooping Whether the port snoops.
     * @param respond_to_snoops Whether it answers some snooped reads.
     */
    TestRequestor(const std::string &name, RequestorID id, Addr base,
                  Addr stride, unsigned num_addrs, const Store &store,
                  bool snooping, bool respond_to_snoops, uint64_t seed)
        : RequestPort(name),
          requestorId(id),
          base(base),
          stride(stride),
          numAddrs(num_addrs),
          store(store),
          snooping(snooping),
          respondToSnoops(respond_to_snoops),
          random(seed)
    {}

    /** Issue a number of accesses, with up to some outstanding. */
    void
    start(unsigned total, unsigned max_outstanding)
    {
        totalAccesses = total;
        maxOutstanding = max_outstanding;
        scheduleIn(0, [this] { issue(); });
    }

    bool
    done() const
    {
        return completed == totalAccesses && outstanding.empty() &&
               retryPkt == nullptr && snoopRespQueue.empty();
    }

    unsigned completed = 0;
    unsigned retries = 0;
    unsigned snoopsSeen = 0;
    unsigned snoopsAnswered = 0;
    unsigned snoopRespRetries = 0;

  protected:
    bool
    isSnooping() const override
    {
        return snooping;
    }

    bool
    recvTimingResp(PacketPtr pkt) override
    {
        auto *tag = dynamic_cast<Tag *>(pkt->senderState);
        EXPECT_NE(tag, nullptr) << name() << ": response without a tag";
        if (tag == nullptr) {
            return true;
        }
        EXPECT_EQ(tag->owner, this) << name() << ": response for another port";
        auto it = outstanding.find(tag->seq);
        EXPECT_NE(it, outstanding.end())
            << name() << ": response for unknown request " << tag->seq;
        if (tag->owner != this || it == outstanding.end()) {
            return true;
        }

        const Access &access = it->second;
        EXPECT_EQ(pkt->getAddr(), access.addr);
        EXPECT_EQ(pkt->isRead(), access.read);
        if (access.read) {
            EXPECT_EQ(pkt->getLE<uint64_t>(), access.data)
                << name() << ": wrong data read at " << access.addr;
        }

        pkt->popSenderState();
        EXPECT_EQ(pkt->senderState, nullptr)
            << name() << ": sender state left under the tag";
        delete tag;
        delete pkt;

        busyAddrs.erase(access.addr);
        outstanding.erase(it);
        ++completed;
        scheduleIn(1, [this] { issue(); });
        return true;
    }

    void
    recvReqRetry() override
    {
        ASSERT_NE(retryPkt, nullptr) << name() << ": unexpected retry";
        PacketPtr pkt = retryPkt;
        retryPkt = nullptr;
        if (!send(pkt)) {
            return;
        }
        issue();
    }

    void
    recvTimingSnoopReq(PacketPtr pkt) override
    {
        ++snoopsSeen;
        if (!respondToSnoops || !pkt->isRead() || !pkt->needsResponse() ||
            pkt->cacheResponding() || random.next() % 2 != 0) {
            return;
        }

        // answer like a cache: commit to respond, and make the response
        // as a copy of the snooped packet, which keeps its sender state
        ++snoopsAnswered;
        pkt->setCacheResponding();
        PacketPtr rsp = new Packet(pkt, false, true);
        rsp->makeTimingResponse();
        rsp->setLE<uint64_t>(load(store, rsp->getAddr()));
        scheduleIn(1 + random.next() % 4000, [this, rsp] {
            snoopRespQueue.push_back(rsp);
            sendSnoopResps();
        });
    }

    void
    recvRetrySnoopResp() override
    {
        waitingSnoopRespRetry = false;
        sendSnoopResps();
    }

  private:
    struct Access
    {
        Addr addr;
        bool read;
        uint64_t data;
    };

    /** Issue new accesses until blocked or at the outstanding limit. */
    void
    issue()
    {
        while (retryPkt == nullptr && issued < totalAccesses &&
               outstanding.size() < maxOutstanding) {
            // pick an address with no access outstanding
            Addr addr;
            do {
                addr = base + (random.next() % numAddrs) * stride;
            } while (busyAddrs.count(addr));

            auto written = expected.find(addr);
            const bool read =
                written != expected.end() && random.next() % 2 == 0;

            RequestPtr req =
                std::make_shared<Request>(addr, accessSize, 0, requestorId);
            PacketPtr pkt =
                new Packet(req, read ? MemCmd::ReadReq : MemCmd::WriteReq);
            pkt->allocate();

            Access access{addr, read, 0};
            if (read) {
                access.data = written->second;
            } else {
                access.data = random.next() << 16 | issued;
                pkt->setLE<uint64_t>(access.data);
                expected[addr] = access.data;
            }

            const uint64_t seq = issued++;
            pkt->pushSenderState(new Tag(this, seq));
            outstanding.emplace(seq, access);
            busyAddrs.insert(addr);

            if (!send(pkt)) {
                return;
            }
        }
    }

    /** Send a request, keeping it for a retry if it is refused. */
    bool
    send(PacketPtr pkt)
    {
        Packet::SenderState *tag = pkt->senderState;
        if (sendTimingReq(pkt)) {
            return true;
        }
        // a refused packet must come back as it was sent
        EXPECT_EQ(pkt->senderState, tag)
            << name() << ": refused request lost its tag";
        ++retries;
        retryPkt = pkt;
        return false;
    }

    void
    sendSnoopResps()
    {
        while (!waitingSnoopRespRetry && !snoopRespQueue.empty()) {
            if (!sendTimingSnoopResp(snoopRespQueue.front())) {
                ++snoopRespRetries;
                waitingSnoopRespRetry = true;
                return;
            }
            snoopRespQueue.pop_front();
        }
    }

    const RequestorID requestorId;
    const Addr base;
    const Addr stride;
    const unsigned numAddrs;
    const Store &store;
    const bool snooping;
    const bool respondToSnoops;
    Random random;

    unsigned totalAccesses = 0;
    unsigned maxOutstanding = 1;
    uint64_t issued = 0;
    std::map<uint64_t, Access> outstanding;
    std::set<Addr> busyAddrs;
    std::map<Addr, uint64_t> expected;
    PacketPtr retryPkt = nullptr;
    std::deque<PacketPtr> snoopRespQueue;
    bool waitingSnoopRespRetry = false;
};

/**
 * Memory that answers requests within its range after a random delay, so
 * responses come back out of order. It may refuse requests to cause
 * retries, and may send express snoops upwards, checking that a snoop
 * response comes back to it.
 */
class TestResponder : public ResponsePort
{
  public:
    TestResponder(const std::string &name, AddrRange range, Store &store,
                  Tick latency, bool refuse, uint64_t seed)
        : ResponsePort(name),
          range(range),
          store(store),
          latency(latency),
          refuse(refuse),
          random(seed)
    {}

    /** Send a number of express snoop reads upwards to addresses. */
    void
    startSnoops(unsigned total, Addr base, Addr stride, unsigned num_addrs)
    {
        snoopsToSend = total;
        snoopBase = base;
        snoopStride = stride;
        snoopNumAddrs = num_addrs;
        scheduleIn(1 + random.next() % latency, [this] { sendSnoop(); });
    }

    bool
    done() const
    {
        return respQueue.empty() && pendingResps == 0 &&
               pendingSnoops.empty() && snoopsToSend == 0;
    }

    unsigned requests = 0;
    unsigned refused = 0;
    unsigned snoopsSent = 0;
    unsigned snoopRespsReceived = 0;

  protected:
    AddrRangeList
    getAddrRanges() const override
    {
        return {range};
    }

    bool
    recvTimingReq(PacketPtr pkt) override
    {
        if (retryPending) {
            return false;
        }
        if (refuse && random.next() % 4 == 0) {
            ++refused;
            retryPending = true;
            scheduleIn(1 + random.next() % latency, [this] {
                retryPending = false;
                sendRetryReq();
            });
            return false;
        }

        ++requests;
        EXPECT_TRUE(range.contains(pkt->getAddr()))
            << name() << ": request for " << pkt->getAddr() << " outside "
            << range.to_string();
        EXPECT_FALSE(pkt->cacheResponding())
            << name() << ": request a cache responds to";

        if (pkt->isWrite()) {
            store[pkt->getAddr()] = pkt->getLE<uint64_t>();
        }
        if (!pkt->needsResponse()) {
            delete pkt;
            return true;
        }

        pkt->makeTimingResponse();
        if (pkt->isRead()) {
            pkt->setLE<uint64_t>(load(store, pkt->getAddr()));
        }
        ++pendingResps;
        scheduleIn(latency + random.next() % latency, [this, pkt] {
            --pendingResps;
            respQueue.push_back(pkt);
            sendResps();
        });
        return true;
    }

    void
    recvRespRetry() override
    {
        waitingRespRetry = false;
        sendResps();
    }

    Tick
    recvAtomic(PacketPtr pkt) override
    {
        panic("%s does not expect atomic accesses\n", name());
    }

    void
    recvFunctional(PacketPtr pkt) override
    {
        panic("%s does not expect functional accesses\n", name());
    }

    bool
    recvTimingSnoopResp(PacketPtr pkt) override
    {
        auto *tag = dynamic_cast<Tag *>(pkt->senderState);
        EXPECT_NE(tag, nullptr)
            << name() << ": snoop response, no tag " << pkt->print()
            << " requestor " << pkt->req->requestorId() << " state "
            << pkt->senderState;
        if (tag == nullptr) {
            return true;
        }
        EXPECT_EQ(tag->owner, this)
            << name() << ": snoop response for another port";
        EXPECT_EQ(pendingSnoops.erase(tag->seq), 1)
            << name() << ": snoop response for unknown snoop " << tag->seq;

        pkt->popSenderState();
        EXPECT_EQ(pkt->senderState, nullptr)
            << name() << ": sender state left under the tag";
        delete tag;
        delete pkt;
        ++snoopRespsReceived;
        return true;
    }

  private:
    void
    sendResps()
    {
        while (!waitingRespRetry && !respQueue.empty()) {
            if (!sendTimingResp(respQueue.front())) {
                waitingRespRetry = true;
                return;
            }
            respQueue.pop_front();
        }
    }

    void
    sendSnoop()
    {
        const Addr addr =
            snoopBase + (random.next() % snoopNumAddrs) * snoopStride;
        RequestPtr req = std::make_shared<Request>(addr, accessSize, 0, 0);
        PacketPtr pkt = new Packet(req, MemCmd::ReadReq);
        pkt->allocate();
        pkt->setExpressSnoop();

        const uint64_t seq = snoopsSent++;
        auto *tag = new Tag(this, seq);
        pkt->pushSenderState(tag);
        sendTimingSnoopReq(pkt);

        // snooping must leave the packet as it was sent
        EXPECT_EQ(pkt->senderState, tag)
            << name() << ": snoop request lost its tag";
        if (pkt->cacheResponding()) {
            // the responder's copy keeps the tag until it comes back
            pendingSnoops.insert(seq);
        } else {
            pkt->popSenderState();
            delete tag;
        }
        delete pkt;

        if (--snoopsToSend > 0) {
            scheduleIn(1 + random.next() % latency, [this] { sendSnoop(); });
        }
    }

    const AddrRange range;
    Store &store;
    const Tick latency;
    const bool refuse;
    Random random;

    bool retryPending = false;
    bool waitingRespRetry = false;
    unsigned pendingResps = 0;
    std::deque<PacketPtr> respQueue;

    unsigned snoopsToSend = 0;
    Addr snoopBase = 0;
    Addr snoopStride = 0;
    unsigned snoopNumAddrs = 1;
    std::set<uint64_t> pendingSnoops;
};

} // namespace xbar_test

} // namespace gem5

#endif // __MEM_XBAR_TEST_PORTS_HH__
