#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "base/addr_range.hh"
#include "mem/noncoherent_xbar.hh"
#include "mem/xbar_test_ports.hh"
#include "params/NoncoherentXBar.hh"

using namespace gem5;
using namespace gem5::xbar_test;

namespace
{

constexpr Addr memSize = 0x100000;
constexpr Addr stride = 0x1000;
constexpr unsigned numAddrs = memSize / stride;
constexpr unsigned accesses = 2000;
constexpr unsigned maxOutstanding = 4;
constexpr Tick runLimit = 10000000000ULL;

NoncoherentXBar *
makeXBar(const std::string &name, ClockDomain *clk_domain,
         unsigned cpu_side_ports, unsigned mem_side_ports)
{
    auto *p = new NoncoherentXBarParams{};
    p->name = name;
    p->clk_domain = clk_domain;
    // a narrow crossbar keeps its layers busy, so packets are retried
    p->width = 4;
    p->frontend_latency = Cycles(2);
    p->forward_latency = Cycles(1);
    p->response_latency = Cycles(2);
    p->header_latency = Cycles(1);
    p->port_cpu_side_ports_connection_count = cpu_side_ports;
    p->port_mem_side_ports_connection_count = mem_side_ports;
    return new NoncoherentXBar(*p);
}

/** Two memories splitting the address space in half. */
std::vector<std::unique_ptr<TestResponder>>
makeMemories(const std::string &name, Store &store)
{
    std::vector<std::unique_ptr<TestResponder>> mems;
    for (unsigned i = 0; i < 2; ++i) {
        mems.push_back(std::make_unique<TestResponder>(
            name + ".mem" + std::to_string(i),
            RangeSize(i * memSize / 2, memSize / 2), store, 3000, true,
            100 + i));
    }
    return mems;
}

/**
 * Requestors each using their own 8 bytes of every stride-sized block,
 * so all of them access both memories but never the same address.
 */
std::vector<std::unique_ptr<TestRequestor>>
makeRequestors(const std::string &name, unsigned count, const Store &store)
{
    std::vector<std::unique_ptr<TestRequestor>> requestors;
    for (unsigned i = 0; i < count; ++i) {
        requestors.push_back(std::make_unique<TestRequestor>(
            name + ".requestor" + std::to_string(i), 100 + i, i * accessSize,
            stride, numAddrs, store, false, false, i + 1));
    }
    return requestors;
}

void
checkDone(const std::vector<std::unique_ptr<TestRequestor>> &requestors,
          const std::vector<std::unique_ptr<TestResponder>> &mems)
{
    unsigned retries = 0;
    for (const auto &requestor : requestors) {
        EXPECT_TRUE(requestor->done()) << requestor->name();
        EXPECT_EQ(requestor->completed, accesses) << requestor->name();
        retries += requestor->retries;
    }
    unsigned refused = 0;
    for (const auto &mem : mems) {
        EXPECT_TRUE(mem->done()) << mem->name();
        EXPECT_GT(mem->requests, 0) << mem->name();
        refused += mem->refused;
    }
    // the retry paths were exercised
    EXPECT_GT(retries, 0);
    EXPECT_GT(refused, 0);
    EXPECT_EQ(Tag::live, 0);
}

} // anonymous namespace

/**
 * Requestors on one crossbar access two memories, which respond out of
 * order and sometimes refuse requests.
 */
TEST(NoncoherentXBarTest, RoutesResponsesToRequestors)
{
    EventQueue *eq = setUpEventQueue();
    FixedClockDomain clk(1000);
    Store store;

    NoncoherentXBar *xbar = makeXBar("single.xbar", &clk, 4, 2);
    auto requestors = makeRequestors("single", 4, store);
    auto mems = makeMemories("single", store);

    for (unsigned i = 0; i < requestors.size(); ++i) {
        requestors[i]->bind(xbar->getPort("cpu_side_ports", i));
    }
    for (unsigned i = 0; i < mems.size(); ++i) {
        xbar->getPort("mem_side_ports", i).bind(*mems[i]);
    }
    xbar->init();
    xbar->regStats();
    for (auto &mem : mems) {
        mem->sendRangeChange();
    }

    for (auto &requestor : requestors) {
        requestor->start(accesses, maxOutstanding);
    }
    runUntilEmpty(eq, curTick() + runLimit);

    checkDone(requestors, mems);
}

/**
 * Requestors on two leaf crossbars access two memories through a root
 * crossbar in another clock domain, so each response passes two
 * crossbars that both route it with sender state.
 */
TEST(NoncoherentXBarTest, RoutesThroughStackedCrossbars)
{
    EventQueue *eq = setUpEventQueue();
    FixedClockDomain leaf_clk(1000);
    FixedClockDomain root_clk(333);
    Store store;

    NoncoherentXBar *leaves[] = {
        makeXBar("stacked.leaf0", &leaf_clk, 2, 1),
        makeXBar("stacked.leaf1", &leaf_clk, 2, 1),
    };
    NoncoherentXBar *root = makeXBar("stacked.root", &root_clk, 2, 2);
    auto requestors = makeRequestors("stacked", 4, store);
    auto mems = makeMemories("stacked", store);

    for (unsigned i = 0; i < requestors.size(); ++i) {
        requestors[i]->bind(leaves[i % 2]->getPort("cpu_side_ports", i / 2));
    }
    for (unsigned i = 0; i < 2; ++i) {
        leaves[i]
            ->getPort("mem_side_ports", 0)
            .bind(root->getPort("cpu_side_ports", i));
    }
    for (unsigned i = 0; i < mems.size(); ++i) {
        root->getPort("mem_side_ports", i).bind(*mems[i]);
    }
    root->init();
    root->regStats();
    for (auto *leaf : leaves) {
        leaf->init();
        leaf->regStats();
    }
    for (auto &mem : mems) {
        mem->sendRangeChange();
    }

    for (auto &requestor : requestors) {
        requestor->start(accesses, maxOutstanding);
    }
    runUntilEmpty(eq, curTick() + runLimit);

    checkDone(requestors, mems);
}
