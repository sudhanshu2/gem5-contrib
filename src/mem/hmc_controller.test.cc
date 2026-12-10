#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "base/addr_range.hh"
#include "mem/hmc_controller.hh"
#include "mem/xbar_test_ports.hh"
#include "params/HMCController.hh"

using namespace gem5;
using namespace gem5::xbar_test;

namespace
{

constexpr Addr memSize = 0x100000;
constexpr Addr stride = 0x40;
constexpr unsigned numAddrs = memSize / stride;
constexpr unsigned numLinks = 4;
constexpr unsigned accesses = 5000;
constexpr Tick runLimit = 10000000000ULL;

} // anonymous namespace

/**
 * The controller spreads requests round-robin over its links, which all
 * reach the same memory, so a response comes back on a different link
 * from the previous one and has to be routed back with sender state. The
 * links answer after different delays, so responses come back out of
 * order, and sometimes refuse requests.
 */
TEST(HMCControllerTest, RoutesResponsesAcrossLinks)
{
    EventQueue *eq = setUpEventQueue();
    FixedClockDomain clk(1000);
    Store store;

    auto *p = new HMCControllerParams{};
    p->name = "hmc";
    p->clk_domain = &clk;
    p->width = 4;
    p->frontend_latency = Cycles(2);
    p->forward_latency = Cycles(1);
    p->response_latency = Cycles(2);
    p->header_latency = Cycles(1);
    // the controller takes a single CPU-side port
    p->port_cpu_side_ports_connection_count = 1;
    p->port_mem_side_ports_connection_count = numLinks;
    auto *hmc = new HMCController(*p);

    TestRequestor requestor("hmc.requestor", 100, 0, stride, numAddrs, store,
                            false, false, 1);
    requestor.bind(hmc->getPort("cpu_side_ports", 0));

    // the links share one memory and its whole range, and do not report
    // their ranges, as the controller picks a link without them
    std::vector<std::unique_ptr<TestResponder>> links;
    for (unsigned i = 0; i < numLinks; ++i) {
        links.push_back(std::make_unique<TestResponder>(
            "hmc.link" + std::to_string(i), RangeSize(0, memSize), store,
            1000 * (i + 1), true, 100 + i));
        hmc->getPort("mem_side_ports", i).bind(*links[i]);
    }
    hmc->init();
    hmc->regStats();

    requestor.start(accesses, 16);
    runUntilEmpty(eq, curTick() + runLimit);

    EXPECT_TRUE(requestor.done());
    EXPECT_EQ(requestor.completed, accesses);
    EXPECT_GT(requestor.retries, 0);
    for (const auto &link : links) {
        EXPECT_TRUE(link->done()) << link->name();
        EXPECT_GT(link->requests, 0) << link->name();
        EXPECT_GT(link->refused, 0) << link->name();
    }
    EXPECT_EQ(Tag::live, 0);
}
