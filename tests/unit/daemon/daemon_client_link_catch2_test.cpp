// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>
#include <boost/asio/post.hpp>
#include <chrono>
#include <future>
#include <yams/daemon/client/global_io_context.h>

// Deliberately links only the public daemon-client dependency, not the broad daemon/test
// dependency bundle: extraction of implementation bodies must preserve this consumer seam.
TEST_CASE("daemon client exports its standalone dependencies", "[unit][daemon][client-link]") {
    CHECK_FALSE(yams::daemon::GlobalIOContext::instance().get_io_context().stopped());
}

TEST_CASE("GlobalIOContext safe_restart drains and resumes executor deterministically",
          "[unit][daemon][client-link]") {
    auto& ctx = yams::daemon::GlobalIOContext::instance().get_io_context();
    REQUIRE_FALSE(ctx.stopped());

    REQUIRE(yams::daemon::GlobalIOContext::safe_restart());

    std::promise<int> executed;
    auto fut = executed.get_future();
    boost::asio::post(yams::daemon::GlobalIOContext::global_executor(),
                      [&executed]() { executed.set_value(42); });
    REQUIRE(fut.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    CHECK(fut.get() == 42);
}
