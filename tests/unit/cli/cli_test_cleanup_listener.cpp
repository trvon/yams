#include <catch2/reporters/catch_reporter_event_listener.hpp>
#include <catch2/reporters/catch_reporter_registrars.hpp>

#include <yams/cli/daemon_helpers.h>
#include <yams/daemon/client/global_io_context.h>

#include <cstdint>

namespace {

class CliTestCleanupListener final : public Catch::EventListenerBase {
public:
    using Catch::EventListenerBase::EventListenerBase;

    void testCasePartialEnded(const Catch::TestCaseStats& /*stats*/,
                              std::uint64_t /*partNumber*/) override {
        // Catch2 reruns a test case for each SECTION path. Drop the process-wide CLI pool and
        // cached connections after every path so a client bound to one case's temporary store
        // cannot leak into the next.
        yams::cli::shutdown_cli_daemon_client_pool();
        yams::daemon::GlobalIOContext::reset();
    }
};

} // namespace

CATCH_REGISTER_LISTENER(CliTestCleanupListener)
