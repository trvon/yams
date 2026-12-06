#pragma once

#include <yams/cli/graph_ingest_support.h>
#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol_responses.h>

#include <boost/asio/awaitable.hpp>

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace yams::daemon {
class DaemonClient;
}

namespace yams::cli {

struct GraphTraversalQueryOptions {
    int depth{1};
    std::size_t limit{100};
    std::size_t offset{0};
    bool verbose{false};
    std::string relationFilter;
};

struct GraphSearchQueryOptions {
    std::string pattern;
    std::size_t limit{100};
    std::size_t offset{0};
    bool verbose{false};
};

struct GraphListByTypeQueryOptions {
    std::string nodeType;
    std::size_t limit{100};
    std::size_t offset{0};
    bool verbose{false};
    std::string scopePathPrefix;
};

struct DocumentGraphLookupOptions {
    std::string hash;
    std::string name;
    int depth{1};
    // Max related documents; 0 keeps the daemon's default caps.
    std::size_t limit{0};
    bool verbose{false};
    // Optional relation filter (-r/--relation); when non-empty, traverses doc:<hash> via KG.
    std::string relationFilter;
    // Base for a relative name; relative names are sent as the absolute stored path first.
    std::filesystem::path cwd;
};

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListTypesQuery(yams::daemon::DaemonClient& client);

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListRelationsQuery(yams::daemon::DaemonClient& client);

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphSearchQuery(yams::daemon::DaemonClient& client, const GraphSearchQueryOptions& options);

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphListByTypeQuery(yams::daemon::DaemonClient& client,
                            const GraphListByTypeQueryOptions& options);

boost::asio::awaitable<Result<yams::daemon::GraphQueryResponse>>
executeGraphTraversalByNode(yams::daemon::DaemonClient& client,
                            const GraphTraversalQueryOptions& options, const std::string& nodeKey,
                            std::optional<std::int64_t> nodeId = std::nullopt);

boost::asio::awaitable<Result<yams::daemon::GetResponse>>
executeDocumentGraphLookup(yams::daemon::DaemonClient& client,
                           const DocumentGraphLookupOptions& options);

boost::asio::awaitable<Result<GraphLinkResolvedEndpoint>>
resolveGraphLinkEndpoint(yams::daemon::DaemonClient& client, std::string_view ref,
                         std::string_view endpointLabel, const std::filesystem::path& cwd);

} // namespace yams::cli
