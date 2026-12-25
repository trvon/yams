#include <yams/app/services/services.hpp>
#include <yams/cli/command.h>
#include <yams/cli/grimmory_opds.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/metadata/metadata_repository.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <filesystem>
#include <iostream>
#include <set>
#include <sstream>
#include <string>
#include <vector>

namespace yams::cli {

namespace {

using json = nlohmann::json;

std::string joinStrings(const std::vector<std::string>& items, std::string_view sep) {
    std::ostringstream out;
    for (std::size_t i = 0; i < items.size(); ++i) {
        if (i > 0) {
            out << sep;
        }
        out << items[i];
    }
    return out.str();
}

json entryToJson(const GrimmoryOpdsEntry& e) {
    return json{
        {"book_id", e.bookId},
        {"atom_id", e.atomId},
        {"title", e.title},
        {"authors", e.authors},
        {"summary", e.summary},
        {"updated", e.updated},
        {"categories", e.categories},
        {"acquisition_href", e.acquisitionHref},
        {"acquisition_type", e.acquisitionType},
    };
}

std::vector<std::string> mergeTags(const GrimmoryInstanceConfig& inst,
                                   const std::vector<std::string>& cliTags) {
    std::vector<std::string> merged;
    std::set<std::string> seen;
    auto push = [&](const std::string& t) {
        if (!t.empty() && seen.insert(t).second) {
            merged.push_back(t);
        }
    };
    push("grimmory");
    if (!inst.name.empty()) {
        push("grimmory:" + inst.name);
    }
    for (const auto& t : inst.tags) {
        push(t);
    }
    for (const auto& t : cliTags) {
        push(t);
    }
    return merged;
}

} // namespace

class GrimmoryCommand : public ICommand {
public:
    std::string getName() const override { return "grimmory"; }

    std::string getDescription() const override {
        return "Query, fetch, and sync books from configured Grimmory OPDS instances";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("grimmory", getDescription());
        cmd->require_subcommand(1);
        cmd->add_option("--config", configPathOverride_, "Path to config.toml");

        auto* listInst = cmd->add_subcommand("list-instances",
                                             "List configured Grimmory instances from config.toml");
        listInst->add_flag("--json", jsonOutput_, "Emit JSON");
        listInst->callback([this]() { failOn(runListInstances()); });

        auto* status = cmd->add_subcommand("status", "Check Grimmory healthcheck and OPDS access");
        status->add_option("--instance", instanceName_, "Configured Grimmory instance name");
        status->add_flag("--json", jsonOutput_, "Emit JSON");
        status->callback([this]() { failOn(runStatus()); });

        auto* search = cmd->add_subcommand("search", "Search or browse a Grimmory OPDS catalog");
        search->add_option("query", query_, "Optional search query (omit to browse catalog)");
        search->add_option("--instance", instanceName_, "Configured Grimmory instance name");
        search->add_option("--page", page_, "Zero-based page number (default 0)")->default_val(0);
        search->add_option("--size", pageSize_, "Results per page (1..200, default 25)")
            ->default_val(25)
            ->check(CLI::Range(1U, 200U));
        search->add_flag("--json", jsonOutput_, "Emit JSON");
        search->callback([this]() { failOn(runSearch()); });

        auto* fetch = cmd->add_subcommand(
            "fetch", "Download a single book from Grimmory via OPDS and store it in YAMS");
        fetch->add_option("book_id", bookId_, "Numeric Grimmory book ID or acquisition URL")
            ->required();
        fetch->add_option("--instance", instanceName_, "Configured Grimmory instance name");
        fetch->add_option("--tags", cliTags_, "Additional comma/repeated tags to attach");
        fetch->add_option("--collection", collection_, "YAMS collection name");
        fetch->add_option("--max-bytes", maxBytes_, "Override download size cap in bytes");
        fetch->add_flag("--dry-run", dryRun_, "Download and verify hash without writing to YAMS");
        fetch->add_flag("--json", jsonOutput_, "Emit JSON");
        fetch->callback([this]() { failOn(runFetch()); });

        auto* sync = cmd->add_subcommand(
            "sync", "Ingest new books from a Grimmory OPDS catalog/search into YAMS");
        sync->add_option("--instance", instanceName_, "Configured Grimmory instance name");
        sync->add_option("--query", query_, "Optional OPDS query filter");
        sync->add_option("--limit", syncLimit_, "Maximum books to ingest in this run (default 25)")
            ->default_val(25)
            ->check(CLI::Range(1U, 10000U));
        sync->add_option("--page-size", pageSize_, "OPDS page size (1..200, default 25)")
            ->default_val(25)
            ->check(CLI::Range(1U, 200U));
        sync->add_option("--tags", cliTags_, "Additional tags to attach");
        sync->add_option("--collection", collection_, "YAMS collection name");
        sync->add_option("--max-bytes", maxBytes_, "Override per-book download size cap in bytes");
        sync->add_flag("--dry-run", dryRun_,
                       "List books that would be ingested without downloading");
        sync->add_flag("--json", jsonOutput_, "Emit JSON");
        sync->callback([this]() { failOn(runSync()); });
    }

    Result<void> execute() override { return {}; }

private:
    void failOn(const Result<void>& res) {
        if (!res) {
            throw CLI::RuntimeError(res.error().message, 1);
        }
    }

    Result<GrimmoryRegistryConfig> loadRegistry() const {
        const auto cfgPath = configPathOverride_.empty()
                                 ? yams::config::get_config_path()
                                 : std::filesystem::path(configPathOverride_);
        return loadGrimmoryConfig(cfgPath);
    }

    Result<GrimmoryInstanceConfig> resolveSelectedInstance() const {
        auto regRes = loadRegistry();
        if (!regRes) {
            return regRes.error();
        }
        return regRes.value().resolveInstance(instanceName_);
    }

    Result<void> runListInstances() const {
        auto regRes = loadRegistry();
        if (!regRes) {
            return regRes.error();
        }
        const auto& reg = regRes.value();
        if (jsonOutput_) {
            json arr = json::array();
            for (const auto& [name, inst] : reg.instances) {
                arr.push_back({
                    {"name", name},
                    {"default", name == reg.defaultInstance},
                    {"base_url", inst.baseUrl},
                    {"username", inst.username},
                    {"auth_source", !inst.passwordFile.empty()
                                        ? "password_file"
                                        : (!inst.passwordEnv.empty()
                                               ? "password_env"
                                               : (!inst.password.empty() ? "inline" : "none"))},
                    {"timeout_ms", inst.timeoutMs},
                    {"max_bytes", inst.maxBytes},
                    {"tags", inst.tags},
                });
            }
            std::cout << json{{"default_instance", reg.defaultInstance}, {"instances", arr}}.dump(2)
                      << '\n';
            return {};
        }

        if (reg.instances.empty()) {
            std::cout << "No Grimmory instances configured. Add [grimmory.instances.<name>] to "
                         "config.toml.\n";
            return {};
        }
        for (const auto& [name, inst] : reg.instances) {
            const bool isDef = (name == reg.defaultInstance);
            std::cout << (isDef ? "* " : "  ") << name << "  " << inst.baseUrl
                      << "  user=" << (inst.username.empty() ? "<unset>" : inst.username) << '\n';
        }
        return {};
    }

    Result<void> runStatus() const {
        auto instRes = resolveSelectedInstance();
        if (!instRes) {
            return instRes.error();
        }
        const auto& inst = instRes.value();
        GrimmoryOpdsClient client(inst);

        auto healthRes = client.healthcheck();
        auto feedRes = client.search("", 0, 1);

        if (jsonOutput_) {
            json out = {
                {"instance", inst.name},
                {"base_url", inst.baseUrl},
                {"healthcheck_ok", healthRes.has_value() && healthRes.value()},
                {"opds_ok", feedRes.has_value()},
            };
            if (!healthRes) {
                out["healthcheck_error"] = healthRes.error().message;
            }
            if (feedRes) {
                out["feed_title"] = feedRes.value().title;
                out["sample_entries"] = feedRes.value().entries.size();
            } else {
                out["opds_error"] = feedRes.error().message;
            }
            std::cout << out.dump(2) << '\n';
        } else {
            std::cout << "instance=" << inst.name << " url=" << inst.baseUrl
                      << " healthcheck=" << (healthRes ? "ok" : "error")
                      << " opds=" << (feedRes ? "ok" : "error") << '\n';
            if (!healthRes) {
                std::cerr << "  healthcheck error: " << healthRes.error().message << '\n';
            }
            if (!feedRes) {
                std::cerr << "  opds error: " << feedRes.error().message << '\n';
            }
        }
        if (!healthRes) {
            return healthRes.error();
        }
        if (!feedRes) {
            return feedRes.error();
        }
        return {};
    }

    Result<void> runSearch() const {
        auto instRes = resolveSelectedInstance();
        if (!instRes) {
            return instRes.error();
        }
        GrimmoryOpdsClient client(instRes.value());
        auto feedRes = client.search(query_, page_, pageSize_);
        if (!feedRes) {
            return feedRes.error();
        }
        const auto& feed = feedRes.value();

        if (jsonOutput_) {
            json entries = json::array();
            for (const auto& e : feed.entries) {
                entries.push_back(entryToJson(e));
            }
            std::cout << json{{"instance", instRes.value().name},
                              {"title", feed.title},
                              {"count", feed.entries.size()},
                              {"next_href", feed.nextHref},
                              {"entries", entries}}
                             .dump(2)
                      << '\n';
            return {};
        }

        for (const auto& e : feed.entries) {
            std::cout << "[" << e.bookId << "] " << e.title;
            if (!e.authors.empty()) {
                std::cout << " — " << joinStrings(e.authors, ", ");
            }
            if (!e.acquisitionType.empty()) {
                std::cout << " (" << e.acquisitionType << ")";
            }
            std::cout << '\n';
        }
        if (feed.entries.empty()) {
            std::cout << "(no matching books)\n";
        }
        return {};
    }

    Result<app::services::StoreDocumentResponse>
    storeBookInYams(const GrimmoryInstanceConfig& inst, const GrimmoryOpdsEntry& entry,
                    const GrimmoryDownloadedBook& book) const {
        auto initRes = cli_->ensureStorageInitialized();
        if (!initRes) {
            return initRes.error();
        }
        auto appCtx = cli_->getAppContext();
        if (!appCtx) {
            return Error{ErrorCode::NotInitialized, "failed to obtain YAMS AppContext"};
        }
        auto docSvc = app::services::makeDocumentService(*appCtx);
        if (!docSvc) {
            return Error{ErrorCode::NotInitialized, "failed to create DocumentService"};
        }

        app::services::StoreDocumentRequest req;
        req.content = book.bytes;
        req.name = buildGrimmoryDocumentName(inst.name, entry, book.mimeType);
        req.mimeType = book.mimeType;
        req.precomputedHash = book.sha256Hex;
        req.tags = mergeTags(inst, cliTags_);
        req.collection = collection_;
        req.metadata["source"] = "grimmory";
        req.metadata["grimmory.instance"] = inst.name;
        req.metadata["grimmory.book_id"] = !entry.bookId.empty() ? entry.bookId : book.bookId;
        if (!entry.atomId.empty()) {
            req.metadata["grimmory.atom_id"] = entry.atomId;
        }
        if (!entry.title.empty()) {
            req.metadata["grimmory.title"] = entry.title;
        }
        if (!entry.authors.empty()) {
            req.metadata["grimmory.authors"] = joinStrings(entry.authors, ", ");
        }
        if (!entry.updated.empty()) {
            req.metadata["grimmory.updated"] = entry.updated;
        }
        if (!entry.summary.empty()) {
            req.metadata["grimmory.summary"] = entry.summary.substr(0, 1024);
        }
        req.metadata["grimmory.mime"] = book.mimeType;
        return docSvc->store(req);
    }

    Result<void> runFetch() const {
        auto instRes = resolveSelectedInstance();
        if (!instRes) {
            return instRes.error();
        }
        const auto& inst = instRes.value();
        GrimmoryOpdsClient client(inst);

        auto bookRes = client.downloadBook(bookId_, {}, maxBytes_);
        if (!bookRes) {
            return bookRes.error();
        }
        const auto& book = bookRes.value();

        GrimmoryOpdsEntry entry;
        entry.bookId = book.bookId;
        entry.title = book.suggestedName;
        entry.acquisitionType = book.mimeType;

        std::string storedHash = book.sha256Hex;
        if (!dryRun_) {
            auto storeRes = storeBookInYams(inst, entry, book);
            if (!storeRes) {
                return storeRes.error();
            }
            storedHash = storeRes.value().hash;
        }

        if (jsonOutput_) {
            std::cout << json{{"instance", inst.name},      {"book_id", book.bookId},
                              {"bytes", book.bytes.size()}, {"sha256", storedHash},
                              {"mime", book.mimeType},      {"dry_run", dryRun_}}
                             .dump(2)
                      << '\n';
        } else {
            std::cout << (dryRun_ ? "[dry-run] " : "") << "fetched book " << book.bookId << " ("
                      << book.bytes.size() << " bytes, sha256=" << storedHash << ")\n";
        }
        return {};
    }

    Result<std::set<std::string>> existingBookIdsForInstance(std::string_view instanceName) const {
        std::set<std::string> ids;
        auto initRes = cli_->ensureStorageInitialized();
        if (!initRes) {
            return initRes.error();
        }
        auto repo = cli_->getMetadataRepository();
        if (!repo) {
            return Error{ErrorCode::NotInitialized, "failed to obtain YAMS MetadataRepository"};
        }
        metadata::DocumentQueryOptions queryOpts;
        queryOpts.tags = {"grimmory"};
        queryOpts.limit = 100000;
        auto docsRes = repo->queryDocuments(queryOpts);
        if (!docsRes) {
            return docsRes.error();
        }
        for (const auto& doc : docsRes.value()) {
            auto mdRes = repo->getAllMetadata(doc.id);
            if (!mdRes) {
                continue;
            }
            const auto& md = mdRes.value();
            auto instIt = md.find("grimmory.instance");
            auto bookIt = md.find("grimmory.book_id");
            if (instIt != md.end() && instIt->second.asString() == instanceName &&
                bookIt != md.end() && !bookIt->second.asString().empty()) {
                ids.insert(bookIt->second.asString());
            }
        }
        return ids;
    }

    Result<void> runSync() const {
        auto instRes = resolveSelectedInstance();
        if (!instRes) {
            return instRes.error();
        }
        const auto& inst = instRes.value();
        GrimmoryOpdsClient client(inst);

        std::set<std::string> alreadyIngested;
        if (!dryRun_) {
            auto existingRes = existingBookIdsForInstance(inst.name);
            if (!existingRes) {
                return existingRes.error();
            }
            alreadyIngested = std::move(existingRes.value());
        }

        std::uint32_t ingested = 0;
        std::uint32_t skipped = 0;
        std::uint32_t failed = 0;
        json items = json::array();

        std::uint32_t page = 0;
        std::string nextUrl;
        while (ingested < syncLimit_) {
            auto feedRes = nextUrl.empty() ? client.search(query_, page, pageSize_)
                                           : client.fetchFeedUrl(nextUrl);
            if (!feedRes) {
                return feedRes.error();
            }
            const auto& feed = feedRes.value();
            if (feed.entries.empty()) {
                break;
            }
            for (const auto& entry : feed.entries) {
                if (ingested >= syncLimit_) {
                    break;
                }
                if (alreadyIngested.contains(entry.bookId)) {
                    ++skipped;
                    continue;
                }
                const std::string target =
                    !entry.acquisitionHref.empty() ? entry.acquisitionHref : entry.bookId;
                if (dryRun_) {
                    items.push_back({{"book_id", entry.bookId},
                                     {"title", entry.title},
                                     {"status", "would_ingest"}});
                    ++ingested;
                    continue;
                }
                auto bookRes = client.downloadBook(target, entry.acquisitionType, maxBytes_);
                if (!bookRes) {
                    ++failed;
                    items.push_back({{"book_id", entry.bookId},
                                     {"title", entry.title},
                                     {"status", "download_failed"},
                                     {"error", bookRes.error().message}});
                    continue;
                }
                auto storeRes = storeBookInYams(inst, entry, bookRes.value());
                if (!storeRes) {
                    ++failed;
                    items.push_back({{"book_id", entry.bookId},
                                     {"title", entry.title},
                                     {"status", "store_failed"},
                                     {"error", storeRes.error().message}});
                    continue;
                }
                alreadyIngested.insert(entry.bookId);
                ++ingested;
                items.push_back({{"book_id", entry.bookId},
                                 {"title", entry.title},
                                 {"sha256", storeRes.value().hash},
                                 {"bytes", bookRes.value().bytes.size()},
                                 {"status", "ingested"}});
            }
            if (feed.nextHref.empty()) {
                break;
            }
            nextUrl = feed.nextHref;
            ++page;
        }

        if (jsonOutput_) {
            std::cout << json{{"instance", inst.name}, {"dry_run", dryRun_}, {"ingested", ingested},
                              {"skipped", skipped},    {"failed", failed},   {"items", items}}
                             .dump(2)
                      << '\n';
        } else {
            std::cout << (dryRun_ ? "[dry-run] " : "") << "grimmory sync (" << inst.name
                      << "): ingested=" << ingested << " skipped=" << skipped
                      << " failed=" << failed << '\n';
        }
        if (failed > 0) {
            return Error{ErrorCode::IOError,
                         "grimmory sync completed with " + std::to_string(failed) + " failure(s)"};
        }
        return {};
    }

    YamsCLI* cli_{nullptr};
    std::string configPathOverride_;
    std::string instanceName_;
    std::string query_;
    std::string bookId_;
    std::string collection_;
    std::vector<std::string> cliTags_;
    std::uint32_t page_{0};
    std::uint32_t pageSize_{25};
    std::uint32_t syncLimit_{25};
    std::uint64_t maxBytes_{0};
    bool dryRun_{false};
    bool jsonOutput_{false};
};

std::unique_ptr<ICommand> createGrimmoryCommand() {
    return std::make_unique<GrimmoryCommand>();
}

} // namespace yams::cli
