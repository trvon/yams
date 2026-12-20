#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <vector>
#include <yams/app/services/retrieval_service.h>
#include <yams/app/services/services.hpp>
#include <yams/cli/command.h>
#include <yams/cli/content_slice_options.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/hash_predicates.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/extraction/html_text_extractor.h>
#include <yams/extraction/text_extractor.h>
#include <yams/profiling.h>

namespace yams::cli {

class CatCommand : public ICommand {
public:
    std::string getName() const override { return "cat"; }

    std::string getDescription() const override { return "Display document content to stdout"; }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("cat", getDescription());
        if (cli_)
            cli_->registerReadOptions(*cmd);

        auto* selector = cmd->add_option_group("Content selector");
        selector->require_option(1, 1);
        selector->add_option("target", target_, "Document hash or path to display")
            ->type_name("HASH|PATH");
        selector->add_option("--name", name_, "Document name or path to display");
        auto* hashOpt =
            selector->add_option("--hash", hash_, "Document hash or unambiguous hash prefix")
                ->check(CLI::Validator(
                    [](const std::string& value) {
                        return yams::common::looksLikePartialHashArgument(value)
                                   ? std::string{}
                                   : "Expected 6 to 64 hexadecimal characters";
                    },
                    "HASH"));
        // Disambiguation flags: select newest/oldest/specific version when multiple matches exist
        auto* latestOpt = cmd->add_flag(
            "--latest", getLatest_,
            "Select the most recently indexed match when multiple documents share the same name");
        auto* oldestOpt =
            cmd->add_flag(
                   "--oldest", getOldest_,
                   "Select the oldest indexed match when multiple documents share the same name")
                ->excludes(latestOpt);
        cmd->add_option("--version", version_,
                        "Select a specific 1-based version number of a named document")
            ->check(CLI::PositiveNumber)
            ->excludes(latestOpt)
            ->excludes(oldestOpt)
            ->excludes(hashOpt);

        // Add flag for raw content output
        cmd->add_flag("--raw", raw_, "Output raw content without text extraction");
        cmd->add_flag("--json", jsonOutput_, "Output document content and metadata as JSON");
        formatOpt_ = cmd->add_option("--format", format_, "Output format: raw, text, json")
                         ->default_val("raw")
                         ->check(CLI::IsMember({"raw", "text", "json"}));
        cmd->add_option("--max-bytes", maxBytes_, "Maximum content bytes to output (0: unlimited)")
            ->check(CLI::NonNegativeNumber);
        registerContentSliceOptions(*cmd, slice_);

        // No output option - cat always goes to stdout
        // This is intentional for piping and viewing content directly

        cmd->callback([this]() {
            auto result = execute();
            if (!result) {
                std::cerr << "error: " << result.error().message << "\n";
                throw CLI::RuntimeError(1);
            }
        });
    }

    Result<void> execute() override {
        const bool jsonMode = jsonOutput_ || format_ == "json" || (cli_ && cli_->getJsonOutput());
        OutputBudget outputBudget(std::cout, cli_ && !jsonMode ? cli_->outputBudgetChars() : 0);
        YAMS_ZONE_SCOPED_N("CatCommand::execute");

        try {
            std::optional<std::string> hashCandidate;

            if (!hash_.empty()) {
                hashCandidate = hash_;
            } else if (!target_.empty() && name_.empty()) {
                if (yams::common::looksLikePartialHashArgument(target_)) {
                    hashCandidate = target_;
                } else {
                    name_ = target_;
                }
            }

            yams::daemon::ClientConfig daemonCfg;
            daemonCfg.executor = getExecutor();
            if (cli_->hasExplicitDataDir()) {
                daemonCfg.dataDir = cli_->getDataPath();
            }
            auto daemonPlanRes = yams::cli::prepare_cli_daemon_client_plan(
                daemonCfg, yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback);
            if (!daemonPlanRes) {
                return daemonPlanRes.error();
            }
            auto daemonPlan = std::move(daemonPlanRes.value());
            if (daemonPlan.usedInProcessFallback) {
                spdlog::info("cat: socket transport unavailable; using in-process transport: {}",
                             daemonPlan.fallbackReason);
            }

            yams::app::services::RetrievalService rsvc;
            yams::app::services::RetrievalOptions ropts;
            ropts.requestTimeoutMs = 60000;
            yams::cli::apply_cli_daemon_plan_to_retrieval_options(daemonPlan, ropts);

            // An unindexed file on disk: print it as is.
            auto catLocalFile = [&]() -> Result<void> {
                std::ifstream file(name_, std::ios::binary);
                if (!file)
                    return Error{ErrorCode::IOError, "cannot read " + name_};
                std::string content;
                if (maxBytes_ != 0 && !slice_.active()) {
                    content.resize(static_cast<std::size_t>(
                        std::min<std::uint64_t>(maxBytes_, std::filesystem::file_size(name_))));
                    file.read(content.data(), static_cast<std::streamsize>(content.size()));
                    content.resize(static_cast<std::size_t>(file.gcount()));
                } else {
                    content.assign(std::istreambuf_iterator<char>(file), {});
                }
                const auto sliced = sliceContent(content, slice_, maxBytes_);
                if (jsonMode) {
                    nlohmann::json out{{"hash", ""},
                                       {"name", name_},
                                       {"content", sliced},
                                       {"size", sliced.size()}};
                    std::cout << out.dump(2, ' ', false, nlohmann::json::error_handler_t::replace)
                              << '\n';
                } else {
                    std::cout << sliced;
                }
                return Result<void>();
            };

            auto renderResponse = [&](const yams::daemon::GetResponse& resp) -> Result<void> {
                if (!resp.hasContent) {
                    return Error{ErrorCode::NotFound, "Document content not found"};
                }
                const auto content = sliceContent(resp.content, slice_, maxBytes_);
                if (jsonMode) {
                    nlohmann::json out{{"hash", resp.hash},
                                       {"name", resp.name.empty() ? name_ : resp.name},
                                       {"content", content},
                                       {"size", content.size()}};
                    std::cout << out.dump(2, ' ', false, nlohmann::json::error_handler_t::replace)
                              << '\n';
                } else {
                    std::cout.write(content.data(), static_cast<std::streamsize>(content.size()));
                    noteOutputResult(std::cout);
                }
                return Result<void>();
            };

            if (version_ > 0 && hashCandidate.has_value()) {
                return Error{ErrorCode::InvalidArgument,
                             "--version cannot be combined with a hash selector"};
            }

            const bool formatExplicit = formatOpt_ && formatOpt_->count() > 0;
            bool effectiveRaw = raw_;
            bool effectiveExtract = !raw_;
            if (formatExplicit) {
                if (format_ == "raw") {
                    effectiveRaw = true;
                    effectiveExtract = false;
                } else if (format_ == "text" && !raw_) {
                    effectiveRaw = false;
                    effectiveExtract = true;
                }
            }

            yams::app::services::GetOptions dreq;
            dreq.raw = effectiveRaw;
            dreq.extract = effectiveExtract;
            dreq.latest = getLatest_;
            dreq.oldest = getOldest_;
            dreq.version = version_;
            dreq.maxBytes = slice_.active() ? 0 : maxBytes_;

            if (hashCandidate) {
                std::string candidate = *hashCandidate;
                if (candidate.size() != 64) {
                    auto resolved =
                        rsvc.resolveHashPrefix(candidate, getOldest_, getLatest_, ropts);
                    if (!resolved)
                        return resolved.error();
                    candidate = resolved.value();
                }
                if (candidate.size() != 64) {
                    return Error{ErrorCode::InvalidArgument,
                                 "Invalid hash value provided (expected 64 hex characters)."};
                }
                dreq.hash = candidate;
            } else if (!name_.empty()) {
                dreq.name = name_;
                dreq.byName = true;

                if (version_ == 0) {
                    const bool needExplicitGetMode =
                        effectiveRaw || (formatExplicit && format_ == "text");
                    auto smart = rsvc.getByNameSmart(name_, getOldest_, !needExplicitGetMode,
                                                     /*useSession=*/false, std::string{}, ropts);
                    if (smart) {
                        if (!needExplicitGetMode) {
                            return renderResponse(smart.value());
                        }
                        if (!smart.value().hash.empty()) {
                            dreq.hash = smart.value().hash;
                            dreq.byName = false;
                        }
                    } else if (!yams::cli::is_transport_failure(smart.error())) {
                        // A name that matched nothing or several documents is final; the
                        // generic by-name get would pick the newest of several matches.
                        if (smart.error().code == ErrorCode::NotFound &&
                            std::filesystem::exists(name_)) {
                            return catLocalFile();
                        }
                        return smart.error();
                    } else {
                        spdlog::debug("cat: getByNameSmart transport failure ({})",
                                      smart.error().message);
                    }
                }
            } else {
                return Error{ErrorCode::InvalidArgument, "No document specified"};
            }

            Result<yams::daemon::GetResponse> gres(Error{ErrorCode::Unknown, "uninitialized"});
            {
                CliPerfTraceScope callScope("cat.daemon_call", "ok");
                gres = rsvc.get(dreq, ropts);
                if (!gres) {
                    callScope.setNote("error");
                }
            }
            if (!gres) {
                if (version_ == 0 && !name_.empty() && std::filesystem::exists(name_)) {
                    return catLocalFile();
                }
                return gres.error();
            }

            return renderResponse(gres.value());

        } catch (const std::exception& e) {
            return Error{ErrorCode::Unknown, std::string("Unexpected error: ") + e.what()};
        }
    }

private:
    YamsCLI* cli_ = nullptr;
    std::string hash_;
    std::string name_;
    std::string target_;
    ContentSliceOptions slice_;
    std::uint64_t maxBytes_{0};
    bool raw_ = false; // Flag to output raw content without text extraction
    CLI::Option* formatOpt_ = nullptr;
    bool jsonOutput_ = false;
    std::string format_ = "raw";
    bool getLatest_ = false; // When ambiguous, select newest
    bool getOldest_ = false; // When ambiguous, select oldest
    uint64_t version_ = 0;   // 1-based version number (0 = unset)
};

// Factory function
std::unique_ptr<ICommand> createCatCommand() {
    return std::make_unique<CatCommand>();
}

} // namespace yams::cli
