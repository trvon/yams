#include <spdlog/spdlog.h>
#include <algorithm>
#include <unordered_set>
#include <yams/app/services/services.hpp>
#include <yams/metadata/query_helpers.h>
#include <yams/vector/vector_database.h>
#ifdef YAMS_ENABLE_DAEMON_FEATURES
#include <yams/daemon/components/ResourceGovernor.h>
#endif

namespace yams::app::services {

class StatsServiceImpl : public IStatsService {
public:
    explicit StatsServiceImpl(const AppContext& ctx) : ctx_(ctx) {}

    Result<StatsResponse> getStats(const StatsRequest& req) override {
        try {
            StatsResponse response;

            // Get basic stats from content store
            if (ctx_.store) {
                auto storeStats = ctx_.store->getStats();
                response.totalObjects = storeStats.totalObjects;
                response.totalBytes = storeStats.totalBytes;
                response.deduplicationSavings = storeStats.deduplicatedBytes;
            }

            // Single scan of metadata repository for unique hashes and optional file type stats
            if (ctx_.metadataRepo) {
                auto docsResult = metadata::queryDocumentsByPattern(*ctx_.metadataRepo, "%");
                if (docsResult) {
                    const auto& docs = docsResult.value();
                    std::unordered_set<std::string> uniqueHashes;
                    uniqueHashes.reserve(docs.size());
                    std::unordered_map<std::string, FileTypeStats> typeMap;

                    for (const auto& doc : docs) {
                        uniqueHashes.insert(doc.sha256Hash);
                        if (req.fileTypes) {
                            std::string extension = getFileExtension(doc.fileName);
                            if (extension.empty()) {
                                extension = "(no extension)";
                            }

                            auto& stats = typeMap[extension];
                            stats.extension = extension;
                            stats.count++;
                            stats.totalBytes += doc.fileSize;
                        }
                    }
                    response.uniqueHashes = uniqueHashes.size();

                    if (req.fileTypes) {
                        response.fileTypes.reserve(typeMap.size());
                        for (auto& [ext, stats] : typeMap) {
                            response.fileTypes.push_back(std::move(stats));
                        }

                        std::sort(response.fileTypes.begin(), response.fileTypes.end(),
                                  [](const FileTypeStats& a, const FileTypeStats& b) {
                                      return a.count > b.count;
                                  });
                    }
                }
            }

            // Add additional verbose stats if requested
            if (req.verbose) {
                if (ctx_.metadataRepo) {
                    auto indexedRes = ctx_.metadataRepo->getDocumentCountByExtractionStatus(
                        metadata::ExtractionStatus::Success);
                    if (indexedRes) {
                        response.additionalStats["search_indexed_documents"] =
                            static_cast<std::uint64_t>(std::max<int64_t>(0, indexedRes.value()));
                    }
                }
                if (ctx_.vectorDatabase) {
                    response.additionalStats["vector_embeddings"] =
                        static_cast<std::uint64_t>(ctx_.vectorDatabase->getVectorCount());
                }
#ifdef YAMS_ENABLE_DAEMON_FEATURES
                // ResourceGovernor dynamic pool stats (IPC component)
                try {
                    auto stats = yams::daemon::ResourceGovernor::instance().poolStats("ipc");
                    response.additionalStats["pool_ipc_size"] =
                        static_cast<std::uint64_t>(stats.current_size);
                    response.additionalStats["pool_ipc_resizes"] =
                        static_cast<std::uint64_t>(stats.resize_events);
                    response.additionalStats["pool_ipc_rejected_on_cap"] =
                        static_cast<std::uint64_t>(stats.rejected_on_cap);
                    response.additionalStats["pool_ipc_throttled_on_cooldown"] =
                        static_cast<std::uint64_t>(stats.throttled_on_cooldown);
                } catch (...) {
                    // ignore if governor stats are unavailable
                }
#endif
            }

            return response;
        } catch (const std::exception& e) {
            return Error{ErrorCode::InternalError, std::string("Get stats failed: ") + e.what()};
        }
    }

private:
    AppContext ctx_;

    std::string getFileExtension(const std::string& filename) {
        auto pos = filename.find_last_of('.');
        if (pos != std::string::npos && pos < filename.length() - 1) {
            return filename.substr(pos);
        }
        return "";
    }
};

std::shared_ptr<IStatsService> makeStatsService(const AppContext& ctx) {
    return std::make_shared<StatsServiceImpl>(ctx);
}

} // namespace yams::app::services
