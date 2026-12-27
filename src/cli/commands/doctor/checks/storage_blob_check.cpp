#include <yams/cli/doctor/checks/storage_blob_check.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/common/hash_predicates.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/database.h>
#include <yams/storage/packed_storage_engine.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <optional>
#include <set>
#include <span>
#include <sstream>
#include <unordered_map>
#include <vector>

namespace yams::cli::doctor {

namespace {

struct ManifestLoadResult {
    enum class Status { Missing, Loaded, Corrupted };
    Status status{Status::Missing};
    std::vector<std::string> chunkHashes;
};

bool hasPackedSegments(const std::filesystem::path& packsDir) {
    std::error_code ec;
    if (!std::filesystem::exists(packsDir, ec) || !std::filesystem::is_directory(packsDir, ec)) {
        return false;
    }
    for (const auto& entry : std::filesystem::directory_iterator(packsDir, ec)) {
        if (entry.is_regular_file(ec) && entry.path().extension() == ".ypk") {
            return true;
        }
    }
    return false;
}

std::shared_ptr<yams::storage::IStorageEngine>
openReadOnlyStorageEngine(const DoctorContext& ctx, const std::filesystem::path& storageRoot) {
    yams::storage::StorageConfig looseCfg;
    looseCfg.basePath = storageRoot;
    looseCfg.readOnly = true;
    auto looseUnique = yams::storage::createStorageEngine(looseCfg);
    std::shared_ptr<yams::storage::IStorageEngine> engine(looseUnique.release());

    yams::daemon::DaemonConfig packedCfg;
    packedCfg.configFilePath = ctx.configPath();
    yams::daemon::ConfigResolver::resolveStoragePackedPolicy(packedCfg);
    if (packedCfg.packedStorage.enabled || hasPackedSegments(storageRoot / "packs")) {
        yams::storage::PackedStorageConfig pcfg;
        pcfg.basePath = storageRoot;
        pcfg.maxPackedObjectBytes = packedCfg.packedStorage.maxObjectBytes;
        pcfg.maxSegmentBytes = packedCfg.packedStorage.segmentBytes;
        pcfg.readOnly = true;
        engine = std::make_shared<yams::storage::PackedStorageEngine>(std::move(pcfg),
                                                                      std::move(engine));
    }
    return engine;
}

std::optional<std::string> verifyRawBlobBytes(std::span<const std::byte> rawBytes,
                                              const std::string& expectedHash) {
    std::string expectedLower = expectedHash;
    std::transform(expectedLower.begin(), expectedLower.end(), expectedLower.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    auto contentBytes = yams::storage::bytesForContentHash(rawBytes);
    if (!contentBytes) {
        if (yams::crypto::SHA256Hasher::hash(rawBytes) == expectedLower) {
            return std::nullopt;
        }
        return "CNRK decode failed: " + contentBytes.error().message;
    }
    const std::string actualHash =
        yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(contentBytes.value()));
    if (actualHash != expectedLower) {
        return "SHA-256 mismatch (got " + actualHash.substr(0, 16) + "...)";
    }
    return std::nullopt;
}

ManifestLoadResult
loadManifestChunkHashesViaEngine(const yams::storage::IStorageEngine& storageEngine,
                                 const std::string& docHash,
                                 const yams::manifest::ManifestManager& manifestManager) {
    if (docHash.size() < 3) {
        return {ManifestLoadResult::Status::Missing, {}};
    }
    const std::string manifestKey = docHash + ".manifest";
    auto rawRes = storageEngine.retrieve(manifestKey);
    if (!rawRes) {
        if (rawRes.error().code == ErrorCode::ChunkNotFound ||
            rawRes.error().code == ErrorCode::FileNotFound ||
            rawRes.error().code == ErrorCode::NotFound) {
            return {ManifestLoadResult::Status::Missing, {}};
        }
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    auto decoded = yams::storage::bytesForContentHash(rawRes.value());
    if (!decoded) {
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    auto parsed = manifestManager.deserialize(decoded.value());
    if (!parsed || !parsed.value().isValid()) {
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    ManifestLoadResult out{ManifestLoadResult::Status::Loaded, {}};
    out.chunkHashes.reserve(parsed.value().chunks.size());
    for (const auto& chunk : parsed.value().chunks) {
        out.chunkHashes.push_back(chunk.hash);
    }
    return out;
}

} // namespace

StorageBlobCheck::Result StorageBlobCheck::execute(const DoctorContext& ctx, bool verifyHashes) {
    Result r;
    namespace fs = std::filesystem;
    const bool doVerify = verifyHashes || ctx.deep();
    auto dataDir = ctx.dataDir();
    auto storageRoot = dataDir / "storage";
    auto objectsDir = storageRoot / "objects";
    auto packsDir = storageRoot / "packs";
    std::error_code ec;

    // ── Count & optionally verify storage objects (loose + packed, strictly read-only) ──
    std::set<std::string> objectHashes;
    std::shared_ptr<yams::storage::IStorageEngine> storageEngine;
    const bool hasLooseDir = fs::exists(objectsDir, ec) && fs::is_directory(objectsDir, ec);
    const bool hasPacks = hasPackedSegments(packsDir);
    if (hasLooseDir || hasPacks) {
        storageEngine = openReadOnlyStorageEngine(ctx, storageRoot);
    }

    auto verifyObjectViaEngine = [&](const std::string& key) {
        if (!doVerify || !yams::common::isSha256Hex(key) || !storageEngine) {
            return;
        }
        auto rawRes = storageEngine->retrieveRaw(key);
        if (!rawRes) {
            r.corruptedBlobs++;
            if (r.corruptedBlobDetails.size() < 50) {
                r.corruptedBlobDetails.push_back({key, rawRes.error().message});
            }
        } else if (auto err = verifyRawBlobBytes(rawRes.value().data, key)) {
            r.corruptedBlobs++;
            if (r.corruptedBlobDetails.size() < 50) {
                r.corruptedBlobDetails.push_back({key, *err});
            }
        } else {
            r.verifiedBlobs++;
        }
    };

    // 1. Loose objects: walk objectsDir directly so legacy/unsharded files are also counted.
    if (hasLooseDir) {
        for (fs::recursive_directory_iterator it(objectsDir, ec), end; !ec && it != end;
             it.increment(ec)) {
            std::error_code entryEc;
            if (!it->is_regular_file(entryEc) || entryEc) {
                continue;
            }
            const auto& entryPath = it->path();
            const std::string filename = entryPath.filename().string();
            if (filename.size() > 9 && filename.ends_with(".manifest")) {
                continue;
            }
            std::string hash = filename;
            auto parentName = entryPath.parent_path().filename().string();
            if (parentName.size() == 2 && entryPath.parent_path() != objectsDir) {
                hash = parentName + filename;
            }
            if (!objectHashes.insert(hash).second) {
                continue;
            }
            r.storageObjects++;
            const auto fsz = it->file_size(entryEc);
            if (!entryEc) {
                r.storageBytes += fsz;
            }
            verifyObjectViaEngine(hash);
        }
    }

    // 2. Packed objects: enumerate via read-only PackedStorageEngine (deduplicating against loose).
    if (hasPacks && storageEngine) {
        if (auto keysRes = storageEngine->list(); keysRes) {
            for (const auto& key : keysRes.value()) {
                if (key.size() > 9 && key.ends_with(".manifest")) {
                    continue;
                }
                if (!objectHashes.insert(key).second) {
                    continue;
                }
                r.storageObjects++;
                if (auto szRes = storageEngine->getBlockSize(key); szRes) {
                    r.storageBytes += szRes.value();
                }
                verifyObjectViaEngine(key);
            }
        }
    }

    yams::manifest::ManifestManager::Config manifestConfig;
    manifestConfig.enableCaching = false;
    yams::manifest::ManifestManager manifestManager(manifestConfig);
    std::unordered_map<std::string, ManifestLoadResult> manifestCache;
    auto getManifestChunks = [&](const std::string& docHash) -> const ManifestLoadResult& {
        auto it = manifestCache.find(docHash);
        if (it != manifestCache.end()) {
            return it->second;
        }
        if (!storageEngine) {
            auto [inserted, _] = manifestCache.emplace(
                docHash, ManifestLoadResult{ManifestLoadResult::Status::Missing, {}});
            return inserted->second;
        }
        auto [inserted, _] = manifestCache.emplace(
            docHash, loadManifestChunkHashesViaEngine(*storageEngine, docHash, manifestManager));
        return inserted->second;
    };

    // ── Count metadata documents and check blob existence ──
    bool dbAvailable = false;
    if (ctx.cli())
        try {
            auto db = ctx.cli()->getDatabase();
            dbAvailable = db && db->isOpen();
            if (dbAvailable) {
                // Count total documents
                auto stCountR = db->prepare("SELECT COUNT(*) FROM documents");
                if (stCountR) {
                    auto stCount = std::move(stCountR).value();
                    auto step = stCount.step();
                    if (step && step.value())
                        r.metadataDocuments = static_cast<uint64_t>(stCount.getInt64(0));
                }

                // Find documents whose sha256_hash has no corresponding CAS object or complete
                // manifest chunk set
                auto stDocsR = db->prepare("SELECT id, file_path, sha256_hash FROM documents WHERE "
                                           "sha256_hash IS NOT NULL "
                                           "AND extraction_status != 'orphaned' ORDER BY id");
                if (stDocsR) {
                    auto stDocs = std::move(stDocsR).value();
                    while (true) {
                        auto step = stDocs.step();
                        if (!step || !step.value())
                            break;

                        std::string hash = stDocs.getString(2);
                        if (hash.empty())
                            continue;

                        bool blobPresent = objectHashes.find(hash) != objectHashes.end();
                        if (!blobPresent) {
                            const auto& manifestRes = getManifestChunks(hash);
                            if (manifestRes.status == ManifestLoadResult::Status::Loaded) {
                                blobPresent = true;
                                for (const auto& chunkHash : manifestRes.chunkHashes) {
                                    if (objectHashes.find(chunkHash) == objectHashes.end()) {
                                        blobPresent = false;
                                        break;
                                    }
                                }
                            }
                        }

                        if (!blobPresent) {
                            r.missingBlobs++;
                            if (r.missingBlobDetails.size() < 50) {
                                r.missingBlobDetails.push_back({hash, stDocs.getString(1), hash});
                            }
                        }
                    }
                }
            }
        } catch (...) {
            spdlog::debug("Storage blob check: metadata document query failed");
        }

    // ── Detect orphaned storage objects (no corresponding metadata doc or manifest chunk) ──
    // Only meaningful when DB is available; all objects are treated as
    // potentially referenced when DB is missing.
    if (!objectHashes.empty() && dbAvailable) {
        try {
            auto db = ctx.cli()->getDatabase();
            if (db && db->isOpen()) {
                auto stHashR =
                    db->prepare("SELECT sha256_hash FROM documents WHERE sha256_hash IS NOT NULL");
                if (stHashR) {
                    std::set<std::string> referencedHashes;
                    bool anyCorruptedManifest = false;
                    auto stHash = std::move(stHashR).value();
                    while (true) {
                        auto step = stHash.step();
                        if (!step || !step.value())
                            break;
                        std::string h = stHash.getString(0);
                        if (!h.empty()) {
                            referencedHashes.insert(h);
                            const auto& manifestRes = getManifestChunks(h);
                            if (manifestRes.status == ManifestLoadResult::Status::Loaded) {
                                for (const auto& chunkHash : manifestRes.chunkHashes) {
                                    referencedHashes.insert(chunkHash);
                                }
                            } else if (manifestRes.status ==
                                       ManifestLoadResult::Status::Corrupted) {
                                anyCorruptedManifest = true;
                            }
                        }
                    }
                    if (anyCorruptedManifest) {
                        spdlog::warn("Storage blob check: suppressing orphan detection because "
                                     "one or more document manifests are corrupted");
                    } else {
                        for (const auto& oh : objectHashes) {
                            if (referencedHashes.find(oh) == referencedHashes.end()) {
                                r.orphanedBlobs++;
                                if (r.orphanedBlobDetails.size() < 50) {
                                    r.orphanedBlobDetails.push_back({oh, 0});
                                }
                            }
                        }
                    }
                }
            }
        } catch (...) {
            spdlog::debug("Storage blob check: orphan reference query failed");
        }
    }

    r.ok = (r.missingBlobs == 0 && r.orphanedBlobs == 0 && r.corruptedBlobs == 0);
    return r;
}

void StorageBlobCheck::render(std::ostream& os, const Result& r) {
    using namespace yams::cli::ui;

    if (r.storageObjects == 0 && r.metadataDocuments == 0) {
        os << "  " << status_ok("No storage blobs — corpus is empty.") << "\n";
        return;
    }

    os << "  " << status_ok("Storage objects: ") << format_number(r.storageObjects) << " objects";
    if (r.storageBytes > 0) {
        double mb = static_cast<double>(r.storageBytes) / (1024.0 * 1024.0);
        std::ostringstream s;
        s << std::fixed << std::setprecision(1) << mb << " MB";
        os << " (" << s.str() << ")";
    }
    os << "\n";

    if (r.metadataDocuments > 0)
        os << "  " << status_ok("Metadata documents: ") << format_number(r.metadataDocuments)
           << "\n";

    if (r.verifiedBlobs > 0) {
        os << "  " << status_ok("Deep-verified blobs: ") << format_number(r.verifiedBlobs) << "\n";
    }

    if (r.corruptedBlobs > 0) {
        os << "  " << status_error("Corrupted blobs (CRC/SHA-256 mismatch): ")
           << format_number(r.corruptedBlobs) << "\n";
        size_t show = std::min(r.corruptedBlobDetails.size(), size_t(5));
        for (size_t i = 0; i < show; ++i) {
            const auto& d = r.corruptedBlobDetails[i];
            os << "    " << colorize(d.sha256Hash.substr(0, 16) + "...", Ansi::DIM) << "  "
               << d.reason << "\n";
        }
    }

    if (r.missingBlobs > 0) {
        os << "  " << status_error("Missing blobs (metadata ref without CAS object): ")
           << format_number(r.missingBlobs) << "\n";
        size_t show = std::min(r.missingBlobDetails.size(), size_t(5));
        for (size_t i = 0; i < show; ++i) {
            const auto& d = r.missingBlobDetails[i];
            os << "    " << bullet(d.filePath)
               << "  hash: " << colorize(d.sha256Hash.substr(0, 16) + "...", Ansi::DIM) << "\n";
        }
    }

    if (r.orphanedBlobs > 0) {
        os << "  " << status_warning("Orphaned objects (CAS without metadata ref): ")
           << format_number(r.orphanedBlobs) << "\n";
    }

    if (r.ok)
        os << "  " << status_ok("Storage blob integrity: OK") << "\n";
    else
        os << "  " << status_error("Storage blob integrity: ISSUES DETECTED") << "\n";
}

} // namespace yams::cli::doctor
