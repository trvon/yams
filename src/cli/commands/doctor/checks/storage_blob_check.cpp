#include <yams/cli/doctor/checks/storage_blob_check.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/database.h>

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

std::string reconstructObjectHash(const std::filesystem::path& objectsDir,
                                  const std::filesystem::path& objectPath) {
    std::error_code ec;
    const auto relative = std::filesystem::relative(objectPath, objectsDir, ec);
    if (ec || relative.empty()) {
        return objectPath.filename().string();
    }
    std::string hash;
    for (const auto& part : relative) {
        hash += part.string();
    }
    return hash;
}

struct ManifestLoadResult {
    enum class Status { Missing, Loaded, Corrupted };
    Status status{Status::Missing};
    std::vector<std::string> chunkHashes;
};

ManifestLoadResult loadManifestChunkHashes(const std::filesystem::path& manifestsDir,
                                           const std::string& docHash,
                                           const yams::manifest::ManifestManager& manifestManager) {
    if (docHash.size() < 3) {
        return {ManifestLoadResult::Status::Missing, {}};
    }
    const auto manifestPath =
        manifestsDir / docHash.substr(0, 2) / (docHash.substr(2) + ".manifest");
    std::error_code ec;
    const bool exists = std::filesystem::exists(manifestPath, ec);
    if (ec) {
        spdlog::warn("Storage blob check: failed to stat manifest for {}: {}", docHash.substr(0, 8),
                     ec.message());
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    if (!exists) {
        return {ManifestLoadResult::Status::Missing, {}};
    }
    if (!std::filesystem::is_regular_file(manifestPath, ec) || ec) {
        spdlog::warn("Storage blob check: manifest path is not a regular file for {}",
                     docHash.substr(0, 8));
        return {ManifestLoadResult::Status::Corrupted, {}};
    }

    std::ifstream file(manifestPath, std::ios::binary | std::ios::ate);
    if (!file) {
        spdlog::warn("Storage blob check: failed to open manifest for {}", docHash.substr(0, 8));
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    const auto fileSize = file.tellg();
    if (fileSize <= 0) {
        spdlog::warn("Storage blob check: empty or unreadable manifest for {}",
                     docHash.substr(0, 8));
        return {ManifestLoadResult::Status::Corrupted, {}};
    }
    file.seekg(0, std::ios::beg);

    std::vector<std::byte> rawBytes(static_cast<size_t>(fileSize));
    file.read(reinterpret_cast<char*>(rawBytes.data()), fileSize);
    if (!file) {
        spdlog::warn("Storage blob check: failed to read manifest for {}", docHash.substr(0, 8));
        return {ManifestLoadResult::Status::Corrupted, {}};
    }

    std::vector<std::byte> manifestBytes;
    std::span<const std::byte> payloadSpan(rawBytes.data(), rawBytes.size());
    if (yams::compression::CompressionHeader::parse(payloadSpan).has_value()) {
        auto decoded = yams::compression::decodeFramedPayload(payloadSpan);
        if (!decoded) {
            spdlog::warn("Storage blob check: failed to decode compressed manifest for {}: {}",
                         docHash.substr(0, 8), decoded.error().message);
            return {ManifestLoadResult::Status::Corrupted, {}};
        }
        manifestBytes = std::move(decoded).value();
        payloadSpan = std::span<const std::byte>(manifestBytes.data(), manifestBytes.size());
    }

    auto manifest = manifestManager.deserialize(payloadSpan);
    if (!manifest || !manifest.value().isValid()) {
        spdlog::warn("Storage blob check: invalid or corrupted manifest for {}: {}",
                     docHash.substr(0, 8),
                     manifest ? "manifest failed validation" : manifest.error().message);
        return {ManifestLoadResult::Status::Corrupted, {}};
    }

    std::vector<std::string> chunkHashes;
    chunkHashes.reserve(manifest.value().chunks.size());
    for (const auto& chunk : manifest.value().chunks) {
        if (chunk.hash.empty()) {
            spdlog::warn("Storage blob check: manifest for {} contains empty chunk hash",
                         docHash.substr(0, 8));
            return {ManifestLoadResult::Status::Corrupted, {}};
        }
        chunkHashes.push_back(chunk.hash);
    }
    return {ManifestLoadResult::Status::Loaded, std::move(chunkHashes)};
}

bool isHexSha256(std::string_view hash) noexcept {
    return hash.size() == 64 &&
           std::ranges::all_of(hash, [](unsigned char c) { return std::isxdigit(c) != 0; });
}

std::optional<std::string> verifyBlobContent(const std::filesystem::path& objectPath,
                                             const std::string& expectedHash) {
    std::ifstream file(objectPath, std::ios::binary | std::ios::ate);
    if (!file) {
        return std::string("failed to open object file");
    }
    const auto fileSize = file.tellg();
    if (fileSize < 0) {
        return std::string("failed to determine object file size");
    }
    file.seekg(0, std::ios::beg);

    std::vector<std::byte> rawBytes(static_cast<size_t>(fileSize));
    if (fileSize > 0) {
        file.read(reinterpret_cast<char*>(rawBytes.data()), fileSize);
        if (!file) {
            return std::string("failed to read object file");
        }
    }

    std::vector<std::byte> decodedPayload;
    std::span<const std::byte> contentSpan(rawBytes.data(), rawBytes.size());

    std::string expectedLower = expectedHash;
    std::transform(expectedLower.begin(), expectedLower.end(), expectedLower.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    // Any blob starting with the CNRK magic should decode cleanly via decodeFramedPayload()
    // (which validates header fields, compressed/uncompressed sizes, and both CRC32 checksums).
    // If decode fails, check whether the raw bytes themselves match expectedHash so an
    // uncompressed blob whose literal content begins with "CNRK" does not false-positive.
    bool hasCnrkMagic = false;
    if (rawBytes.size() >= sizeof(uint32_t)) {
        uint32_t magic = 0;
        std::memcpy(&magic, rawBytes.data(), sizeof(magic));
        hasCnrkMagic = (magic == yams::compression::CompressionHeader::MAGIC);
    }
    if (hasCnrkMagic) {
        auto decoded = yams::compression::decodeFramedPayload(contentSpan);
        if (!decoded) {
            const std::string rawHash = yams::crypto::SHA256Hasher::hash(contentSpan);
            if (rawHash == expectedLower) {
                return std::nullopt;
            }
            return "CNRK decode failed: " + decoded.error().message;
        }
        decodedPayload = std::move(decoded).value();
        contentSpan = std::span<const std::byte>(decodedPayload.data(), decodedPayload.size());
    }

    const std::string actualHash = yams::crypto::SHA256Hasher::hash(contentSpan);
    if (actualHash != expectedLower) {
        return "SHA-256 mismatch (got " + actualHash.substr(0, 16) + "...)";
    }
    return std::nullopt;
}

} // namespace

StorageBlobCheck::Result StorageBlobCheck::execute(const DoctorContext& ctx, bool verifyHashes) {
    Result r;
    namespace fs = std::filesystem;
    const bool doVerify = verifyHashes || ctx.deep();
    auto dataDir = ctx.dataDir();
    auto objectsDir = dataDir / "storage" / "objects";
    auto manifestsDir = dataDir / "storage" / "manifests";
    std::error_code ec;

    // ── Count storage objects from filesystem ──
    std::set<std::string> objectHashes;
    if (fs::exists(objectsDir, ec)) {
        for (const auto& entry : fs::recursive_directory_iterator(objectsDir, ec)) {
            if (ec)
                break;
            if (entry.is_regular_file()) {
                r.storageObjects++;
                std::error_code sizeEc;
                auto sz = entry.file_size(sizeEc);
                if (!sizeEc)
                    r.storageBytes += sz;
                const std::string objHash = reconstructObjectHash(objectsDir, entry.path());
                objectHashes.insert(objHash);
                if (doVerify && isHexSha256(objHash)) {
                    if (auto err = verifyBlobContent(entry.path(), objHash)) {
                        r.corruptedBlobs++;
                        if (r.corruptedBlobDetails.size() < 50) {
                            r.corruptedBlobDetails.push_back({objHash, *err});
                        }
                    } else {
                        r.verifiedBlobs++;
                    }
                }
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
        auto [inserted, _] = manifestCache.emplace(
            docHash, loadManifestChunkHashes(manifestsDir, docHash, manifestManager));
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
