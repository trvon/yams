#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <system_error>
#include <vector>

#include <spdlog/spdlog.h>

#include <yams/api/content_store.h>
#include <yams/api/content_store_builder.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/storage/compressed_storage_engine.h>
#include <yams/storage/storage_engine.h>

namespace fs = std::filesystem;

namespace {

struct CorpusDoc {
    std::string name;
    std::vector<std::byte> bytes;
};

std::vector<std::byte> makeHighEntropyPayload(std::size_t size, uint64_t seed) {
    std::vector<std::byte> out(size);
    uint64_t state = seed ^ 0x9e3779b97f4a7c15ULL;
    for (std::size_t i = 0; i < size; ++i) {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        out[i] = static_cast<std::byte>((state * 0x2545F4914F6CDD1DULL) >> 56);
    }
    return out;
}

std::vector<std::byte> makeSyntheticJsonDoc(std::size_t targetSize, std::size_t docIndex) {
    std::ostringstream oss;
    oss << "{\"dataset\":\"yams_pareto\",\"doc_id\":" << docIndex << ",\"records\":[";
    std::size_t row = 0;
    while (static_cast<std::size_t>(oss.tellp()) < targetSize) {
        if (row > 0) {
            oss << ',';
        }
        oss << "{\"id\":" << row << ",\"path\":\"src/search/component_" << (row % 17)
            << ".cpp\",\"status\":\"" << ((row % 3 == 0) ? "indexed" : "cached")
            << "\",\"tokens\":" << (120 + (row * 13) % 400) << ",\"tags\":[\"cpp\",\"yams\",\"cas\""
            << ((row % 2 == 0) ? ",\"hot\"" : ",\"cold\"") << "]}";
        ++row;
    }
    oss << "]}";
    const auto str = oss.str();
    std::vector<std::byte> out(str.size());
    std::memcpy(out.data(), str.data(), str.size());
    return out;
}

std::vector<std::byte> makeSyntheticMarkdownDoc(std::size_t targetSize, std::size_t docIndex) {
    std::ostringstream oss;
    oss << "# Architecture Notes " << docIndex << "\n\n";
    std::size_t sec = 0;
    while (static_cast<std::size_t>(oss.tellp()) < targetSize) {
        oss << "## Section " << sec << ": Content-Addressed Storage Pipeline\n\n"
            << "YAMS chunks incoming documents with a content-defined Gear-hash chunker and "
               "stores unique blocks under their SHA-256 digest. Single-chunk objects bypass "
               "manifest reconstruction on read, while Zstandard framing attaches CRC32 "
               "checksums for both compressed and uncompressed payloads.\n\n"
            << "- Stage " << sec << ".1: ingest validation and hash calculation\n"
            << "- Stage " << sec << ".2: magic-byte incompressible skip check\n"
            << "- Stage " << sec << ".3: Zstandard compression and framed storage\n\n";
        ++sec;
    }
    const auto str = oss.str();
    std::vector<std::byte> out(str.size());
    std::memcpy(out.data(), str.data(), str.size());
    return out;
}

std::vector<std::byte> makeSyntheticCppDoc(std::size_t targetSize, std::size_t docIndex) {
    std::ostringstream oss;
    oss << "#pragma once\n#include <cstdint>\n#include <span>\n#include <vector>\n\n"
        << "namespace yams::bench::doc_" << docIndex << " {\n";
    std::size_t fn = 0;
    while (static_cast<std::size_t>(oss.tellp()) < targetSize) {
        oss << "inline uint64_t computeMetric_" << fn
            << "(std::span<const uint8_t> buf, uint64_t seed) noexcept {\n"
            << "    uint64_t acc = seed ^ 0x517cc1b727220a95ULL;\n"
            << "    for (std::size_t i = 0; i < buf.size(); ++i) {\n"
            << "        acc = (acc * 1099511628211ULL) ^ static_cast<uint64_t>(buf[i]);\n"
            << "    }\n"
            << "    return acc;\n"
            << "}\n\n";
        ++fn;
    }
    oss << "} // namespace\n";
    const auto str = oss.str();
    std::vector<std::byte> out(str.size());
    std::memcpy(out.data(), str.data(), str.size());
    return out;
}

std::vector<CorpusDoc> buildMixedCorpus() {
    std::vector<CorpusDoc> docs;

    // 1. Real C++ source files from the repo when available (up to ~1.5 MiB).
    constexpr std::size_t kCppTargetBytes = 1536 * 1024;
    std::size_t cppBytes = 0;
    std::vector<fs::path> candidateDirs = {"src/storage", "src/compression", "src/api",
                                           "src/manifest", "include/yams/storage"};
    std::vector<fs::path> sourceFiles;
    for (const auto& dir : candidateDirs) {
        std::error_code ec;
        if (!fs::exists(dir, ec) || !fs::is_directory(dir, ec)) {
            continue;
        }
        for (const auto& entry : fs::directory_iterator(dir, ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            const auto ext = entry.path().extension().string();
            if (ext == ".cpp" || ext == ".h" || ext == ".hpp") {
                sourceFiles.push_back(entry.path());
            }
        }
    }
    std::sort(sourceFiles.begin(), sourceFiles.end());

    for (const auto& path : sourceFiles) {
        if (cppBytes >= kCppTargetBytes) {
            break;
        }
        std::ifstream in(path, std::ios::binary | std::ios::ate);
        if (!in) {
            continue;
        }
        const auto sz = static_cast<std::size_t>(in.tellg());
        if (sz < 2048 || sz > 262144) {
            continue;
        }
        in.seekg(0);
        std::vector<std::byte> buf(sz);
        if (!in.read(reinterpret_cast<char*>(buf.data()), static_cast<std::streamsize>(sz))) {
            continue;
        }
        cppBytes += sz;
        docs.push_back(CorpusDoc{.name = path.filename().string(), .bytes = std::move(buf)});
    }

    // Fallback synthetic C++ if run outside the repo root.
    if (cppBytes < 256 * 1024) {
        const std::array<std::size_t, 6> sizes = {8192, 16384, 32768, 49152, 98304, 131072};
        for (std::size_t i = 0; i < sizes.size(); ++i) {
            docs.push_back(CorpusDoc{.name = "synthetic_" + std::to_string(i) + ".cpp",
                                     .bytes = makeSyntheticCppDoc(sizes[i], i)});
        }
    }

    // 2. JSON & Markdown documents (~600 KiB).
    const std::array<std::size_t, 6> textSizes = {4096, 12288, 24576, 49152, 98304, 131072};
    for (std::size_t i = 0; i < textSizes.size(); ++i) {
        docs.push_back(CorpusDoc{.name = "doc_" + std::to_string(i) + ".json",
                                 .bytes = makeSyntheticJsonDoc(textSizes[i], i)});
        docs.push_back(CorpusDoc{.name = "doc_" + std::to_string(i) + ".md",
                                 .bytes = makeSyntheticMarkdownDoc(textSizes[i], i)});
    }

    // 3. Incompressible blobs: PNG-header, ZIP-header, JPEG-header, and pure high-entropy (~640
    // KiB).
    const std::array<std::size_t, 4> binSizes = {16384, 32768, 65536, 131072};
    for (std::size_t i = 0; i < binSizes.size(); ++i) {
        auto png = makeHighEntropyPayload(binSizes[i], 0x1000 + i);
        const uint8_t pngMagic[8] = {0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A};
        std::memcpy(png.data(), pngMagic, sizeof(pngMagic));
        docs.push_back(
            CorpusDoc{.name = "image_" + std::to_string(i) + ".png", .bytes = std::move(png)});

        auto raw = makeHighEntropyPayload(binSizes[i], 0x2000 + i);
        if (i % 2 == 0) {
            const uint8_t zipMagic[4] = {'P', 'K', 0x03, 0x04};
            std::memcpy(raw.data(), zipMagic, sizeof(zipMagic));
            docs.push_back(CorpusDoc{.name = "archive_" + std::to_string(i) + ".zip",
                                     .bytes = std::move(raw)});
        } else {
            docs.push_back(
                CorpusDoc{.name = "random_" + std::to_string(i) + ".bin", .bytes = std::move(raw)});
        }
    }

    return docs;
}

uint64_t directoryDiskBytes(const fs::path& dir) {
    uint64_t total = 0;
    std::error_code ec;
    if (!fs::exists(dir, ec)) {
        return 0;
    }
    for (const auto& entry : fs::recursive_directory_iterator(dir, ec)) {
        if (entry.is_regular_file(ec)) {
            total += entry.file_size(ec);
        }
    }
    return total;
}

double percentileUs(std::vector<double> samples, double pct) {
    if (samples.empty()) {
        return 0.0;
    }
    std::sort(samples.begin(), samples.end());
    const double idx = (pct / 100.0) * static_cast<double>(samples.size() - 1);
    const auto lo = static_cast<std::size_t>(idx);
    const auto hi = std::min(lo + 1, samples.size() - 1);
    const double frac = idx - static_cast<double>(lo);
    return samples[lo] * (1.0 - frac) + samples[hi] * frac;
}

struct SweepRow {
    uint8_t level = 0;
    std::size_t chunkKb = 0;
    double ratio = 0.0;
    double ingestMBps = 0.0;
    double retrieveP50Us = 0.0;
    double retrieveP95Us = 0.0;
    double passthroughP50Us = 0.0;
    double passthroughP95Us = 0.0;
};

SweepRow runPoint(const std::vector<CorpusDoc>& corpus, uint8_t level, std::size_t chunkSize) {
    const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
    const fs::path tempDir =
        fs::temp_directory_path() / ("yams_pareto_l" + std::to_string(level) + "_c" +
                                     std::to_string(chunkSize) + "_" + std::to_string(stamp));
    fs::create_directories(tempDir);
    struct TempDirGuard {
        fs::path path;
        ~TempDirGuard() {
            std::error_code ec;
            fs::remove_all(path, ec);
        }
    } tempDirGuard{tempDir};

    SweepRow row{};
    row.level = level;
    row.chunkKb = chunkSize / 1024;

    {
        yams::storage::StorageConfig storageCfg{.basePath = tempDir, .enableCompression = false};
        auto baseStorage = yams::storage::createStorageEngine(storageCfg);
        auto baseShared = std::shared_ptr<yams::storage::IStorageEngine>(baseStorage.release());

        yams::storage::CompressedStorageEngine::Config compCfg;
        compCfg.enableCompression = true;
        compCfg.compressExisting = false;
        compCfg.asyncCompression = false;
        compCfg.compressionThreshold = 0;
        compCfg.policyRules.neverCompressBelow = 1024;
        compCfg.policyRules.defaultZstdLevel = level;

        auto compressedStorage = std::make_shared<yams::storage::CompressedStorageEngine>(
            std::move(baseShared), compCfg);

        auto storeRes = yams::api::ContentStoreBuilder()
                            .withStoragePath(tempDir)
                            .withStorageEngine(compressedStorage)
                            .withChunkSize(chunkSize)
                            .withCompression(true)
                            .withCompressionLevel(level)
                            .withDeduplication(true)
                            .build();
        if (!storeRes) {
            std::cerr << "Failed to build ContentStore: " << storeRes.error().message << "\n";
            std::error_code ec;
            fs::remove_all(tempDir, ec);
            return row;
        }
        auto store = std::move(storeRes).value();

        // 1. Ingest benchmark
        std::vector<std::string> hashes;
        hashes.reserve(corpus.size());
        uint64_t logicalBytes = 0;

        const auto ingestStart = std::chrono::steady_clock::now();
        for (const auto& doc : corpus) {
            auto r = store->storeBytes(std::span<const std::byte>(doc.bytes));
            if (!r) {
                std::cerr << "storeBytes failed for " << doc.name << ": " << r.error().message
                          << "\n";
                continue;
            }
            hashes.push_back(r.value().contentHash);
            logicalBytes += doc.bytes.size();
        }
        const auto ingestEnd = std::chrono::steady_clock::now();
        const double ingestSec = std::chrono::duration<double>(ingestEnd - ingestStart).count();
        row.ingestMBps = ingestSec > 0.0
                             ? (static_cast<double>(logicalBytes) / (1024.0 * 1024.0)) / ingestSec
                             : 0.0;

        // 2. Compression ratio (logical bytes / actual on-disk CAS objects bytes)
        const uint64_t onDiskBytes = directoryDiskBytes(tempDir / "objects");
        row.ratio = onDiskBytes > 0
                        ? static_cast<double>(logicalBytes) / static_cast<double>(onDiskBytes)
                        : 0.0;

        // 3. Standard retrieve (decompressed) p50/p95 across 3 passes
        constexpr int kRetrievePasses = 3;
        std::vector<double> retrieveSamplesUs;
        retrieveSamplesUs.reserve(hashes.size() * kRetrievePasses);
        for (int pass = 0; pass < kRetrievePasses; ++pass) {
            for (const auto& hash : hashes) {
                const auto t0 = std::chrono::steady_clock::now();
                auto r = store->retrieveBytes(hash);
                const auto t1 = std::chrono::steady_clock::now();
                if (r) {
                    retrieveSamplesUs.push_back(
                        std::chrono::duration<double, std::micro>(t1 - t0).count());
                }
            }
        }
        row.retrieveP50Us = percentileUs(retrieveSamplesUs, 50.0);
        row.retrieveP95Us = percentileUs(retrieveSamplesUs, 95.0);

        // 4. Raw-passthrough retrieve (acceptCompressed=true fast path) p50/p95 across 3 passes
        std::vector<double> passthroughSamplesUs;
        passthroughSamplesUs.reserve(hashes.size() * kRetrievePasses);
        for (int pass = 0; pass < kRetrievePasses; ++pass) {
            for (const auto& hash : hashes) {
                const auto t0 = std::chrono::steady_clock::now();
                bool ok = false;
                if (auto raw = store->retrieveRaw(hash); raw) {
                    const auto& data = raw.value().data;
                    auto hdr = raw.value().header;
                    if (!hdr && data.size() >= yams::compression::CompressionHeader::SIZE) {
                        if (auto parsed = yams::compression::CompressionHeader::parse(data);
                            parsed) {
                            hdr = parsed.value();
                        }
                    }
                    if (hdr && hdr->validate() && hdr->flags == 0 &&
                        static_cast<yams::compression::CompressionAlgorithm>(hdr->algorithm) ==
                            yams::compression::CompressionAlgorithm::Zstandard &&
                        yams::compression::CompressionHeader::SIZE +
                                static_cast<std::size_t>(hdr->compressedSize) ==
                            data.size()) {
                        ok = true;
                    } else if (!hdr) {
                        auto encoded = yams::compression::encodeFramedPayload(data);
                        ok = encoded.has_value();
                    }
                }
                if (!ok) {
                    if (auto bytes = store->retrieveBytes(hash); bytes) {
                        auto encoded = yams::compression::encodeFramedPayload(bytes.value());
                        ok = encoded.has_value();
                    }
                }
                const auto t1 = std::chrono::steady_clock::now();
                if (ok) {
                    passthroughSamplesUs.push_back(
                        std::chrono::duration<double, std::micro>(t1 - t0).count());
                }
            }
        }
        row.passthroughP50Us = percentileUs(passthroughSamplesUs, 50.0);
        row.passthroughP95Us = percentileUs(passthroughSamplesUs, 95.0);
    }

    std::error_code ec;
    fs::remove_all(tempDir, ec);
    return row;
}

} // namespace

int main() {
    spdlog::set_level(spdlog::level::err);

    const auto corpus = buildMixedCorpus();
    uint64_t totalBytes = 0;
    for (const auto& d : corpus) {
        totalBytes += d.bytes.size();
    }

    std::cout << "# YAMS Compression Pareto Benchmark\n\n";
    std::cout << "Corpus: " << corpus.size() << " mixed documents (" << std::fixed
              << std::setprecision(2) << (static_cast<double>(totalBytes) / (1024.0 * 1024.0))
              << " MiB: C++ sources + JSON + Markdown + incompressible PNG/ZIP/random)\n\n";

    std::cout << "| Level | Chunk KB | Ratio (logical/disk) | Ingest MB/s | Retrieve p50 (us) | "
                 "Retrieve p95 (us) | Passthrough p50 (us) | Passthrough p95 (us) |\n";
    std::cout << "|------:|---------:|---------------------:|------------:|------------------:|"
                 "------------------:|---------------------:|---------------------:|\n";

    const std::array<uint8_t, 4> levels = {1, 3, 6, 9};
    const std::array<std::size_t, 3> chunkSizes = {16384, 65536, 262144};

    for (uint8_t level : levels) {
        for (std::size_t chunkSize : chunkSizes) {
            const auto r = runPoint(corpus, level, chunkSize);
            std::cout << "| " << std::setw(5) << static_cast<int>(r.level) << " | " << std::setw(8)
                      << r.chunkKb << " | " << std::setw(20) << std::fixed << std::setprecision(2)
                      << r.ratio << " | " << std::setw(11) << std::fixed << std::setprecision(1)
                      << r.ingestMBps << " | " << std::setw(17) << std::fixed
                      << std::setprecision(1) << r.retrieveP50Us << " | " << std::setw(17)
                      << std::fixed << std::setprecision(1) << r.retrieveP95Us << " | "
                      << std::setw(20) << std::fixed << std::setprecision(1) << r.passthroughP50Us
                      << " | " << std::setw(20) << std::fixed << std::setprecision(1)
                      << r.passthroughP95Us << " |\n";
        }
    }

    return 0;
}
