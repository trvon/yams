// Copyright (C) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/topology/topology_codec.h>

#include <spdlog/spdlog.h>

#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace yams::topology;

std::uint64_t fnvMix(std::uint64_t h, std::string_view sv) noexcept {
    for (unsigned char c : sv) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

std::uint64_t fnvMixU64(std::uint64_t h, std::uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        h ^= (v >> (i * 8)) & 0xFFU;
        h *= 1099511628211ULL;
    }
    return h;
}

std::vector<float> makeEmbedding(std::size_t dim, std::uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::uniform_real_distribution<float> dist(-1.0f, 1.0f);
    std::vector<float> v(dim);
    for (float& x : v) {
        x = dist(rng);
    }
    return v;
}

TopologyArtifactBatch makeBatch(std::size_t numClusters, std::size_t membersPerCluster,
                                std::size_t dim) {
    TopologyArtifactBatch batch;
    batch.snapshotId = "snap-bench-2026-12-24";
    batch.algorithm = "connected_components_v2";
    batch.inputKind = TopologyInputKind::Hybrid;
    batch.representativeRule = RepresentativeRule::Medoid;
    batch.embeddingSpaceIdentity = "bge-small-en-v1.5:128";
    batch.protectedRelationIdentity = "kg:imports:v1";
    batch.generatedAtUnixSeconds = 1798156800ULL;
    batch.topologyEpoch = 42;
    batch.clusters.reserve(numClusters);
    batch.memberships.reserve(numClusters * membersPerCluster);

    for (std::size_t c = 0; c < numClusters; ++c) {
        ClusterArtifact cl;
        cl.clusterId = "cluster_" + std::to_string(1000 + c);
        if (c > 0) {
            cl.parentClusterId = "cluster_" + std::to_string(1000 + (c / 4));
        }
        cl.level = (c == 0) ? 0 : 1;
        cl.memberCount = membersPerCluster;
        cl.persistenceScore = 0.85;
        cl.cohesionScore = 0.78;
        cl.densityScore = 0.64;
        cl.bridgeMass = 0.12;
        cl.protectedPairCount = 4;
        cl.preservedProtectedPairCount = 4;
        cl.centroidEmbedding = makeEmbedding(dim, 1000ULL + c * 31ULL);
        cl.fittedRouteVector = makeEmbedding(dim, 5000ULL + c * 37ULL);
        cl.orderKind = RoadOrderKind::SimilarityChain;
        cl.orderedMembers.resize(membersPerCluster);
        std::iota(cl.orderedMembers.begin(), cl.orderedMembers.end(), 0U);

        for (std::size_t m = 0; m < membersPerCluster; ++m) {
            std::string docHash =
                "sha256_" + std::to_string(c) + "_" + std::to_string(m) + "_0123456789abcdef";
            cl.memberDocumentHashes.push_back(docHash);

            DocumentClusterMembership mem;
            mem.documentHash = docHash;
            mem.clusterId = cl.clusterId;
            mem.parentClusterId = cl.parentClusterId;
            mem.clusterLevel = cl.level;
            mem.persistenceScore = 0.8;
            mem.cohesionScore = 0.75;
            mem.bridgeScore = (m == 0) ? 0.4 : 0.05;
            mem.role = (m == 0) ? DocumentTopologyRole::Medoid : DocumentTopologyRole::Core;
            mem.overlapClusterIds = {"cluster_" + std::to_string(1000 + ((c + 1) % numClusters))};
            batch.memberships.push_back(std::move(mem));
        }
        cl.medoid = ClusterRepresentative{
            .clusterId = cl.clusterId,
            .documentHash = cl.memberDocumentHashes.front(),
            .filePath = "src/cluster_" + std::to_string(c) + "/medoid.cpp",
            .representativeScore = 0.95,
        };
        cl.overlapClusterIds = {"cluster_" + std::to_string(1000 + ((c + 1) % numClusters))};
        for (std::size_t r = 0; r < 2; ++r) {
            cl.routingRepresentatives.push_back(ClusterRoutingRepresentative{
                .documentHash = cl.memberDocumentHashes[r],
                .embedding = makeEmbedding(dim, 9000ULL + c * 97ULL + r),
            });
        }
        batch.clusters.push_back(std::move(cl));
    }
    return batch;
}

TopologyRoadSidecar makeRoadSidecar(const TopologyArtifactBatch& batch) {
    TopologyRoadSidecar sc;
    sc.snapshotId = batch.snapshotId;
    sc.maxPerCluster = 8;
    sc.roadsFullBuildEpoch = batch.topologyEpoch;
    sc.roadsIncrementalPasses = 2;
    sc.memberOrders = collectTopologyMemberOrders(batch);
    const std::size_t n = batch.clusters.size();
    sc.roads.reserve(n * 4);
    for (std::size_t i = 0; i < n; ++i) {
        for (std::size_t step = 1; step <= 4; ++step) {
            sc.roads.push_back(ClusterRoad{
                .fromClusterId = batch.clusters[i].clusterId,
                .toClusterId = batch.clusters[(i + step) % n].clusterId,
                .weight = 1.0 / static_cast<double>(step),
            });
        }
    }
    return sc;
}

struct BenchResult {
    double batchBinaryUs = 0.0;
    double batchCompressedUs = 0.0;
    double roadSidecarUs = 0.0;
    double routeFitUs = 0.0;
    double base64Us = 0.0;
    std::string oracle;
};

BenchResult runBench(int scale) {
    BenchResult out;
    const auto batch = makeBatch(64, 16, 128);
    const auto roadSidecar = makeRoadSidecar(batch);
    const auto routeFit = collectTopologyRouteFit(batch);

    std::uint64_t binH = 14695981039346656037ULL;
    std::uint64_t compH = 14695981039346656037ULL;
    std::uint64_t roadH = 14695981039346656037ULL;
    std::uint64_t fitH = 14695981039346656037ULL;
    std::uint64_t b64H = 14695981039346656037ULL;

    // 1. Batch binary round-trip
    {
        const std::size_t iters = static_cast<std::size_t>(40 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            auto bin = serializeTopologyBatchBinary(batch);
            if (!bin)
                throw std::runtime_error("serializeTopologyBatchBinary failed");
            auto dec = deserializeTopologyBatchBinary(bin.value());
            if (!dec)
                throw std::runtime_error("deserializeTopologyBatchBinary failed");
            binH = fnvMixU64(binH, bin.value().size());
            binH = fnvMixU64(binH, dec.value().clusters.size());
            binH = fnvMixU64(binH, dec.value().memberships.size());
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.batchBinaryUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 2. Batch compressed envelope round-trip
    {
        const std::size_t iters = static_cast<std::size_t>(20 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            auto enc = serializeTopologyBatchCompressed(batch, 1);
            if (!enc)
                throw std::runtime_error("serializeTopologyBatchCompressed failed");
            auto dec = deserializeTopologyBatchCompressed(enc.value());
            if (!dec)
                throw std::runtime_error("deserializeTopologyBatchCompressed failed");
            compH = fnvMixU64(compH, dec.value().clusters.size());
            compH = fnvMix(compH, dec.value().snapshotId);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.batchCompressedUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 3. Road sidecar compressed round-trip
    {
        const std::size_t iters = static_cast<std::size_t>(100 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            auto enc = serializeTopologyRoadSidecarCompressed(roadSidecar, 1);
            if (!enc)
                throw std::runtime_error("serializeTopologyRoadSidecarCompressed failed");
            auto dec = deserializeTopologyRoadSidecarCompressed(enc.value());
            if (!dec)
                throw std::runtime_error("deserializeTopologyRoadSidecarCompressed failed");
            roadH = fnvMixU64(roadH, dec.value().roads.size());
            roadH = fnvMixU64(roadH, dec.value().memberOrders.size());
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.roadSidecarUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 4. Route-fit sidecar compressed round-trip
    {
        const std::size_t iters = static_cast<std::size_t>(60 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            auto enc = serializeTopologyRouteFitSidecarCompressed(routeFit, 1);
            if (!enc)
                throw std::runtime_error("serializeTopologyRouteFitSidecarCompressed failed");
            auto dec = deserializeTopologyRouteFitSidecarCompressed(enc.value());
            if (!dec)
                throw std::runtime_error("deserializeTopologyRouteFitSidecarCompressed failed");
            fitH = fnvMixU64(fitH, dec.value().vectors.size());
            fitH = fnvMixU64(fitH, dec.value().dim);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.routeFitUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 5. Base64 64 KiB round-trip
    {
        std::vector<std::byte> raw(65536);
        for (std::size_t i = 0; i < raw.size(); ++i) {
            raw[i] = static_cast<std::byte>((i * 131U + 17U) & 0xFFU);
        }
        const std::size_t iters = static_cast<std::size_t>(200 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            auto encoded = encodeBase64(raw);
            auto decoded = decodeBase64(encoded);
            if (!decoded || decoded.value().size() != raw.size()) {
                throw std::runtime_error("base64 round-trip failed");
            }
            b64H = fnvMixU64(b64H, encoded.size());
            b64H = fnvMixU64(b64H, static_cast<std::uint8_t>(decoded.value().back()));
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.base64Us = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    std::ostringstream oss;
    oss << std::hex << "bin=" << binH << ";cmp=" << compH << ";rd=" << roadH << ";fit=" << fitH
        << ";b64=" << b64H;
    out.oracle = oss.str();
    return out;
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);
    int scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = std::max(1, std::stoi(argv[++i]));
        }
    }

    const auto r = runBench(scale);
    std::cout << std::fixed << std::setprecision(4) << "{"
              << "\"batch_binary_us_per_op\":" << r.batchBinaryUs << ","
              << "\"batch_compressed_us_per_op\":" << r.batchCompressedUs << ","
              << "\"road_sidecar_us_per_op\":" << r.roadSidecarUs << ","
              << "\"route_fit_us_per_op\":" << r.routeFitUs << ","
              << "\"base64_64k_us_per_op\":" << r.base64Us << ","
              << "\"oracle\":\"" << r.oracle << "\"}\n";
    return 0;
}
