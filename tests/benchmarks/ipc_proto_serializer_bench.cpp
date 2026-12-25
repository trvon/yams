// Copyright (C) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/proto_serializer.h>

#include <spdlog/spdlog.h>

#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {

using namespace yams::daemon;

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

Message wrapPayload(uint64_t reqId, std::variant<Request, Response> payload) {
    Message m;
    m.version = PROTOCOL_VERSION;
    m.requestId = reqId;
    m.sessionId = "bench-session-01";
    m.clientVersion = "0.26.1";
    m.payload = std::move(payload);
    return m;
}

SearchResponse makeSearchResponse(std::size_t n) {
    SearchResponse r;
    r.totalCount = n * 4;
    r.elapsed = std::chrono::milliseconds(17);
    r.traceId = "trace-bench-99887766";
    r.queryInfo = "hybrid search: proto serializer arena";
    r.searchStats = {{"mode", "hybrid"}, {"rerank", "true"}, {"candidates", "256"}};
    r.results.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        SearchResult sr;
        sr.id = "sha256_" + std::to_string(1000000 + i) + "_abcdef0123456789abcdef0123456789";
        sr.path = "src/daemon/ipc/file_" + std::to_string(i) + ".cpp";
        sr.title = "Module " + std::to_string(i) + " — ProtoSerializer";
        sr.snippet = "Result<void> ProtoSerializer::encode_payload_into(const Message& msg, "
                     "std::vector<uint8_t>& buffer) line " +
                     std::to_string(i);
        sr.score = 0.99 - static_cast<double>(i) * 0.005;
        sr.metadata = {{"lang", "cpp"},
                       {"mime", "text/x-c++src"},
                       {"collection", "yams"},
                       {"idx", std::to_string(i)}};
        r.results.push_back(std::move(sr));
    }
    return r;
}

ListResponse makeListResponse(std::size_t n) {
    ListResponse r;
    r.totalCount = n * 10;
    r.queryInfo = "list --limit 100";
    r.listStats = {{"source", "sqlite"}, {"filtered", "false"}};
    r.changeSeq = 424242;
    r.etag = "W/\"etag-424242\"";
    r.items.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        ListEntry e;
        e.hash = "deadbeef0123456789abcdef0123456789abcdef0123456789abcdef" + std::to_string(i);
        e.path = "/Users/trevon/work/tools/yams/src/module_" + std::to_string(i) + ".cpp";
        e.name = "module_" + std::to_string(i) + ".cpp";
        e.fileName = e.name;
        e.size = 4096 + i * 137;
        e.mimeType = "text/x-c++src";
        e.fileType = "text";
        e.extension = ".cpp";
        e.created = 1700000000 + static_cast<int64_t>(i);
        e.modified = 1700001000 + static_cast<int64_t>(i);
        e.indexed = 1700002000 + static_cast<int64_t>(i);
        e.snippet = "inline constexpr auto kEntry = " + std::to_string(i) + ";";
        e.language = "cpp";
        e.extractionMethod = "plain";
        e.tags = {"cpp", "daemon", "ipc"};
        e.metadata = {{"project", "yams"}, {"slice", "8a"}};
        r.items.push_back(std::move(e));
    }
    return r;
}

GrepResponse makeGrepResponse(std::size_t n) {
    GrepResponse r;
    r.totalMatches = n;
    r.filesSearched = 312;
    r.regexMatches = n;
    r.executionTimeMs = 12;
    r.queryInfo = "ProtoBinding";
    r.searchStats = {{"engine", "re2"}, {"threads", "8"}};
    r.matches.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        GrepMatch gm;
        gm.file = "src/daemon/ipc/proto_serializer_" + std::to_string(i % 8) + ".cpp";
        gm.lineNumber = 100 + i * 7;
        gm.line = "template <> struct ProtoBinding<Type" + std::to_string(i) + "> {";
        gm.contextBefore = {"// binding before " + std::to_string(i)};
        gm.contextAfter = {"    static constexpr Envelope::PayloadCase case_v = ...;"};
        gm.matchType = "regex";
        gm.confidence = 1.0;
        gm.hash = "0123456789abcdef0123456789abcdef" + std::to_string(i);
        r.matches.push_back(std::move(gm));
    }
    return r;
}

StatusResponse makeStatusResponse() {
    StatusResponse s;
    s.running = true;
    s.ready = true;
    s.overallStatus = "ready";
    s.version = "0.26.1";
    s.dataDir = "/Users/trevon/.local/share/yams";
    s.uptimeSeconds = 86400;
    s.requestsProcessed = 987654;
    s.activeConnections = 12;
    s.memoryUsageMb = 148.5;
    s.cpuUsagePercent = 3.25;
    for (int i = 0; i < 16; ++i) {
        s.readinessStates["svc_" + std::to_string(i)] = true;
        s.initProgress["svc_" + std::to_string(i)] = 100;
        s.requestCounts["req_" + std::to_string(i)] = 1000ULL + static_cast<uint64_t>(i) * 17ULL;
    }
    return s;
}

struct BenchResult {
    double searchRespUs = 0.0;
    double listRespUs = 0.0;
    double grepRespUs = 0.0;
    double statusRespUs = 0.0;
    double smallRpcUs = 0.0;
    double invalidUtf8Us = 0.0;
    std::string oracle;
};

BenchResult runBench(int scale) {
    BenchResult out;
    std::uint64_t searchHash = 14695981039346656037ULL;
    std::uint64_t listHash = 14695981039346656037ULL;
    std::uint64_t grepHash = 14695981039346656037ULL;
    std::uint64_t statusHash = 14695981039346656037ULL;
    std::uint64_t smallHash = 14695981039346656037ULL;
    std::uint64_t utf8Hash = 14695981039346656037ULL;

    std::vector<uint8_t> buf;
    buf.reserve(65536);

    // 1. SearchResponse (50 results) round-trip
    {
        const Message msg = wrapPayload(101, Response{makeSearchResponse(50)});
        const std::size_t iters = static_cast<std::size_t>(400 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            buf.clear();
            auto enc = ProtoSerializer::encode_payload_into(msg, buf);
            if (!enc)
                throw std::runtime_error("encode search failed: " + enc.error().message);
            auto dec = ProtoSerializer::decode_payload(buf);
            if (!dec)
                throw std::runtime_error("decode search failed: " + dec.error().message);
            const auto& r = std::get<SearchResponse>(std::get<Response>(dec.value().payload));
            searchHash = fnvMixU64(searchHash, r.results.size());
            searchHash = fnvMix(searchHash, r.results.back().id);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.searchRespUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 2. ListResponse (100 items) round-trip
    {
        const Message msg = wrapPayload(102, Response{makeListResponse(100)});
        const std::size_t iters = static_cast<std::size_t>(200 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            buf.clear();
            auto enc = ProtoSerializer::encode_payload_into(msg, buf);
            if (!enc)
                throw std::runtime_error("encode list failed");
            auto dec = ProtoSerializer::decode_payload(buf);
            if (!dec)
                throw std::runtime_error("decode list failed");
            const auto& r = std::get<ListResponse>(std::get<Response>(dec.value().payload));
            listHash = fnvMixU64(listHash, r.items.size());
            listHash = fnvMix(listHash, r.items.back().hash);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.listRespUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 3. GrepResponse (100 matches) round-trip
    {
        const Message msg = wrapPayload(103, Response{makeGrepResponse(100)});
        const std::size_t iters = static_cast<std::size_t>(250 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            buf.clear();
            auto enc = ProtoSerializer::encode_payload_into(msg, buf);
            if (!enc)
                throw std::runtime_error("encode grep failed");
            auto dec = ProtoSerializer::decode_payload(buf);
            if (!dec)
                throw std::runtime_error("decode grep failed");
            const auto& r = std::get<GrepResponse>(std::get<Response>(dec.value().payload));
            grepHash = fnvMixU64(grepHash, r.matches.size());
            grepHash = fnvMix(grepHash, r.matches.back().file);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.grepRespUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 4. StatusResponse round-trip
    {
        const Message msg = wrapPayload(104, Response{makeStatusResponse()});
        const std::size_t iters = static_cast<std::size_t>(1200 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            buf.clear();
            auto enc = ProtoSerializer::encode_payload_into(msg, buf);
            if (!enc)
                throw std::runtime_error("encode status failed");
            auto dec = ProtoSerializer::decode_payload(buf);
            if (!dec)
                throw std::runtime_error("decode status failed");
            const auto& r = std::get<StatusResponse>(std::get<Response>(dec.value().payload));
            statusHash = fnvMixU64(statusHash, r.requestsProcessed);
            statusHash = fnvMix(statusHash, r.overallStatus);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.statusRespUs = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    // 5. Small RPC mix (exercises late-variant decode dispatch + getMessageType/Name)
    {
        std::vector<Message> smallMsgs;
        smallMsgs.push_back(wrapPayload(1, Request{PingRequest{}}));
        smallMsgs.push_back(wrapPayload(2, Response{PongResponse{}}));
        smallMsgs.push_back(wrapPayload(3, Request{StatusRequest{true}}));
        {
            SearchRequest sr;
            sr.query = "arena allocation";
            sr.limit = 20;
            sr.searchType = "hybrid";
            smallMsgs.push_back(wrapPayload(4, Request{std::move(sr)}));
        }
        {
            ErrorResponse er;
            er.code = yams::ErrorCode::Timeout;
            er.message = "deadline exceeded";
            er.retry = ErrorResponse::RetryInfo{250, "busy"};
            smallMsgs.push_back(wrapPayload(5, Response{std::move(er)}));
        }
        {
            RepairRequest rr;
            rr.repairOrphans = true;
            rr.dryRun = true;
            smallMsgs.push_back(wrapPayload(6, Request{std::move(rr)}));
        }
        {
            GraphUnlinkRequest gur;
            gur.src = "path:file:/tmp/a.cpp";
            gur.dst = "path:file:/tmp/b.cpp";
            gur.relation = "imports";
            smallMsgs.push_back(wrapPayload(7, Request{std::move(gur)}));
        }
        {
            GraphUnlinkResponse gures;
            gures.srcNodeKey = "path:file:/tmp/a.cpp";
            gures.dstNodeKey = "path:file:/tmp/b.cpp";
            gures.relation = "imports";
            gures.matched = true;
            gures.removed = true;
            smallMsgs.push_back(wrapPayload(8, Response{std::move(gures)}));
        }

        const std::size_t iters = static_cast<std::size_t>(1500 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            for (const auto& msg : smallMsgs) {
                buf.clear();
                auto enc = ProtoSerializer::encode_payload_into(msg, buf);
                if (!enc)
                    throw std::runtime_error("encode small failed");
                auto dec = ProtoSerializer::decode_payload(buf);
                if (!dec)
                    throw std::runtime_error("decode small failed");
                if (std::holds_alternative<Request>(dec.value().payload)) {
                    const auto& req = std::get<Request>(dec.value().payload);
                    smallHash = fnvMixU64(smallHash, static_cast<uint64_t>(getMessageType(req)));
                    smallHash = fnvMix(smallHash, getRequestName(req));
                } else {
                    const auto& res = std::get<Response>(dec.value().payload);
                    smallHash = fnvMixU64(smallHash, static_cast<uint64_t>(getMessageType(res)));
                    smallHash = fnvMix(smallHash, getResponseName(res));
                }
            }
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.smallRpcUs =
            static_cast<double>(dt) / (1000.0 * static_cast<double>(iters * smallMsgs.size()));
    }

    // 6. Malformed UTF-8 sanitization parity
    {
        ErrorResponse er;
        er.code = yams::ErrorCode::InvalidData;
        er.message = std::string("bad\xFF\xFEutf8\xED\xA0\x80tail");
        const Message msg = wrapPayload(200, Response{std::move(er)});
        const std::size_t iters = static_cast<std::size_t>(2000 * scale);
        const auto t0 = std::chrono::steady_clock::now();
        for (std::size_t i = 0; i < iters; ++i) {
            buf.clear();
            auto enc = ProtoSerializer::encode_payload_into(msg, buf);
            if (!enc)
                throw std::runtime_error("encode utf8 failed");
            auto dec = ProtoSerializer::decode_payload(buf);
            if (!dec)
                throw std::runtime_error("decode utf8 failed");
            const auto& r = std::get<ErrorResponse>(std::get<Response>(dec.value().payload));
            utf8Hash = fnvMix(utf8Hash, r.message);
        }
        const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
        out.invalidUtf8Us = static_cast<double>(dt) / (1000.0 * static_cast<double>(iters));
    }

    std::ostringstream oss;
    oss << std::hex << "sr=" << searchHash << ";ls=" << listHash << ";gr=" << grepHash
        << ";st=" << statusHash << ";sm=" << smallHash << ";u8=" << utf8Hash;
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
              << "\"search_resp_us_per_op\":" << r.searchRespUs << ","
              << "\"list_resp_us_per_op\":" << r.listRespUs << ","
              << "\"grep_resp_us_per_op\":" << r.grepRespUs << ","
              << "\"status_resp_us_per_op\":" << r.statusRespUs << ","
              << "\"small_rpc_us_per_op\":" << r.smallRpcUs << ","
              << "\"invalid_utf8_us_per_op\":" << r.invalidUtf8Us << ","
              << "\"oracle\":\"" << r.oracle << "\"}\n";
    return 0;
}
