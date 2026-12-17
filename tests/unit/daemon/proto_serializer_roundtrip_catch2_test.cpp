#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <yams/common/utf8_utils.h>
#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/proto_serializer.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <variant>
#include <vector>

namespace yams::daemon {
namespace {

template <typename T> Message makeRequestMsg(T req, uint64_t id = 100) {
    Message msg;
    msg.version = PROTOCOL_VERSION;
    msg.requestId = id;
    msg.payload = Request{std::move(req)};
    return msg;
}

template <typename T> Message makeResponseMsg(T resp, uint64_t id = 200) {
    Message msg;
    msg.version = PROTOCOL_VERSION;
    msg.requestId = id;
    msg.payload = Response{std::in_place_type<T>, std::move(resp)};
    return msg;
}

template <typename T> T roundtripRequest(const T& req, uint64_t id = 100) {
    auto encoded = ProtoSerializer::encode_payload(makeRequestMsg(req, id));
    REQUIRE(encoded.has_value());
    REQUIRE_FALSE(encoded.value().empty());

    auto decoded = ProtoSerializer::decode_payload(std::span<const uint8_t>{encoded.value()});
    REQUIRE(decoded.has_value());
    CHECK(decoded.value().requestId == id);
    CHECK(decoded.value().version == PROTOCOL_VERSION);
    REQUIRE(std::holds_alternative<Request>(decoded.value().payload));
    const auto& decodedReq = std::get<Request>(decoded.value().payload);
    REQUIRE(std::holds_alternative<T>(decodedReq));
    return std::get<T>(decodedReq);
}

template <typename T> T roundtripResponse(const T& resp, uint64_t id = 200) {
    auto encoded = ProtoSerializer::encode_payload(makeResponseMsg(resp, id));
    REQUIRE(encoded.has_value());
    REQUIRE_FALSE(encoded.value().empty());

    auto decoded = ProtoSerializer::decode_payload(std::span<const uint8_t>{encoded.value()});
    REQUIRE(decoded.has_value());
    CHECK(decoded.value().requestId == id);
    CHECK(decoded.value().version == PROTOCOL_VERSION);
    REQUIRE(std::holds_alternative<Response>(decoded.value().payload));
    const auto& decodedResp = std::get<Response>(decoded.value().payload);
    REQUIRE(std::holds_alternative<T>(decodedResp));
    return std::get<T>(decodedResp);
}

GraphExploreSymbol makeSampleSymbol(const std::string& suffix, bool withLines) {
    GraphExploreSymbol sym{};
    sym.nodeKey = "sym:ns::fn_" + suffix;
    sym.label = "fn_" + suffix;
    sym.qualifiedName = "ns::fn_" + suffix;
    sym.kind = "function";
    sym.filePath = "src/mod_" + suffix + ".cpp";
    if (withLines) {
        sym.startLine = 10;
        sym.endLine = 42;
    }
    sym.score = 0.875;
    sym.exactMatch = true;
    sym.generatedOrCache = (suffix == "gen");
    sym.testFile = (suffix == "test");
    return sym;
}

GraphExploreSnippet makeSampleSnippet(const std::string& suffix, bool withLines) {
    GraphExploreSnippet sn{};
    sn.filePath = "src/mod_" + suffix + ".cpp";
    sn.language = "cpp";
    sn.mode = "symbol";
    if (withLines) {
        sn.startLine = 12;
        sn.endLine = 30;
    }
    sn.heading = "fn_" + suffix;
    sn.content = "int fn_" + suffix + "() { return 42; }\n";
    sn.symbols = {makeSampleSymbol(suffix, withLines)};
    sn.truncated = true;
    return sn;
}

GraphExploreRelation makeSampleRelation(const std::string& relName) {
    GraphExploreRelation rel{};
    rel.relation = relName;
    rel.sourceNodeKey = "sym:caller";
    rel.sourceLabel = "caller";
    rel.targetNodeKey = "sym:callee";
    rel.targetLabel = "callee";
    rel.weight = 1.5;
    rel.confidence = 0.92;
    rel.provenance = "ast";
    return rel;
}

void checkSymbolEq(const GraphExploreSymbol& actual, const GraphExploreSymbol& expected) {
    CHECK(actual.nodeKey == expected.nodeKey);
    CHECK(actual.label == expected.label);
    CHECK(actual.qualifiedName == expected.qualifiedName);
    CHECK(actual.kind == expected.kind);
    CHECK(actual.filePath == expected.filePath);
    CHECK(actual.startLine == expected.startLine);
    CHECK(actual.endLine == expected.endLine);
    CHECK(actual.score == Catch::Approx(expected.score));
    CHECK(actual.exactMatch == expected.exactMatch);
    CHECK(actual.generatedOrCache == expected.generatedOrCache);
    CHECK(actual.testFile == expected.testFile);
}

void checkSnippetEq(const GraphExploreSnippet& actual, const GraphExploreSnippet& expected) {
    CHECK(actual.filePath == expected.filePath);
    CHECK(actual.language == expected.language);
    CHECK(actual.mode == expected.mode);
    CHECK(actual.startLine == expected.startLine);
    CHECK(actual.endLine == expected.endLine);
    CHECK(actual.heading == expected.heading);
    CHECK(actual.content == expected.content);
    CHECK(actual.truncated == expected.truncated);
    REQUIRE(actual.symbols.size() == expected.symbols.size());
    for (std::size_t i = 0; i < actual.symbols.size(); ++i) {
        checkSymbolEq(actual.symbols[i], expected.symbols[i]);
    }
}

void checkRelationEq(const GraphExploreRelation& actual, const GraphExploreRelation& expected) {
    CHECK(actual.relation == expected.relation);
    CHECK(actual.sourceNodeKey == expected.sourceNodeKey);
    CHECK(actual.sourceLabel == expected.sourceLabel);
    CHECK(actual.targetNodeKey == expected.targetNodeKey);
    CHECK(actual.targetLabel == expected.targetLabel);
    CHECK(actual.weight == Catch::Approx(expected.weight));
    CHECK(actual.confidence == Catch::Approx(expected.confidence));
    CHECK(actual.provenance == expected.provenance);
}

} // namespace

TEST_CASE("ProtoSerializer roundtrip: Envelope metadata and encode_payload_into",
          "[daemon][ipc][proto][roundtrip]") {
    Message msg;
    msg.version = PROTOCOL_VERSION;
    msg.requestId = 9876543210ULL;
    msg.sessionId = "sess-alpha";
    msg.clientVersion = "0.25.0-test";
    msg.expectsStreamingResponse = true;
    PingRequest ping{};
    ping.timestamp = std::chrono::steady_clock::time_point{std::chrono::nanoseconds{123456789}};
    msg.payload = Request{ping};

    std::vector<uint8_t> buf{0xDE, 0xAD, 0xBE, 0xEF};
    auto intoRes = ProtoSerializer::encode_payload_into(msg, buf);
    REQUIRE(intoRes.has_value());
    REQUIRE(buf.size() > 4);
    CHECK(buf[0] == 0xDE);
    CHECK(buf[1] == 0xAD);
    CHECK(buf[2] == 0xBE);
    CHECK(buf[3] == 0xEF);

    auto decoded = ProtoSerializer::decode_payload(std::span<const uint8_t>{buf}.subspan(4));
    REQUIRE(decoded.has_value());
    CHECK(decoded.value().version == PROTOCOL_VERSION);
    CHECK(decoded.value().requestId == 9876543210ULL);
    REQUIRE(decoded.value().sessionId.has_value());
    CHECK(*decoded.value().sessionId == "sess-alpha");
    REQUIRE(decoded.value().clientVersion.has_value());
    CHECK(*decoded.value().clientVersion == "0.25.0-test");
    CHECK(decoded.value().expectsStreamingResponse);
    REQUIRE(std::holds_alternative<Request>(decoded.value().payload));
    const auto& decodedPing = std::get<PingRequest>(std::get<Request>(decoded.value().payload));
    CHECK(decodedPing.timestamp == ping.timestamp);
}

TEST_CASE("ProtoSerializer roundtrip: Core control, ping/pong, success, error, memory sync",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("PongResponse") {
        PongResponse resp{};
        resp.serverTime =
            std::chrono::steady_clock::time_point{std::chrono::nanoseconds{999888777}};
        resp.roundTrip = std::chrono::milliseconds{42};
        auto out = roundtripResponse(resp);
        CHECK(out.serverTime == resp.serverTime);
        CHECK(out.roundTrip == resp.roundTrip);
    }

    SECTION("ShutdownRequest and StatusRequest and SuccessResponse") {
        ShutdownRequest shut{};
        shut.graceful = false;
        shut.timeout = std::chrono::seconds{15};
        auto shutOut = roundtripRequest(shut);
        CHECK(shutOut.graceful == false);
        CHECK(shutOut.timeout == std::chrono::seconds{15});

        StatusRequest st{};
        st.detailed = true;
        auto stOut = roundtripRequest(st);
        CHECK(stOut.detailed == true);

        SuccessResponse ok{};
        ok.message = "operation complete";
        auto okOut = roundtripResponse(ok);
        CHECK(okOut.message == "operation complete");
    }

    SECTION("ErrorResponse with RetryInfo and detailsJson") {
        ErrorResponse err{};
        err.code = ErrorCode::ResourceBusy;
        err.message = "lock busy";
        err.retry = ErrorResponse::RetryInfo{250, "backoff"};
        err.detailsJson = R"({"conflict":"hash_mismatch","expected":"abc"})";
        auto out = roundtripResponse(err);
        CHECK(out.code == ErrorCode::ResourceBusy);
        CHECK(out.message == "lock busy");
        REQUIRE(out.retry.has_value());
        CHECK(out.retry->retryAfterMs == 250);
        CHECK(out.retry->reason == "backoff");
        REQUIRE(out.detailsJson.has_value());
        CHECK(*out.detailsJson == *err.detailsJson);
    }

    SECTION("ErrorResponse without optional fields and empty detailsJson") {
        ErrorResponse err{};
        err.code = ErrorCode::NotFound;
        err.message = "missing";
        err.detailsJson = "";
        auto out = roundtripResponse(err);
        CHECK(out.code == ErrorCode::NotFound);
        CHECK(out.message == "missing");
        CHECK_FALSE(out.retry.has_value());
        CHECK_FALSE(out.detailsJson.has_value());
    }

    SECTION("MemorySyncRequest and MemorySyncResponse") {
        MemorySyncRequest req{};
        req.operation = MemorySyncOperation::Forget;
        req.key = "peer/node-1";
        req.value = std::string("\x00\x01\xFF\xFEraw-bytes", 13);
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.operation == MemorySyncOperation::Forget);
        CHECK(reqOut.key == req.key);
        CHECK(reqOut.value == req.value);

        MemorySyncResponse resp{};
        resp.published = true;
        resp.started = true;
        resp.value = std::string("\x00\xAB\xCD\xEF", 4);
        resp.records = 120;
        resp.quarantinedRecords = 3;
        resp.authFailures = 1;
        resp.successfulCycles = 50;
        resp.failedCycles = 2;
        resp.lastSuccessAgeMs = 1500;
        resp.backend = "iroh";
        resp.nodeId = "node-abc";
        resp.corpusId = "corpus-1";
        resp.corpusEpoch = 7;
        resp.mode = "active";
        resp.trustMode = "tofu";
        resp.peerCount = 4;
        resp.inboundSessions = 9;
        resp.inboundFailures = 1;
        resp.lastInboundFailureStage = "handshake";
        resp.lastInboundFailure = "timeout";
        resp.lastInboundFailureAgeMs = 4200;
        resp.applyCycles = 30;
        resp.applyFailedCycles = 1;
        resp.deferredContent = 2;
        resp.deferredMetadata = 3;
        resp.deferredVector = 4;
        resp.deferredTopology = 5;
        resp.oldestDeferralAgeMs = 9999;
        resp.applyFailuresContent = 1;
        resp.applyFailuresMetadata = 2;
        resp.applyFailuresVector = 3;
        resp.applyFailuresTopology = 4;
        resp.lastApplyFailureStage = "vector";
        resp.lastApplyFailure = "dim mismatch";
        resp.lastApplyFailureAgeMs = 888;
        resp.publishSkippedCycles = 6;
        resp.publishFailedCycles = 1;
        resp.quarantinedWriters = 2;
        resp.outboundSessions = 8;
        resp.outboundFailures = 1;
        resp.lastOutboundFailure = "refused";
        resp.lastOutboundFailureAgeMs = 777;
        resp.lastSyncError = "transient";
        resp.lastSyncErrorAgeMs = 666;
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.published == resp.published);
        CHECK(respOut.started == resp.started);
        CHECK(respOut.value == resp.value);
        CHECK(respOut.records == resp.records);
        CHECK(respOut.quarantinedRecords == resp.quarantinedRecords);
        CHECK(respOut.authFailures == resp.authFailures);
        CHECK(respOut.successfulCycles == resp.successfulCycles);
        CHECK(respOut.failedCycles == resp.failedCycles);
        CHECK(respOut.lastSuccessAgeMs == resp.lastSuccessAgeMs);
        CHECK(respOut.backend == resp.backend);
        CHECK(respOut.nodeId == resp.nodeId);
        CHECK(respOut.corpusId == resp.corpusId);
        CHECK(respOut.corpusEpoch == resp.corpusEpoch);
        CHECK(respOut.mode == resp.mode);
        CHECK(respOut.trustMode == resp.trustMode);
        CHECK(respOut.peerCount == resp.peerCount);
        CHECK(respOut.inboundSessions == resp.inboundSessions);
        CHECK(respOut.inboundFailures == resp.inboundFailures);
        CHECK(respOut.lastInboundFailureStage == resp.lastInboundFailureStage);
        CHECK(respOut.lastInboundFailure == resp.lastInboundFailure);
        CHECK(respOut.lastInboundFailureAgeMs == resp.lastInboundFailureAgeMs);
        CHECK(respOut.applyCycles == resp.applyCycles);
        CHECK(respOut.applyFailedCycles == resp.applyFailedCycles);
        CHECK(respOut.deferredContent == resp.deferredContent);
        CHECK(respOut.deferredMetadata == resp.deferredMetadata);
        CHECK(respOut.deferredVector == resp.deferredVector);
        CHECK(respOut.deferredTopology == resp.deferredTopology);
        CHECK(respOut.oldestDeferralAgeMs == resp.oldestDeferralAgeMs);
        CHECK(respOut.applyFailuresContent == resp.applyFailuresContent);
        CHECK(respOut.applyFailuresMetadata == resp.applyFailuresMetadata);
        CHECK(respOut.applyFailuresVector == resp.applyFailuresVector);
        CHECK(respOut.applyFailuresTopology == resp.applyFailuresTopology);
        CHECK(respOut.lastApplyFailureStage == resp.lastApplyFailureStage);
        CHECK(respOut.lastApplyFailure == resp.lastApplyFailure);
        CHECK(respOut.lastApplyFailureAgeMs == resp.lastApplyFailureAgeMs);
        CHECK(respOut.publishSkippedCycles == resp.publishSkippedCycles);
        CHECK(respOut.publishFailedCycles == resp.publishFailedCycles);
        CHECK(respOut.quarantinedWriters == resp.quarantinedWriters);
        CHECK(respOut.outboundSessions == resp.outboundSessions);
        CHECK(respOut.outboundFailures == resp.outboundFailures);
        CHECK(respOut.lastOutboundFailure == resp.lastOutboundFailure);
        CHECK(respOut.lastOutboundFailureAgeMs == resp.lastOutboundFailureAgeMs);
        CHECK(respOut.lastSyncError == resp.lastSyncError);
        CHECK(respOut.lastSyncErrorAgeMs == resp.lastSyncErrorAgeMs);
    }
}

TEST_CASE("ProtoSerializer roundtrip: Document CRUD, chunked get, cat, list, delete, unlink",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("GetRequest and GetResponse with compression, centroid, content, and related") {
        GetRequest req{};
        req.hash = "deadbeef";
        req.name = "notes.md";
        req.byName = true;
        req.fileType = "text";
        req.mimeType = "text/markdown";
        req.extension = ".md";
        req.binaryOnly = false;
        req.textOnly = true;
        req.createdAfter = "2025-01-01";
        req.createdBefore = "2026-01-01";
        req.modifiedAfter = "2025-02-01";
        req.modifiedBefore = "2026-02-01";
        req.indexedAfter = "2025-03-01";
        req.indexedBefore = "2026-03-01";
        req.latest = true;
        req.oldest = false;
        req.version = 3;
        req.outputPath = "/tmp/out.md";
        req.metadataOnly = false;
        req.includeContent = true;
        req.maxBytes = 65536;
        req.chunkSize = 4096;
        req.raw = true;
        req.extract = true;
        req.showGraph = true;
        req.graphDepth = 2;
        req.graphLimit = 25;
        req.verbose = true;
        req.acceptCompressed = true;
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.hash == req.hash);
        CHECK(reqOut.name == req.name);
        CHECK(reqOut.byName == req.byName);
        CHECK(reqOut.version == 3);
        CHECK(reqOut.maxBytes == 65536);
        CHECK(reqOut.chunkSize == 4096);
        CHECK(reqOut.showGraph == true);
        CHECK(reqOut.graphDepth == 2);
        CHECK(reqOut.graphLimit == 25);
        CHECK(reqOut.acceptCompressed == true);

        GetResponse resp{};
        resp.hash = "deadbeef";
        resp.name = "notes.md";
        resp.path = "/docs/notes.md";
        resp.compressed = true;
        resp.compressionAlgorithm = 2;
        resp.compressionLevel = 6;
        resp.uncompressedSize = 1024;
        resp.compressedCrc32 = 0x11223344U;
        resp.uncompressedCrc32 = 0x55667788U;
        resp.compressionHeader = {0x28, 0xB5, 0x2F, 0xFD};
        resp.centroidWeight = 75U;
        resp.centroidDims = 384;
        resp.centroidPreview = {0.1F, -0.2F, 0.3F};
        resp.hasContent = true;
        resp.content = std::string("\x00\x01"
                                   "binary-body\xFF",
                                   14);
        resp.metadata = {{"author", "alice"}, {"topic", "ipc"}};
        resp.fileName = "notes.md";
        resp.size = 512;
        resp.mimeType = "text/markdown";
        resp.fileType = "text";
        resp.created = 1700000001;
        resp.modified = 1700000002;
        resp.indexed = 1700000003;
        resp.totalBytes = 512;
        resp.outputWritten = true;
        resp.graphEnabled = true;
        resp.related.push_back(
            RelatedDocumentEntry{"cafebabe", "/docs/ref.md", "ref.md", "references", 1, 0.91});
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.hash == resp.hash);
        CHECK(respOut.compressed == true);
        CHECK(respOut.compressionAlgorithm == std::optional<uint8_t>{2});
        CHECK(respOut.compressionLevel == std::optional<uint8_t>{6});
        CHECK(respOut.uncompressedSize == std::optional<uint64_t>{1024});
        CHECK(respOut.compressedCrc32 == std::optional<uint32_t>{0x11223344U});
        CHECK(respOut.uncompressedCrc32 == std::optional<uint32_t>{0x55667788U});
        CHECK(respOut.compressionHeader == resp.compressionHeader);
        CHECK(respOut.centroidWeight == std::optional<uint32_t>{75U});
        CHECK(respOut.centroidDims == std::optional<uint32_t>{384});
        REQUIRE(respOut.centroidPreview.size() == 3);
        CHECK(respOut.hasContent == true);
        CHECK(respOut.content == resp.content);
        CHECK(respOut.metadata == resp.metadata);
        CHECK(respOut.graphEnabled == true);
        REQUIRE(respOut.related.size() == 1);
        CHECK(respOut.related[0].hash == "cafebabe");
        CHECK(respOut.related[0].relevanceScore == Catch::Approx(0.91));
    }

    SECTION("GetInit / GetChunk / GetEnd requests and responses") {
        GetInitRequest initReq{};
        initReq.hash = "abc123";
        initReq.name = "big.bin";
        initReq.byName = true;
        initReq.metadataOnly = false;
        initReq.maxBytes = 1048576;
        initReq.chunkSize = 32768;
        auto initReqOut = roundtripRequest(initReq);
        CHECK(initReqOut.hash == initReq.hash);
        CHECK(initReqOut.name == initReq.name);
        CHECK(initReqOut.byName == true);
        CHECK(initReqOut.maxBytes == 1048576);
        CHECK(initReqOut.chunkSize == 32768);

        GetInitResponse initResp{};
        initResp.transferId = 777;
        initResp.totalSize = 1048576;
        initResp.chunkSize = 32768;
        initResp.metadata = {{"mime", "application/octet-stream"}};
        auto initRespOut = roundtripResponse(initResp);
        CHECK(initRespOut.transferId == 777);
        CHECK(initRespOut.totalSize == 1048576);
        CHECK(initRespOut.chunkSize == 32768);
        CHECK(initRespOut.metadata == initResp.metadata);

        GetChunkRequest chunkReq{777, 32768, 16384};
        auto chunkReqOut = roundtripRequest(chunkReq);
        CHECK(chunkReqOut.transferId == 777);
        CHECK(chunkReqOut.offset == 32768);
        CHECK(chunkReqOut.length == 16384);

        GetChunkResponse chunkResp{};
        chunkResp.data = std::string("\x00\xFF"
                                     "chunk\x01",
                                     8);
        chunkResp.bytesRemaining = 999424;
        auto chunkRespOut = roundtripResponse(chunkResp);
        CHECK(chunkRespOut.data == chunkResp.data);
        CHECK(chunkRespOut.bytesRemaining == 999424);

        GetEndRequest endReq{777};
        auto endReqOut = roundtripRequest(endReq);
        CHECK(endReqOut.transferId == 777);
    }

    SECTION("AddDocumentRequest / AddDocumentResponse / AddResponse") {
        AddDocumentRequest req{};
        req.path = "/workspace/doc.txt";
        req.content = "hello world";
        req.name = "doc.txt";
        req.tags = {"alpha", "beta"};
        req.metadata = {{"k1", "v1"}, {"k2", "v2"}};
        req.recursive = true;
        req.includeHidden = true;
        req.includePatterns = {"*.md", "*.txt"};
        req.excludePatterns = {"build/*"};
        req.collection = "docs";
        req.snapshotId = "snap-1";
        req.snapshotLabel = "v1";
        req.mimeType = "text/plain";
        req.disableAutoMime = true;
        req.noEmbeddings = true;
        req.waitForProcessing = true;
        req.waitTimeoutSeconds = 30;
        req.ttlSeconds = 3600;
        req.expectHash = "prevhash123";
        req.sessionId = "sess-1";
        req.instanceId = "inst-1";
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.path == req.path);
        CHECK(reqOut.content == req.content);
        CHECK(reqOut.name == req.name);
        CHECK(reqOut.tags == req.tags);
        CHECK(reqOut.metadata == req.metadata);
        CHECK(reqOut.recursive == true);
        CHECK(reqOut.includeHidden == true);
        CHECK(reqOut.includePatterns == req.includePatterns);
        CHECK(reqOut.excludePatterns == req.excludePatterns);
        CHECK(reqOut.collection == "docs");
        CHECK(reqOut.snapshotId == "snap-1");
        CHECK(reqOut.snapshotLabel == "v1");
        CHECK(reqOut.disableAutoMime == true);
        CHECK(reqOut.noEmbeddings == true);
        CHECK(reqOut.waitForProcessing == true);
        CHECK(reqOut.waitTimeoutSeconds == 30);
        CHECK(reqOut.ttlSeconds == 3600);
        CHECK(reqOut.expectHash == "prevhash123");
        CHECK(reqOut.sessionId == "sess-1");
        CHECK(reqOut.instanceId == "inst-1");

        AddDocumentResponse docResp{};
        docResp.hash = "newhash";
        docResp.message = "stored";
        docResp.path = "/workspace/doc.txt";
        docResp.documentsAdded = 5;
        docResp.documentsUpdated = 2;
        docResp.documentsSkipped = 1;
        docResp.size = 4096;
        docResp.snapshotId = "snap-1";
        docResp.snapshotLabel = "v1";
        auto docRespOut = roundtripResponse(docResp);
        CHECK(docRespOut.hash == docResp.hash);
        CHECK(docRespOut.documentsAdded == 5);
        CHECK(docRespOut.documentsUpdated == 2);
        CHECK(docRespOut.documentsSkipped == 1);
        CHECK(docRespOut.size == 4096);
        CHECK(docRespOut.snapshotId == "snap-1");
        CHECK(docRespOut.snapshotLabel == "v1");

        AddResponse addResp{};
        addResp.hash = "h1";
        addResp.bytesStored = 1000;
        addResp.bytesDeduped = 250;
        addResp.dedupRatio = 0.25;
        auto addRespOut = roundtripResponse(addResp);
        CHECK(addRespOut.hash == "h1");
        CHECK(addRespOut.bytesStored == 1000);
        CHECK(addRespOut.bytesDeduped == 250);
        CHECK(addRespOut.dedupRatio == Catch::Approx(0.25));
    }

    SECTION("UpdateDocumentRequest and UpdateDocumentResponse") {
        UpdateDocumentRequest req{};
        req.hash = "hash-old";
        req.name = "note.md";
        req.newContent = "updated content";
        req.addTags = {"t1", "t2"};
        req.removeTags = {"old-tag"};
        req.metadata = {{"status", "reviewed"}};
        req.atomic = true;
        req.createBackup = true;
        req.verbose = true;
        req.expectMetadata = {{"status", "draft"}, {"owner", "bob"}};
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.hash == req.hash);
        CHECK(reqOut.name == req.name);
        CHECK(reqOut.newContent == req.newContent);
        CHECK(reqOut.addTags == req.addTags);
        CHECK(reqOut.removeTags == req.removeTags);
        CHECK(reqOut.metadata == req.metadata);
        CHECK(reqOut.atomic == true);
        CHECK(reqOut.createBackup == true);
        CHECK(reqOut.verbose == true);
        CHECK(reqOut.expectMetadata == req.expectMetadata);

        UpdateDocumentResponse resp{};
        resp.hash = "hash-new";
        resp.contentUpdated = true;
        resp.metadataUpdated = true;
        resp.tagsUpdated = true;
        resp.updatesApplied = 3;
        resp.tagsAdded = 2;
        resp.tagsRemoved = 1;
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.hash == "hash-new");
        CHECK(respOut.contentUpdated == true);
        CHECK(respOut.metadataUpdated == true);
        CHECK(respOut.tagsUpdated == true);
        CHECK(respOut.updatesApplied == 3);
        CHECK(respOut.tagsAdded == 2);
        CHECK(respOut.tagsRemoved == 1);

        UpdateDocumentResponse noopResp{};
        noopResp.hash = "hash-same";
        auto noopOut = roundtripResponse(noopResp);
        CHECK(noopOut.hash == "hash-same");
        CHECK_FALSE(noopOut.contentUpdated);
        CHECK_FALSE(noopOut.metadataUpdated);
        CHECK_FALSE(noopOut.tagsUpdated);
    }

    SECTION("DeleteRequest, DeleteResponse, and UnlinkPathRequest") {
        DeleteRequest req{};
        req.hash = "h1";
        req.name = "n1";
        req.names = {"a.txt", "b.txt"};
        req.pattern = "*.tmp";
        req.directory = "/tmp/dir";
        req.purge = true;
        req.force = true;
        req.dryRun = true;
        req.keepRefs = true;
        req.recursive = true;
        req.verbose = true;
        req.sessionId = "sess-del";
        req.instanceId = "inst-del";
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.names == req.names);
        CHECK(reqOut.purge == true);
        CHECK(reqOut.keepRefs == true);
        CHECK(reqOut.sessionId == "sess-del");
        CHECK(reqOut.instanceId == "inst-del");

        DeleteResponse resp{};
        resp.dryRun = true;
        resp.successCount = 1;
        resp.failureCount = 1;
        resp.results = {
            DeleteResponse::DeleteResult{"a.txt", "h1", true, ErrorCode::Success, ""},
            DeleteResponse::DeleteResult{"b.txt", "h2", false, ErrorCode::NotFound, "not found"},
        };
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.dryRun == true);
        CHECK(respOut.successCount == 1);
        CHECK(respOut.failureCount == 1);
        REQUIRE(respOut.results.size() == 2);
        CHECK(respOut.results[1].errorCode == ErrorCode::NotFound);

        UnlinkPathRequest unlinkReq{};
        unlinkReq.path = "/exact/path.txt";
        unlinkReq.dryRun = true;
        unlinkReq.sessionId = "sess-u";
        unlinkReq.instanceId = "inst-u";
        auto unlinkOut = roundtripRequest(unlinkReq);
        CHECK(unlinkOut.path == unlinkReq.path);
        CHECK(unlinkOut.dryRun == true);
        CHECK(unlinkOut.sessionId == "sess-u");
        CHECK(unlinkOut.instanceId == "inst-u");
    }

    SECTION("CatRequest, CatResponse, ListRequest, ListResponse") {
        CatRequest catReq{"h-cat", "cat.txt"};
        auto catReqOut = roundtripRequest(catReq);
        CHECK(catReqOut.hash == "h-cat");
        CHECK(catReqOut.name == "cat.txt");

        CatResponse catResp{};
        catResp.hash = "h-cat";
        catResp.name = "cat.txt";
        catResp.content = std::string("\x00raw-cat\xFF", 9);
        catResp.size = 9;
        catResp.hasContent = true;
        auto catRespOut = roundtripResponse(catResp);
        CHECK(catRespOut.content == catResp.content);
        CHECK(catRespOut.size == 9);
        CHECK(catRespOut.hasContent == true);

        ListRequest listReq{};
        listReq.limit = 50;
        listReq.offset = 10;
        listReq.recentCount = 5;
        listReq.recent = true;
        listReq.format = "json";
        listReq.sortBy = "modified";
        listReq.reverse = true;
        listReq.verbose = true;
        listReq.showSnippets = true;
        listReq.showMetadata = true;
        listReq.showTags = true;
        listReq.groupBySession = true;
        listReq.snippetLength = 120;
        listReq.noSnippets = false;
        listReq.fileType = "code";
        listReq.mimeType = "text/x-c++";
        listReq.extensions = ".cpp,.h";
        listReq.binaryOnly = false;
        listReq.textOnly = true;
        listReq.createdAfter = "2025-01-01";
        listReq.createdBefore = "2026-01-01";
        listReq.modifiedAfter = "2025-02-01";
        listReq.modifiedBefore = "2026-02-01";
        listReq.indexedAfter = "2025-03-01";
        listReq.indexedBefore = "2026-03-01";
        listReq.showChanges = true;
        listReq.sinceTime = "1h";
        listReq.showDiffTags = true;
        listReq.showDeleted = true;
        listReq.changeWindow = "24h";
        listReq.tags = {"tag1", "tag2"};
        listReq.filterTags = "tag1";
        listReq.matchAllTags = true;
        listReq.namePattern = "src/*";
        listReq.pathsOnly = true;
        listReq.metadataFilters = {{"env", "prod"}};
        listReq.matchAllMetadata = true;
        listReq.latestPerName = true;
        listReq.collection = "notes-collection";
        listReq.sessionId = "sess-list";
        listReq.instanceId = "inst-list";
        auto listReqOut = roundtripRequest(listReq);
        CHECK(listReqOut.limit == 50);
        CHECK(listReqOut.offset == 10);
        CHECK(listReqOut.tags == listReq.tags);
        CHECK(listReqOut.metadataFilters == listReq.metadataFilters);
        CHECK(listReqOut.latestPerName == true);
        CHECK(listReqOut.collection == "notes-collection");
        CHECK(listReqOut.sessionId == "sess-list");
        CHECK(listReqOut.instanceId == "inst-list");

        ListResponse listResp{};
        listResp.totalCount = 1;
        listResp.queryInfo = "list-info";
        listResp.listStats = {{"scanned", "10"}};
        ListEntry entry{};
        entry.hash = "eh1";
        entry.path = "src/main.cpp";
        entry.name = "main.cpp";
        entry.fileName = "main.cpp";
        entry.size = 2048;
        entry.mimeType = "text/x-c++";
        entry.fileType = "code";
        entry.extension = ".cpp";
        entry.created = 100;
        entry.modified = 200;
        entry.indexed = 300;
        entry.snippet = "int main()";
        entry.language = "cpp";
        entry.extractionMethod = "tree-sitter";
        entry.tags = {"core"};
        entry.metadata = {{"lang", "cpp"}};
        entry.changeType = "modified";
        entry.changeTime = 250;
        entry.relevanceScore = 0.88;
        entry.matchReason = "path";
        entry.extractionStatus = "ok";
        listResp.items.push_back(entry);
        auto listRespOut = roundtripResponse(listResp);
        CHECK(listRespOut.totalCount == 1);
        CHECK(listRespOut.queryInfo == "list-info");
        CHECK(listRespOut.listStats == listResp.listStats);
        REQUIRE(listRespOut.items.size() == 1);
        CHECK(listRespOut.items[0].hash == "eh1");
        CHECK(listRespOut.items[0].tags == entry.tags);
        CHECK(listRespOut.items[0].metadata == entry.metadata);
        CHECK(listRespOut.items[0].relevanceScore == Catch::Approx(0.88));
    }
}

TEST_CASE("ProtoSerializer roundtrip: Search and Grep requests and responses",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("SearchRequest and SearchResponse") {
        SearchRequest req{};
        req.query = "hybrid retrieval";
        req.limit = 25;
        req.fuzzy = true;
        req.literalText = true;
        req.similarity = 0.65;
        req.timeout = std::chrono::milliseconds{2500};
        req.searchType = "hybrid";
        req.pathsOnly = false;
        req.showHash = true;
        req.verbose = true;
        req.jsonOutput = true;
        req.showLineNumbers = true;
        req.afterContext = 2;
        req.beforeContext = 1;
        req.context = 3;
        req.hashQuery = "abcd";
        req.pathPattern = "src/*";
        req.pathPatterns = {"src/*", "include/*"};
        req.scopePathPrefix = "src/";
        req.tags = {"search", "cpp"};
        req.matchAllTags = true;
        req.extension = ".cpp";
        req.mimeType = "text/plain";
        req.fileType = "code";
        req.textOnly = true;
        req.binaryOnly = false;
        req.createdAfter = "2025-01-01";
        req.createdBefore = "2026-01-01";
        req.modifiedAfter = "2025-02-01";
        req.modifiedBefore = "2026-02-01";
        req.indexedAfter = "2025-03-01";
        req.indexedBefore = "2026-03-01";
        req.vectorStageTimeoutMs = 300;
        req.keywordStageTimeoutMs = 200;
        req.snippetHydrationTimeoutMs = 150;
        req.useSession = true;
        req.sessionName = "sess-search";
        req.instanceId = "inst-search";
        req.collection = "codebase";
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.query == req.query);
        CHECK(reqOut.limit == 25);
        CHECK(reqOut.similarity == Catch::Approx(0.65));
        CHECK(reqOut.timeout == std::chrono::milliseconds{2500});
        CHECK(reqOut.pathPatterns == req.pathPatterns);
        CHECK(reqOut.tags == req.tags);
        CHECK(reqOut.vectorStageTimeoutMs == 300);
        CHECK(reqOut.useSession == true);
        CHECK(reqOut.sessionName == "sess-search");
        CHECK(reqOut.instanceId == "inst-search");
        CHECK(reqOut.collection == "codebase");

        SearchResponse resp{};
        resp.totalCount = 1;
        resp.elapsed = std::chrono::milliseconds{17};
        resp.traceId = "trace-1";
        resp.queryInfo = "hybrid";
        resp.searchStats = {{"vector_hits", "10"}};
        SearchResult sr{};
        sr.id = "doc-1";
        sr.path = "src/search.cpp";
        sr.title = "search.cpp";
        sr.snippet = "match here";
        sr.score = 0.95;
        sr.metadata = {{"kind", "source"}};
        resp.results.push_back(sr);
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.totalCount == 1);
        CHECK(respOut.elapsed == std::chrono::milliseconds{17});
        CHECK(respOut.traceId == "trace-1");
        CHECK(respOut.searchStats == resp.searchStats);
        REQUIRE(respOut.results.size() == 1);
        CHECK(respOut.results[0].score == Catch::Approx(0.95));
        CHECK(respOut.results[0].metadata == sr.metadata);
    }

    SECTION("GrepRequest and GrepResponse including binary-safe lines and lineNumber clamp") {
        GrepRequest req{};
        req.pattern = "ProtoBinding";
        req.path = "src/daemon";
        req.paths = {"src/daemon", "include/yams"};
        req.caseInsensitive = true;
        req.invertMatch = false;
        req.contextLines = 2;
        req.maxMatches = 100;
        req.includePatterns = {"*.cpp"};
        req.recursive = true;
        req.wholeWord = true;
        req.showLineNumbers = true;
        req.showFilename = true;
        req.noFilename = false;
        req.countOnly = false;
        req.filesOnly = false;
        req.filesWithoutMatch = false;
        req.pathsOnly = false;
        req.literalText = true;
        req.regexOnly = true;
        req.semanticLimit = 5;
        req.filterTags = {"ipc"};
        req.matchAllTags = true;
        req.colorMode = "never";
        req.beforeContext = 1;
        req.afterContext = 3;
        req.showDiff = true;
        req.scopePathPrefix = "src/";
        req.useSession = true;
        req.sessionName = "sess-grep";
        req.instanceId = "inst-grep";
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.pattern == req.pattern);
        CHECK(reqOut.paths == req.paths);
        CHECK(reqOut.filterTags == req.filterTags);
        CHECK(reqOut.useSession == true);
        CHECK(reqOut.sessionName == "sess-grep");
        CHECK(reqOut.instanceId == "inst-grep");
        CHECK_FALSE(reqOut.resultLimit.has_value());

        // An explicit 0 (no cap) must stay distinct from unset (daemon default window).
        req.resultLimit = 0;
        CHECK(roundtripRequest(req).resultLimit == std::optional<size_t>{0});
        req.resultLimit = 75;
        CHECK(roundtripRequest(req).resultLimit == std::optional<size_t>{75});

        GrepResponse resp{};
        GrepMatch m{};
        m.file = "src/bin.dat";
        m.lineNumber = std::numeric_limits<std::size_t>::max(); // exercises INT64_MAX clamp
        m.line = std::string("\x00\xFFraw-line\xFE", 11);
        m.contextBefore = {std::string("\x80"
                                       "before",
                                       7)};
        m.contextAfter = {std::string("after\xFF", 6)};
        m.matchType = "regex";
        m.confidence = 1.0;
        m.hash = "h-bin";
        resp.matches.push_back(m);
        resp.totalMatches = 1;
        resp.filesSearched = 4;
        resp.regexMatches = 1;
        resp.semanticMatches = 0;
        resp.executionTimeMs = 12;
        resp.queryInfo = "grep";
        resp.searchStats = {{"mode", "regex"}};
        resp.filesWith = {"src/bin.dat"};
        resp.filesWithout = {"src/other.dat"};
        resp.pathsOnly = {"src/bin.dat"};
        auto respOut = roundtripResponse(resp);
        REQUIRE(respOut.matches.size() == 1);
        CHECK(respOut.matches[0].lineNumber ==
              static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()));
        CHECK(respOut.matches[0].line == m.line);
        CHECK(respOut.matches[0].contextBefore == m.contextBefore);
        CHECK(respOut.matches[0].contextAfter == m.contextAfter);
        CHECK(respOut.matches[0].hash == "h-bin");
        CHECK(respOut.filesWith == resp.filesWith);
        CHECK(respOut.filesWithout == resp.filesWithout);
        CHECK(respOut.pathsOnly == resp.pathsOnly);
    }
}

TEST_CASE("ProtoSerializer roundtrip: Embeddings, Models, Streaming Events",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("GenerateEmbeddingRequest and EmbeddingResponse") {
        GenerateEmbeddingRequest req{"hello embeddings", "bge-small", true};
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.text == req.text);
        CHECK(reqOut.modelName == req.modelName);
        CHECK(reqOut.normalize == true);

        EmbeddingResponse resp{};
        resp.embedding = {0.1F, 0.2F, -0.3F, 0.4F};
        resp.dimensions = 4;
        resp.modelUsed = "bge-small";
        resp.processingTimeMs = 11;
        auto respOut = roundtripResponse(resp);
        REQUIRE(respOut.embedding.size() == 4);
        CHECK(respOut.embedding[2] == Catch::Approx(-0.3F));
        CHECK(respOut.dimensions == 4);
        CHECK(respOut.modelUsed == "bge-small");
        CHECK(respOut.processingTimeMs == 11);
    }

    SECTION("BatchEmbeddingRequest and BatchEmbeddingResponse") {
        BatchEmbeddingRequest req{};
        req.texts = {"one", "two"};
        req.modelName = "bge-small";
        req.normalize = true;
        req.batchSize = 16;
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.texts == req.texts);
        CHECK(reqOut.modelName == "bge-small");
        CHECK(reqOut.batchSize == 16);

        BatchEmbeddingResponse resp{};
        resp.embeddings = {{0.5F, 0.5F}, {-0.5F, 0.5F}};
        resp.dimensions = 2;
        resp.modelUsed = "bge-small";
        resp.processingTimeMs = 23;
        resp.successCount = 2;
        resp.failureCount = 0;
        auto respOut = roundtripResponse(resp);
        REQUIRE(respOut.embeddings.size() == 2);
        CHECK(respOut.embeddings[1][0] == Catch::Approx(-0.5F));
        CHECK(respOut.dimensions == 2);
        CHECK(respOut.successCount == 2);
    }

    SECTION("EmbedDocumentsRequest, EmbedDocumentsResponse, and EmbeddingEvent") {
        EmbedDocumentsRequest req{};
        req.documentHashes = {"h1", "h2", "h3"};
        req.modelName = "bge-small";
        req.normalize = true;
        req.batchSize = 8;
        req.skipExisting = true;
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.documentHashes == req.documentHashes);
        CHECK(reqOut.batchSize == 8);
        CHECK(reqOut.skipExisting == true);

        EmbedDocumentsResponse resp{3, 2, 1, 0};
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.requested == 3);
        CHECK(respOut.embedded == 2);
        CHECK(respOut.skipped == 1);
        CHECK(respOut.failed == 0);

        EmbeddingEvent ev{};
        ev.modelName = "bge-small";
        ev.processed = 10;
        ev.total = 20;
        ev.success = 9;
        ev.failure = 1;
        ev.inserted = 9;
        ev.phase = "embedding";
        ev.message = "halfway";
        auto evOut = roundtripResponse(ev);
        CHECK(evOut.modelName == "bge-small");
        CHECK(evOut.processed == 10);
        CHECK(evOut.total == 20);
        CHECK(evOut.success == 9);
        CHECK(evOut.failure == 1);
        CHECK(evOut.inserted == 9);
        CHECK(evOut.phase == "embedding");
        CHECK(evOut.message == "halfway");
    }

    SECTION("LoadModel, UnloadModel, ModelStatus, ModelLoadEvent") {
        LoadModelRequest loadReq{"bge-small", true, R"({"threads":4})"};
        auto loadReqOut = roundtripRequest(loadReq);
        CHECK(loadReqOut.modelName == "bge-small");
        CHECK(loadReqOut.preload == true);
        CHECK(loadReqOut.optionsJson == loadReq.optionsJson);

        ModelLoadEvent loadEv{"bge-small", "downloading", 1000, 500, "50%"};
        auto loadEvOut = roundtripResponse(loadEv);
        CHECK(loadEvOut.modelName == "bge-small");
        CHECK(loadEvOut.phase == "downloading");
        CHECK(loadEvOut.bytesTotal == 1000);
        CHECK(loadEvOut.bytesLoaded == 500);
        CHECK(loadEvOut.message == "50%");

        ModelLoadResponse loadResp{};
        loadResp.success = true;
        loadResp.modelName = "bge-small";
        auto loadRespOut = roundtripResponse(loadResp);
        CHECK(loadRespOut.success == true);
        CHECK(loadRespOut.modelName == "bge-small");

        UnloadModelRequest unloadReq{"bge-small", true};
        auto unloadReqOut = roundtripRequest(unloadReq);
        CHECK(unloadReqOut.modelName == "bge-small");
        CHECK(unloadReqOut.force == true);

        ModelStatusRequest msReq{"bge-small", true};
        auto msReqOut = roundtripRequest(msReq);
        CHECK(msReqOut.modelName == "bge-small");
        CHECK(msReqOut.detailed == true);

        ModelStatusResponse msLoaded{};
        ModelStatusResponse::ModelDetails det{};
        det.name = "bge-small";
        det.loaded = true;
        msLoaded.models.push_back(det);
        auto msLoadedOut = roundtripResponse(msLoaded);
        REQUIRE(msLoadedOut.models.size() == 1);
        CHECK(msLoadedOut.models[0].name == "bge-small");
        CHECK(msLoadedOut.models[0].loaded == true);

        ModelStatusResponse msUnloaded{};
        det.loaded = false;
        msUnloaded.models.push_back(det);
        auto msUnloadedOut = roundtripResponse(msUnloaded);
        REQUIRE(msUnloadedOut.models.size() == 1);
        CHECK(msUnloadedOut.models[0].loaded == false);

        ModelStatusResponse msEmpty{};
        auto msEmptyOut = roundtripResponse(msEmpty);
        CHECK(msEmptyOut.models.empty());
    }
}

TEST_CASE("ProtoSerializer roundtrip: Downloads, Plugins, Sessions, History, Prune",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("Download, DownloadStatus, CancelDownloadJob, ListDownloadJobs") {
        DownloadRequest dlReq{};
        dlReq.url = "https://example.com/archive.tar.gz";
        dlReq.outputPath = "/tmp/archive.tar.gz";
        dlReq.checksum = "sha256:1234";
        dlReq.tags = {"download", "archive"};
        dlReq.metadata = {{"source", "mirror"}};
        dlReq.quiet = true;
        auto dlReqOut = roundtripRequest(dlReq);
        CHECK(dlReqOut.url == dlReq.url);
        CHECK(dlReqOut.outputPath == dlReq.outputPath);
        CHECK(dlReqOut.checksum == dlReq.checksum);
        CHECK(dlReqOut.tags == dlReq.tags);
        CHECK(dlReqOut.metadata == dlReq.metadata);
        CHECK(dlReqOut.quiet == true);

        DownloadStatusRequest stReq{"job-42"};
        CHECK(roundtripRequest(stReq).jobId == "job-42");

        CancelDownloadJobRequest cancelReq{"job-42"};
        CHECK(roundtripRequest(cancelReq).jobId == "job-42");

        ListDownloadJobsRequest listReq{25};
        CHECK(roundtripRequest(listReq).limit == 25);

        DownloadResponse dlResp{};
        dlResp.url = dlReq.url;
        dlResp.localPath = dlReq.outputPath;
        dlResp.hash = "h-dl";
        dlResp.jobId = "job-42";
        dlResp.state = "completed";
        dlResp.createdAtMs = 1700000100000ULL;
        dlResp.updatedAtMs = 1700000200000ULL;
        dlResp.size = 65536;
        dlResp.success = true;
        dlResp.error = "";
        auto dlRespOut = roundtripResponse(dlResp);
        CHECK(dlRespOut.jobId == "job-42");
        CHECK(dlRespOut.state == "completed");
        CHECK(dlRespOut.createdAtMs == 1700000100000ULL);
        CHECK(dlRespOut.updatedAtMs == 1700000200000ULL);
        CHECK(dlRespOut.size == 65536);
        CHECK(dlRespOut.success == true);

        ListDownloadJobsResponse listResp{};
        listResp.jobs.push_back(dlResp);
        DownloadResponse failedJob = dlResp;
        failedJob.jobId = "job-43";
        failedJob.state = "failed";
        failedJob.success = false;
        failedJob.error = "http 503";
        listResp.jobs.push_back(failedJob);
        auto listRespOut = roundtripResponse(listResp);
        REQUIRE(listRespOut.jobs.size() == 2);
        CHECK(listRespOut.jobs[1].jobId == "job-43");
        CHECK(listRespOut.jobs[1].error == "http 503");
        CHECK(listRespOut.jobs[1].success == false);
    }

    SECTION("PluginScan, PluginLoad, PluginUnload, PluginTrustList/Add/Remove") {
        PluginScanRequest scanReq{"/opt/yams/plugins", "zpdf"};
        auto scanReqOut = roundtripRequest(scanReq);
        CHECK(scanReqOut.dir == "/opt/yams/plugins");
        CHECK(scanReqOut.target == "zpdf");

        PluginRecord rec{};
        rec.name = "zpdf";
        rec.version = "1.2.3";
        rec.abiVersion = 2;
        rec.path = "/opt/yams/plugins/libzpdf.dylib";
        rec.manifestJson = R"({"name":"zpdf"})";
        rec.interfaces = {"content_extractor_v1"};

        PluginScanResponse scanResp{};
        scanResp.plugins.push_back(rec);
        auto scanRespOut = roundtripResponse(scanResp);
        REQUIRE(scanRespOut.plugins.size() == 1);
        CHECK(scanRespOut.plugins[0].name == "zpdf");
        CHECK(scanRespOut.plugins[0].abiVersion == 2);
        CHECK(scanRespOut.plugins[0].interfaces == rec.interfaces);

        PluginLoadRequest loadReq{"zpdf", R"({"ocr":false})", true};
        auto loadReqOut = roundtripRequest(loadReq);
        CHECK(loadReqOut.pathOrName == "zpdf");
        CHECK(loadReqOut.configJson == loadReq.configJson);
        CHECK(loadReqOut.dryRun == true);

        PluginLoadResponse loadResp{true, "loaded ok", rec};
        auto loadRespOut = roundtripResponse(loadResp);
        CHECK(loadRespOut.loaded == true);
        CHECK(loadRespOut.message == "loaded ok");
        CHECK(loadRespOut.record.name == "zpdf");

        PluginUnloadRequest unloadReq{"zpdf"};
        CHECK(roundtripRequest(unloadReq).name == "zpdf");

        PluginTrustListRequest tlReq{};
        (void)roundtripRequest(tlReq);

        PluginTrustListResponse tlResp{{"/opt/yams/plugins", "/usr/local/lib/yams"}};
        CHECK(roundtripResponse(tlResp).paths == tlResp.paths);

        PluginTrustAddRequest taReq{"/opt/yams/plugins"};
        CHECK(roundtripRequest(taReq).path == "/opt/yams/plugins");

        PluginTrustRemoveRequest trReq{"/opt/yams/plugins"};
        CHECK(roundtripRequest(trReq).path == "/opt/yams/plugins");
    }

    SECTION("PrepareSession, UseSession, FileHistory, Prune") {
        PrepareSessionRequest psReq{};
        psReq.sessionName = "work";
        psReq.cores = 4;
        psReq.memoryGb = 8;
        psReq.timeMs = 500;
        psReq.aggressive = true;
        psReq.limit = 100;
        psReq.snippetLen = 256;
        auto psReqOut = roundtripRequest(psReq);
        CHECK(psReqOut.sessionName == "work");
        CHECK(psReqOut.cores == 4);
        CHECK(psReqOut.memoryGb == 8);
        CHECK(psReqOut.timeMs == 500);
        CHECK(psReqOut.aggressive == true);
        CHECK(psReqOut.limit == 100);
        CHECK(psReqOut.snippetLen == 256);

        PrepareSessionResponse psResp{42, "warmed"};
        auto psRespOut = roundtripResponse(psResp);
        CHECK(psRespOut.warmedCount == 42);
        CHECK(psRespOut.message == "warmed");

        UseSessionRequest usReq{"work"};
        CHECK(roundtripRequest(usReq).session_name == "work");

        FileHistoryRequest fhReq{"src/main.cpp"};
        CHECK(roundtripRequest(fhReq).filepath == "src/main.cpp");

        FileHistoryResponse fhResp{};
        fhResp.filepath = "src/main.cpp";
        fhResp.versions = {
            FileVersion{"snap-1", "h1", 100, 1700000001, 1},
            FileVersion{"snap-2", "h2", 150, 1700000002, 2},
        };
        fhResp.totalVersions = 2;
        fhResp.found = true;
        fhResp.message = "ok";
        auto fhRespOut = roundtripResponse(fhResp);
        CHECK(fhRespOut.filepath == "src/main.cpp");
        CHECK(fhRespOut.totalVersions == 2);
        CHECK(fhRespOut.found == true);
        REQUIRE(fhRespOut.versions.size() == 2);
        CHECK(fhRespOut.versions[1].snapshotId == "snap-2");
        CHECK(fhRespOut.versions[1].version == 2);

        PruneRequest prReq{};
        prReq.categories = {"build-artifacts", "cache"};
        prReq.extensions = {".o", ".tmp"};
        prReq.olderThan = "30d";
        prReq.largerThan = "10MB";
        prReq.smallerThan = "1GB";
        prReq.excludePatterns = {"keep/*"};
        prReq.dryRun = true;
        prReq.verbose = true;
        auto prReqOut = roundtripRequest(prReq);
        CHECK(prReqOut.categories == prReq.categories);
        CHECK(prReqOut.extensions == prReq.extensions);
        CHECK(prReqOut.olderThan == "30d");
        CHECK(prReqOut.excludePatterns == prReq.excludePatterns);
        CHECK(prReqOut.dryRun == true);

        PruneResponse prResp{};
        prResp.filesDeleted = 10;
        prResp.filesFailed = 1;
        prResp.totalBytesFreed = 1048576;
        prResp.categoryCounts = {{"cache", 10}};
        prResp.categorySizes = {{"cache", 1048576}};
        prResp.deletedPaths = {"a.o", "b.o"};
        prResp.failedPaths = {"locked.o"};
        prResp.errorMessage = "partial";
        prResp.statusMessage = "done";
        auto prRespOut = roundtripResponse(prResp);
        CHECK(prRespOut.filesDeleted == 10);
        CHECK(prRespOut.filesFailed == 1);
        CHECK(prRespOut.totalBytesFreed == 1048576);
        CHECK(prRespOut.categoryCounts == prResp.categoryCounts);
        CHECK(prRespOut.categorySizes == prResp.categorySizes);
        CHECK(prRespOut.deletedPaths == prResp.deletedPaths);
        CHECK(prRespOut.failedPaths == prResp.failedPaths);
        CHECK(prRespOut.errorMessage == "partial");
        CHECK(prRespOut.statusMessage == "done");
    }
}

TEST_CASE("ProtoSerializer roundtrip: Graph, KG, Metadata, Snapshots, Restore, Repair",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("GraphRepair, GraphValidate, KgIngest, KgRemove") {
        GraphRepairRequest grReq{true};
        CHECK(roundtripRequest(grReq).dryRun == true);

        GraphRepairResponse grResp{5, 3, 12, 1, {"orphan fixed"}, true};
        auto grRespOut = roundtripResponse(grResp);
        CHECK(grRespOut.nodesCreated == 5);
        CHECK(grRespOut.nodesUpdated == 3);
        CHECK(grRespOut.edgesCreated == 12);
        CHECK(grRespOut.errors == 1);
        CHECK(grRespOut.issues == grResp.issues);
        CHECK(grRespOut.dryRun == true);

        GraphValidateRequest gvReq{};
        (void)roundtripRequest(gvReq);

        GraphValidateResponse gvResp{100, 250, 2, 1, {"node 99 isolated"}};
        auto gvRespOut = roundtripResponse(gvResp);
        CHECK(gvRespOut.totalNodes == 100);
        CHECK(gvRespOut.totalEdges == 250);
        CHECK(gvRespOut.orphanedNodes == 2);
        CHECK(gvRespOut.unreachableNodes == 1);
        CHECK(gvRespOut.issues == gvResp.issues);

        KgIngestRequest kgReq{};
        kgReq.nodes = {KgIngestNode{"doc:1", "Doc 1", "document", R"({"k":"v"})"}};
        kgReq.edges = {KgIngestEdge{"doc:1", "ent:2", "mentions", 0.9F, R"({"p":1})"}};
        kgReq.aliases = {KgIngestAlias{"ent:2", "Entity Two", "ner", 0.85F}};
        kgReq.documentHash = "dochash";
        kgReq.skipExistingNodes = true;
        kgReq.skipExistingEdges = true;
        kgReq.ns = "custom-ns";
        auto kgReqOut = roundtripRequest(kgReq);
        REQUIRE(kgReqOut.nodes.size() == 1);
        CHECK(kgReqOut.nodes[0].nodeKey == "doc:1");
        REQUIRE(kgReqOut.edges.size() == 1);
        CHECK(kgReqOut.edges[0].weight == Catch::Approx(0.9F));
        REQUIRE(kgReqOut.aliases.size() == 1);
        CHECK(kgReqOut.aliases[0].confidence == Catch::Approx(0.85F));
        CHECK(kgReqOut.documentHash == "dochash");
        CHECK(kgReqOut.skipExistingNodes == true);
        CHECK(kgReqOut.ns == "custom-ns");

        KgIngestResponse kgResp{};
        kgResp.nodesInserted = 1;
        kgResp.nodesSkipped = 2;
        kgResp.edgesInserted = 3;
        kgResp.edgesSkipped = 4;
        kgResp.aliasesInserted = 5;
        kgResp.aliasesSkipped = 6;
        kgResp.errors = {"minor warn"};
        kgResp.success = true;
        kgResp.nodesUpdated = 7;
        kgResp.edgesUpdated = 8;
        kgResp.unresolvedEdges = {
            KgIngestUnresolvedEdge{"doc:1", "missing:9", "refs", false, true}};
        kgResp.aliasesUpdated = 9;
        kgResp.nsConflicts = {
            KgIngestNsConflict{"node", "doc:1", "", "", "", "ns-a", "ns-b", "owned by ns-a"}};
        auto kgRespOut = roundtripResponse(kgResp);
        CHECK(kgRespOut.nodesInserted == 1);
        CHECK(kgRespOut.aliasesUpdated == 9);
        REQUIRE(kgRespOut.unresolvedEdges.size() == 1);
        CHECK(kgRespOut.unresolvedEdges[0].dstMissing == true);
        REQUIRE(kgRespOut.nsConflicts.size() == 1);
        CHECK(kgRespOut.nsConflicts[0].existingNs == "ns-a");
        CHECK(kgRespOut.nsConflicts[0].requestedNs == "ns-b");

        KgRemoveRequest remReq{"custom-ns", "mentions", true, true};
        auto remReqOut = roundtripRequest(remReq);
        CHECK(remReqOut.ns == "custom-ns");
        CHECK(remReqOut.relation == "mentions");
        CHECK(remReqOut.dryRun == true);
        CHECK(remReqOut.includeForeignEdges == true);

        KgRemoveResponse remResp{4, 9, true, 2, false};
        auto remRespOut = roundtripResponse(remResp);
        CHECK(remRespOut.nodesRemoved == 4);
        CHECK(remRespOut.edgesRemoved == 9);
        CHECK(remRespOut.dryRun == true);
        CHECK(remRespOut.foreignEdgesRemoved == 2);
        CHECK(remRespOut.refused == false);
    }

    SECTION("GraphLink and GraphUnlink requests/responses") {
        GraphLinkRequest linkReq{};
        linkReq.src = "findings/security/f-1.md";
        linkReq.dst = "tasks/t-1.json";
        linkReq.relation = "SUPPORTS";
        linkReq.weight = 0.75f;
        linkReq.ns = "opencode-blackboard";
        linkReq.note = "verified";
        linkReq.properties = {{"source", "ci"}, {"tier", "1"}};
        linkReq.cwd = "/workspace";
        auto linkReqOut = roundtripRequest(linkReq);
        CHECK(linkReqOut.src == linkReq.src);
        CHECK(linkReqOut.dst == linkReq.dst);
        CHECK(linkReqOut.relation == linkReq.relation);
        CHECK(linkReqOut.weight == Catch::Approx(0.75f));
        CHECK(linkReqOut.ns == "opencode-blackboard");
        CHECK(linkReqOut.note == "verified");
        REQUIRE(linkReqOut.properties.size() == 2);
        CHECK(linkReqOut.properties[0].first == "source");
        CHECK(linkReqOut.properties[0].second == "ci");
        CHECK(linkReqOut.cwd == "/workspace");

        GraphLinkRequest zeroWeight{};
        zeroWeight.weight = 0.0f;
        CHECK(roundtripRequest(zeroWeight).weight == 0.0f);

        // A client that leaves weight unset gets 1.0, not proto3's implicit 0.
        GraphLinkRequest weightOnly{};
        weightOnly.weight = 0.5f;
        auto encoded = ProtoSerializer::encode_payload(makeRequestMsg(weightOnly, 7));
        REQUIRE(encoded.has_value());
        auto bytes = encoded.value();
        // graph_link_request (field 193, length 5) holding only weight (field 4, fixed32).
        const std::vector<uint8_t> weightField{0x8A, 0x0C, 0x05, 0x25};
        auto at = std::search(bytes.begin(), bytes.end(), weightField.begin(), weightField.end());
        REQUIRE(at != bytes.end());
        at[2] = 0x00;
        bytes.erase(at + 3, at + 8);
        auto decoded = ProtoSerializer::decode_payload(std::span<const uint8_t>{bytes});
        REQUIRE(decoded.has_value());
        const auto& unsetReq = std::get<Request>(decoded.value().payload);
        REQUIRE(std::holds_alternative<GraphLinkRequest>(unsetReq));
        CHECK(std::get<GraphLinkRequest>(unsetReq).weight == 1.0f);

        GraphLinkResponse linkResp{};
        linkResp.srcNodeKey = "doc:aaa";
        linkResp.dstNodeKey = "doc:bbb";
        linkResp.relation = "supports";
        linkResp.weight = 0.75f;
        linkResp.ns = "opencode-blackboard";
        linkResp.success = true;
        linkResp.inserted = true;
        linkResp.nodesInserted = 2;
        linkResp.propertiesJson = R"({"ns":"opencode-blackboard","note":"verified"})";
        auto linkRespOut = roundtripResponse(linkResp);
        CHECK(linkRespOut.srcNodeKey == "doc:aaa");
        CHECK(linkRespOut.dstNodeKey == "doc:bbb");
        CHECK(linkRespOut.relation == "supports");
        CHECK(linkRespOut.weight == Catch::Approx(0.75f));
        CHECK(linkRespOut.ns == "opencode-blackboard");
        CHECK(linkRespOut.success);
        CHECK(linkRespOut.inserted);
        CHECK(linkRespOut.nodesInserted == 2);
        CHECK(linkRespOut.propertiesJson == linkResp.propertiesJson);

        GraphUnlinkRequest unlinkReq{};
        unlinkReq.src = "doc:aaa";
        unlinkReq.dst = "doc:bbb";
        unlinkReq.relation = "supports";
        unlinkReq.ns = "opencode-blackboard";
        unlinkReq.dryRun = true;
        unlinkReq.cwd = "/workspace";
        auto unlinkReqOut = roundtripRequest(unlinkReq);
        CHECK(unlinkReqOut.src == "doc:aaa");
        CHECK(unlinkReqOut.dst == "doc:bbb");
        CHECK(unlinkReqOut.relation == "supports");
        CHECK(unlinkReqOut.ns == "opencode-blackboard");
        CHECK(unlinkReqOut.dryRun);
        CHECK(unlinkReqOut.cwd == "/workspace");

        GraphUnlinkResponse unlinkResp{};
        unlinkResp.srcNodeKey = "doc:aaa";
        unlinkResp.dstNodeKey = "doc:bbb";
        unlinkResp.relation = "supports";
        unlinkResp.ns = "opencode-blackboard";
        unlinkResp.matched = true;
        unlinkResp.removed = true;
        unlinkResp.refused = false;
        auto unlinkRespOut = roundtripResponse(unlinkResp);
        CHECK(unlinkRespOut.srcNodeKey == "doc:aaa");
        CHECK(unlinkRespOut.dstNodeKey == "doc:bbb");
        CHECK(unlinkRespOut.relation == "supports");
        CHECK(unlinkRespOut.ns == "opencode-blackboard");
        CHECK(unlinkRespOut.matched);
        CHECK(unlinkRespOut.removed);
        CHECK_FALSE(unlinkRespOut.refused);
    }

    SECTION("GraphQueryRequest and GraphQueryResponse") {
        GraphQueryRequest req{};
        req.documentHash = "dh";
        req.documentName = "main.cpp";
        req.snapshotId = "snap-1";
        req.nodeId = 42;
        req.listByType = true;
        req.nodeType = "document";
        req.nodeKey = "doc:dh";
        req.listTypes = true;
        req.listRelations = true;
        req.searchMode = true;
        req.searchPattern = "main*";
        req.relationFilters = {"references", "similar_to"};
        req.maxDepth = 3;
        req.maxResults = 100;
        req.maxResultsPerDepth = 25;
        req.reverseTraversal = true;
        req.isolatedMode = true;
        req.isolatedRelation = "references";
        req.scopeToSnapshot = true;
        req.offset = 5;
        req.limit = 20;
        req.includeEdgeProperties = true;
        req.includeNodeProperties = true;
        req.hydrateFully = true;
        req.scopePathPrefix = "src/";
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.nodeId == 42);
        CHECK(reqOut.listTypes == true);
        CHECK(reqOut.listRelations == true);
        CHECK(reqOut.relationFilters == req.relationFilters);
        CHECK(reqOut.maxDepth == 3);
        CHECK(reqOut.hydrateFully == true);
        CHECK(reqOut.scopePathPrefix == "src/");

        GraphQueryResponse resp{};
        resp.originNode =
            GraphNode{1, "doc:1", "main.cpp", "document", "dh", "src/main.cpp", "snap-1", 0, "{}"};
        resp.connectedNodes = {GraphNode{2, "doc:2", "util.cpp", "document", "uh", "src/util.cpp",
                                         "snap-1", 1, R"({"a":1})"}};
        resp.edges = {GraphEdge{10, 1, 2, "references", 0.8F, R"({"w":1})"}};
        resp.totalNodesFound = 2;
        resp.totalEdgesTraversed = 1;
        resp.truncated = false;
        resp.maxDepthReached = 1;
        resp.queryTimeMs = 4;
        resp.kgAvailable = true;
        resp.warning = "none";
        resp.nodeTypeCounts = {{"document", 2}};
        resp.relationTypeCounts = {{"references", 1}};
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.originNode.nodeKey == "doc:1");
        REQUIRE(respOut.connectedNodes.size() == 1);
        CHECK(respOut.connectedNodes[0].distance == 1);
        REQUIRE(respOut.edges.size() == 1);
        CHECK(respOut.edges[0].relation == "references");
        CHECK(respOut.nodeTypeCounts == resp.nodeTypeCounts);
        CHECK(respOut.relationTypeCounts == resp.relationTypeCounts);
    }

    SECTION("GraphExplore, GraphSymbolLookup, GraphTrace requests and responses") {
        GraphExploreRequest expReq{};
        expReq.query = "ProtoSerializer";
        expReq.maxFiles = 5;
        expReq.maxSymbols = 10;
        expReq.maxTotalChars = 8000;
        expReq.maxCharsPerFile = 2000;
        expReq.maxSnippetLines = 40;
        expReq.includeLineNumbers = true;
        expReq.includeRelationships = true;
        expReq.includeCode = true;
        expReq.includeTests = false;
        expReq.scopePathPrefix = "src/daemon";
        auto expReqOut = roundtripRequest(expReq);
        CHECK(expReqOut.query == "ProtoSerializer");
        CHECK(expReqOut.maxFiles == 5);
        CHECK(expReqOut.scopePathPrefix == "src/daemon");

        GraphExploreResponse expResp{};
        expResp.query = "ProtoSerializer";
        expResp.entrySymbols = {makeSampleSymbol("a", true), makeSampleSymbol("gen", false)};
        expResp.files = {makeSampleSnippet("a", true), makeSampleSnippet("test", false)};
        expResp.relationships = {makeSampleRelation("calls")};
        expResp.warnings = {"truncated snippet"};
        expResp.totalSymbolsConsidered = 15;
        expResp.totalFilesConsidered = 6;
        expResp.emittedChars = 1234;
        expResp.kgAvailable = true;
        expResp.truncated = true;
        expResp.snippetRenderMicros = 450;
        expResp.snippetsRendered = 2;
        auto expRespOut = roundtripResponse(expResp);
        CHECK(expRespOut.query == expResp.query);
        REQUIRE(expRespOut.entrySymbols.size() == 2);
        checkSymbolEq(expRespOut.entrySymbols[0], expResp.entrySymbols[0]);
        checkSymbolEq(expRespOut.entrySymbols[1], expResp.entrySymbols[1]);
        REQUIRE(expRespOut.files.size() == 2);
        checkSnippetEq(expRespOut.files[0], expResp.files[0]);
        checkSnippetEq(expRespOut.files[1], expResp.files[1]);
        REQUIRE(expRespOut.relationships.size() == 1);
        checkRelationEq(expRespOut.relationships[0], expResp.relationships[0]);
        CHECK(expRespOut.snippetRenderMicros == 450);

        GraphSymbolLookupRequest symReq{};
        symReq.symbol = "encode_payload";
        symReq.hasFile = true;
        symReq.file = "src/daemon/ipc/proto_serializer.cpp";
        symReq.hasLine = true;
        symReq.line = 4004;
        symReq.maxFiles = 4;
        symReq.maxSymbols = 8;
        symReq.maxTotalChars = 4000;
        symReq.maxCharsPerFile = 1000;
        symReq.maxSnippetLines = 20;
        symReq.includeLineNumbers = true;
        symReq.includeCode = true;
        auto symReqOut = roundtripRequest(symReq);
        CHECK(symReqOut.symbol == "encode_payload");
        CHECK(symReqOut.hasFile == true);
        CHECK(symReqOut.hasLine == true);
        CHECK(symReqOut.line == 4004);

        GraphSymbolLookupResponse symResp{};
        symResp.symbol = "encode_payload";
        symResp.matches = {makeSampleSymbol("a", true)};
        symResp.snippets = {makeSampleSnippet("a", true)};
        symResp.trail = {makeSampleRelation("defined_in")};
        symResp.warnings = {"ambiguous"};
        symResp.ambiguous = true;
        symResp.truncated = false;
        symResp.snippetRenderMicros = 220;
        symResp.snippetsRendered = 1;
        auto symRespOut = roundtripResponse(symResp);
        CHECK(symRespOut.symbol == "encode_payload");
        CHECK(symRespOut.ambiguous == true);
        REQUIRE(symRespOut.matches.size() == 1);
        checkSymbolEq(symRespOut.matches[0], symResp.matches[0]);
        REQUIRE(symRespOut.snippets.size() == 1);
        checkSnippetEq(symRespOut.snippets[0], symResp.snippets[0]);
        REQUIRE(symRespOut.trail.size() == 1);
        checkRelationEq(symRespOut.trail[0], symResp.trail[0]);

        GraphTraceRequest trReq{};
        trReq.from = "sym:a";
        trReq.to = "sym:b";
        trReq.maxDepth = 4;
        trReq.maxFiles = 5;
        trReq.maxSymbols = 10;
        trReq.maxTotalChars = 5000;
        trReq.maxCharsPerFile = 1500;
        trReq.maxSnippetLines = 30;
        trReq.includeLineNumbers = true;
        auto trReqOut = roundtripRequest(trReq);
        CHECK(trReqOut.from == "sym:a");
        CHECK(trReqOut.to == "sym:b");
        CHECK(trReqOut.maxDepth == 4);

        GraphTraceResponse trResp{};
        trResp.from = "sym:a";
        trResp.to = "sym:b";
        trResp.path = {makeSampleRelation("calls")};
        trResp.snippets = {makeSampleSnippet("b", false)};
        trResp.warnings = {"partial"};
        trResp.found = true;
        trResp.truncated = false;
        trResp.snippetRenderMicros = 111;
        trResp.snippetsRendered = 1;
        auto trRespOut = roundtripResponse(trResp);
        CHECK(trRespOut.found == true);
        REQUIRE(trRespOut.path.size() == 1);
        checkRelationEq(trRespOut.path[0], trResp.path[0]);
        REQUIRE(trRespOut.snippets.size() == 1);
        checkSnippetEq(trRespOut.snippets[0], trResp.snippets[0]);
    }

    SECTION("MetadataValueCounts, ListSnapshots, RestoreCollection, RestoreSnapshot") {
        MetadataValueCountsRequest mvcReq{{"tag", "author"}};
        CHECK(roundtripRequest(mvcReq).keys == mvcReq.keys);

        MetadataValueCountsResponse mvcResp{};
        mvcResp.valueCounts["tag"] = {{"cpp", 12}, {"ipc", 4}};
        auto mvcRespOut = roundtripResponse(mvcResp);
        CHECK(mvcRespOut.valueCounts == mvcResp.valueCounts);

        ListSnapshotsRequest lsReq{};
        (void)roundtripRequest(lsReq);

        ListSnapshotsResponse lsResp{};
        lsResp.snapshots = {SnapshotInfo{"snap-1", "release-1", "2026-01-01T00:00:00Z", 42}};
        lsResp.totalCount = 1;
        auto lsRespOut = roundtripResponse(lsResp);
        CHECK(lsRespOut.totalCount == 1);
        REQUIRE(lsRespOut.snapshots.size() == 1);
        CHECK(lsRespOut.snapshots[0].id == "snap-1");
        CHECK(lsRespOut.snapshots[0].documentCount == 42);

        RestoreCollectionRequest rcReq{};
        rcReq.collection = "docs";
        rcReq.outputDirectory = "/tmp/restore";
        rcReq.layoutTemplate = "{path}";
        rcReq.includePatterns = {"*.md"};
        rcReq.excludePatterns = {"draft/*"};
        rcReq.overwrite = true;
        rcReq.createDirs = true;
        rcReq.dryRun = true;
        auto rcReqOut = roundtripRequest(rcReq);
        CHECK(rcReqOut.collection == "docs");
        CHECK(rcReqOut.includePatterns == rcReq.includePatterns);
        CHECK(rcReqOut.overwrite == true);

        RestoreCollectionResponse rcResp{};
        rcResp.filesRestored = 1;
        rcResp.dryRun = true;
        rcResp.files = {RestoredFile{"a.md", "h1", 128, false, ""},
                        RestoredFile{"b.md", "h2", 256, true, "exists"}};
        auto rcRespOut = roundtripResponse(rcResp);
        CHECK(rcRespOut.filesRestored == 1);
        REQUIRE(rcRespOut.files.size() == 2);
        CHECK(rcRespOut.files[1].skipped == true);
        CHECK(rcRespOut.files[1].skipReason == "exists");

        RestoreSnapshotRequest rsReq{};
        rsReq.snapshotId = "snap-1";
        rsReq.outputDirectory = "/tmp/restore-snap";
        rsReq.layoutTemplate = "{name}";
        rsReq.includePatterns = {"*"};
        rsReq.excludePatterns = {"*.tmp"};
        rsReq.overwrite = false;
        rsReq.createDirs = true;
        rsReq.dryRun = false;
        auto rsReqOut = roundtripRequest(rsReq);
        CHECK(rsReqOut.snapshotId == "snap-1");
        CHECK(rsReqOut.excludePatterns == rsReq.excludePatterns);

        RestoreSnapshotResponse rsResp{};
        rsResp.filesRestored = 2;
        rsResp.dryRun = false;
        rsResp.files = {RestoredFile{"x.cpp", "hx", 512, false, ""}};
        auto rsRespOut = roundtripResponse(rsResp);
        CHECK(rsRespOut.filesRestored == 2);
        REQUIRE(rsRespOut.files.size() == 1);
        CHECK(rsRespOut.files[0].hash == "hx");
    }

    SECTION("RepairRequest, RepairEvent, RepairResponse") {
        RepairRequest req{};
        req.repairOrphans = true;
        req.repairMime = true;
        req.repairDownloads = true;
        req.repairPathTree = true;
        req.repairChunks = true;
        req.repairBlockRefs = true;
        req.repairFts5 = true;
        req.repairEmbeddings = true;
        req.repairStuckDocs = true;
        req.repairGraph = true;
        req.repairTopology = true;
        req.repairDedupe = true;
        req.optimizeDb = true;
        req.repairAll = true;
        req.dryRun = true;
        req.verbose = true;
        req.force = true;
        req.foreground = true;
        req.embeddingModel = "bge-small";
        req.includeMime = {"text/plain", "text/markdown"};
        req.maxRetries = 5;
        req.removeCorrupt = true;
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.repairOrphans == true);
        CHECK(reqOut.repairTopology == true);
        CHECK(reqOut.repairDedupe == true);
        CHECK(reqOut.optimizeDb == true);
        CHECK(reqOut.embeddingModel == "bge-small");
        CHECK(reqOut.includeMime == req.includeMime);
        CHECK(reqOut.maxRetries == 5);
        CHECK(reqOut.removeCorrupt == true);

        RepairEvent ev{};
        ev.phase = "progress";
        ev.operation = "fts5";
        ev.processed = 50;
        ev.total = 100;
        ev.succeeded = 48;
        ev.failed = 1;
        ev.skipped = 1;
        ev.message = "reindexing";
        auto evOut = roundtripResponse(ev);
        CHECK(evOut.phase == "progress");
        CHECK(evOut.operation == "fts5");
        CHECK(evOut.processed == 50);
        CHECK(evOut.total == 100);
        CHECK(evOut.succeeded == 48);
        CHECK(evOut.failed == 1);
        CHECK(evOut.skipped == 1);
        CHECK(evOut.message == "reindexing");

        RepairResponse resp{};
        resp.success = true;
        resp.totalOperations = 2;
        resp.totalSucceeded = 10;
        resp.totalFailed = 1;
        resp.totalSkipped = 2;
        resp.errors = {"1 corrupt chunk"};
        resp.operationResults = {
            RepairOperationResult{"orphans", 5, 5, 0, 0, "clean"},
            RepairOperationResult{"chunks", 8, 5, 1, 2, "partial"},
        };
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.success == true);
        CHECK(respOut.totalOperations == 2);
        CHECK(respOut.errors == resp.errors);
        REQUIRE(respOut.operationResults.size() == 2);
        CHECK(respOut.operationResults[1].operation == "chunks");
        CHECK(respOut.operationResults[1].failed == 1);
    }
}

TEST_CASE("ProtoSerializer roundtrip: GetStats and detailed StatusResponse",
          "[daemon][ipc][proto][roundtrip]") {
    SECTION("GetStatsRequest and GetStatsResponse JSON/plugins_json/numeric handling") {
        GetStatsRequest req{};
        req.detailed = true;
        req.includeCache = true;
        req.showFileTypes = true;
        req.showCompression = true;
        req.showDuplicates = true;
        req.showDedup = true;
        req.showPerformance = true;
        req.includeHealth = true;
        auto reqOut = roundtripRequest(req);
        CHECK(reqOut.detailed == true);
        CHECK(reqOut.includeCache == true);
        CHECK(reqOut.showFileTypes == true);
        CHECK(reqOut.showCompression == true);
        CHECK(reqOut.showDuplicates == true);
        CHECK(reqOut.showDedup == true);
        CHECK(reqOut.showPerformance == true);
        CHECK(reqOut.includeHealth == true);

        GetStatsResponse resp{};
        resp.totalDocuments = 1000;
        resp.totalSize = 5000000;
        resp.indexedDocuments = 950;
        resp.vectorIndexSize = 200000;
        resp.compressionRatio = 0.42;
        resp.additionalStats["json"] = R"({"base_count":7,"mode":"fast"})";
        resp.additionalStats["plugins_json"] = R"([{"name":"zpdf"}])";
        resp.additionalStats["custom_key"] = "custom_val";
        auto respOut = roundtripResponse(resp);
        CHECK(respOut.totalDocuments == 1000);
        CHECK(respOut.totalSize == 5000000);
        CHECK(respOut.indexedDocuments == 950);
        CHECK(respOut.vectorIndexSize == 200000);
        CHECK(respOut.compressionRatio == Catch::Approx(0.42));
        CHECK(respOut.additionalStats.at("mode") == "fast");
        CHECK(respOut.additionalStats.at("base_count") == "7");
        CHECK(respOut.additionalStats.at("custom_key") == "custom_val");
        CHECK(respOut.additionalStats.at("plugins_json") == R"([{"name":"zpdf"}])");

        // Exercise discarded JSON fallback paths for both "json" and "plugins_json".
        GetStatsResponse badJsonResp{};
        badJsonResp.additionalStats["json"] = "{not-json";
        badJsonResp.additionalStats["plugins_json"] = "{also-not-json";
        auto badOut = roundtripResponse(badJsonResp);
        CHECK(badOut.additionalStats.at("json") == R"({"plugins_json":"{also-not-json"})");
        CHECK(badOut.additionalStats.at("plugins_json") == "{also-not-json");
    }

    SECTION("StatusResponse full diagnostics roundtrip") {
        StatusResponse st{};
        st.running = true;
        st.ready = true;
        st.uptimeSeconds = 3600;
        st.requestsProcessed = 420;
        st.activeConnections = 5;
        st.memoryUsageMb = 128.5;
        st.cpuUsagePercent = 12.25;
        st.version = "0.25.0";
        st.overallStatus = "ready";
        st.lastError = "none";
        st.dataDir = "/var/lib/yams";
        st.logFile = "/var/log/yams.log";
        st.metadataDbPath = "/var/lib/yams/yams.db";
        st.vectorDbPath = "/var/lib/yams/vectors.db";
        st.contentStoreRoot = "/var/lib/yams/storage";
        st.contentStoreError = "warn-disk";
        st.embeddingAvailable = true;
        st.embeddingBackend = "simeon";
        st.embeddingModel = "bge-small";
        st.embeddingModelPath = "/models/bge";
        st.embeddingDim = 384;
        st.embeddingThreadsIntra = 4;
        st.embeddingThreadsInter = 2;
        st.vectorDbInitAttempted = true;
        st.vectorDbReady = true;
        st.vectorDbDim = 384;
        st.searchTuningState = "auto";
        st.searchTuningReason = "balanced";
        st.searchTuningParams = {{"vector_weight", 0.35}};
        st.searchAutomaticRebuildsEnabled = true;
        st.searchAutomaticRebuildsSource = "config";
        st.runtimeTuning = {{"profile", "efficient"}};
        st.proxySocketPath = "/tmp/yams-proxy.sock";
        st.proxyActiveConnections = 3;
        st.databasePhase = "ready";
        st.databasePhaseElapsedMs = 150;
        st.maintenancePhase = "idle";
        st.maintenancePhaseElapsedMs = 25;
        st.databaseRecoveredAt = "2026-01-01T00:00:00Z";
        st.databaseRecoveredFrom = "backup.db";
        st.storageWarning = "low-space";
        st.supportsPathUnlink = true;
        st.hostPressureSource = "psi";
        st.hostPressureElevated = true;
        st.hostCpuPressurePct = 18.5;
        st.hostIoPressurePct = 4.25;
        st.hostMemoryPressurePct = 33.0;
        st.hostLoadPerCpu = 0.75;
        st.deferredBackgroundWork = "topology";
        st.requestCounts = {{"search", 100}, {"get", 50}};
        st.readinessStates = {{"database", true}, {"vector", false}};
        st.initProgress = {{"database", 100}, {"vector", 50}};
        StatusResponse::ProviderInfo prov{};
        prov.name = "zpdf";
        prov.ready = true;
        prov.degraded = false;
        prov.error = "";
        prov.modelsLoaded = 1;
        prov.isProvider = true;
        prov.interfaces = {"extractor"};
        prov.capabilities = {"pdf"};
        st.providers.push_back(prov);
        st.skippedPlugins.push_back(StatusResponse::PluginSkipInfo{"/bad/plugin.so", "untrusted"});
        st.postIngestQueueDepth = 7;

        auto out = roundtripResponse(st);
        CHECK(out.running == true);
        CHECK(out.ready == true);
        CHECK(out.uptimeSeconds == 3600);
        CHECK(out.requestsProcessed == 420);
        CHECK(out.activeConnections == 5);
        CHECK(out.memoryUsageMb == Catch::Approx(128.5));
        CHECK(out.cpuUsagePercent == Catch::Approx(12.25));
        CHECK(out.version == "0.25.0");
        CHECK(out.overallStatus == "ready");
        CHECK(out.lifecycleState == "ready");
        CHECK(out.lastError == "none");
        CHECK(out.dataDir == st.dataDir);
        CHECK(out.logFile == st.logFile);
        CHECK(out.metadataDbPath == st.metadataDbPath);
        CHECK(out.vectorDbPath == st.vectorDbPath);
        CHECK(out.contentStoreRoot == st.contentStoreRoot);
        CHECK(out.contentStoreError == st.contentStoreError);
        CHECK(out.embeddingAvailable == true);
        CHECK(out.embeddingBackend == "simeon");
        CHECK(out.embeddingModel == "bge-small");
        CHECK(out.embeddingModelPath == "/models/bge");
        CHECK(out.embeddingDim == 384);
        CHECK(out.embeddingThreadsIntra == 4);
        CHECK(out.embeddingThreadsInter == 2);
        CHECK(out.vectorDbInitAttempted == true);
        CHECK(out.vectorDbReady == true);
        CHECK(out.vectorDbDim == 384);
        CHECK(out.searchTuningState == "auto");
        CHECK(out.searchTuningReason == "balanced");
        CHECK(out.searchTuningParams.at("vector_weight") == Catch::Approx(0.35));
        CHECK(out.searchAutomaticRebuildsEnabled == true);
        CHECK(out.searchAutomaticRebuildsSource == "config");
        CHECK(out.runtimeTuning.at("profile") == "efficient");
        CHECK(out.proxySocketPath == st.proxySocketPath);
        CHECK(out.proxyActiveConnections == 3);
        CHECK(out.databasePhase == "ready");
        CHECK(out.databasePhaseElapsedMs == 150);
        CHECK(out.maintenancePhase == "idle");
        CHECK(out.maintenancePhaseElapsedMs == 25);
        CHECK(out.databaseRecoveredAt == st.databaseRecoveredAt);
        CHECK(out.databaseRecoveredFrom == st.databaseRecoveredFrom);
        CHECK(out.storageWarning == "low-space");
        CHECK(out.supportsPathUnlink == true);
        CHECK(out.hostPressureSource == "psi");
        CHECK(out.hostPressureElevated == true);
        CHECK(out.hostCpuPressurePct == Catch::Approx(18.5));
        CHECK(out.hostIoPressurePct == Catch::Approx(4.25));
        CHECK(out.hostMemoryPressurePct == Catch::Approx(33.0));
        CHECK(out.hostLoadPerCpu == Catch::Approx(0.75));
        CHECK(out.deferredBackgroundWork == "topology");
        CHECK(out.requestCounts == st.requestCounts);
        CHECK(out.readinessStates == st.readinessStates);
        CHECK(out.initProgress == st.initProgress);
        REQUIRE(out.providers.size() == 1);
        CHECK(out.providers[0].name == "zpdf");
        CHECK(out.providers[0].interfaces == prov.interfaces);
        CHECK(out.providers[0].capabilities == prov.capabilities);
        REQUIRE(out.skippedPlugins.size() == 1);
        CHECK(out.skippedPlugins[0].path == "/bad/plugin.so");
        CHECK(out.postIngestQueueDepth == 7);
    }

    SECTION("StatusResponse legacy v1 fallback when version/metrics are empty") {
        StatusResponse stopped{};
        stopped.running = false;
        stopped.ready = false;
        auto stoppedOut = roundtripResponse(stopped);
        CHECK(stoppedOut.overallStatus == "stopped");
        CHECK_FALSE(stoppedOut.running);
        CHECK_FALSE(stoppedOut.ready);

        StatusResponse running{};
        running.running = true;
        running.ready = false;
        auto runningOut = roundtripResponse(running);
        CHECK(runningOut.overallStatus == "ready");
        CHECK(runningOut.running == true);
        CHECK(runningOut.ready == true);
    }
}

TEST_CASE("ProtoSerializer UTF-8 sanitization and error/boundary handling",
          "[daemon][ipc][proto][errors]") {
    SECTION("Non-UTF-8 string fields are sanitized on encode") {
        const std::string badUtf8 = std::string("prefix-") + "\xFF\xFE\x80" + "-suffix";
        SearchRequest req{};
        req.query = badUtf8;
        req.tags = {badUtf8};
        auto out = roundtripRequest(req);
        CHECK(out.query == yams::common::sanitizeUtf8(badUtf8));
        REQUIRE(out.tags.size() == 1);
        CHECK(out.tags[0] == yams::common::sanitizeUtf8(badUtf8));

        ErrorResponse err{};
        err.code = ErrorCode::InvalidData;
        err.message = badUtf8;
        err.retry = ErrorResponse::RetryInfo{10, badUtf8};
        err.detailsJson = badUtf8;
        auto errOut = roundtripResponse(err);
        CHECK(errOut.message == yams::common::sanitizeUtf8(badUtf8));
        REQUIRE(errOut.retry.has_value());
        CHECK(errOut.retry->reason == yams::common::sanitizeUtf8(badUtf8));
        REQUIRE(errOut.detailsJson.has_value());
        CHECK(*errOut.detailsJson == yams::common::sanitizeUtf8(badUtf8));
    }

    SECTION("Unsupported Request variant (CancelRequest) returns InvalidArgument") {
        CancelRequest cancel{};
        cancel.targetRequestId = 42;
        auto msg = makeRequestMsg(cancel, 99);

        auto enc = ProtoSerializer::encode_payload(msg);
        REQUIRE_FALSE(enc.has_value());
        CHECK(enc.error().code == ErrorCode::InvalidArgument);

        std::vector<uint8_t> buf{0xAA, 0xBB};
        auto encInto = ProtoSerializer::encode_payload_into(msg, buf);
        REQUIRE_FALSE(encInto.has_value());
        CHECK(encInto.error().code == ErrorCode::InvalidArgument);
        CHECK(buf == std::vector<uint8_t>{0xAA, 0xBB});
    }

    SECTION(
        "Oversized payload rejected by encode_payload, encode_payload_into, and decode_payload") {
        CatResponse huge{};
        huge.content.assign(MAX_MESSAGE_SIZE + 1024, 'x');
        auto msg = makeResponseMsg(std::move(huge), 101);

        auto enc = ProtoSerializer::encode_payload(msg);
        REQUIRE_FALSE(enc.has_value());
        CHECK(enc.error().code == ErrorCode::InvalidData);

        std::vector<uint8_t> buf{0x01};
        auto encInto = ProtoSerializer::encode_payload_into(msg, buf);
        REQUIRE_FALSE(encInto.has_value());
        CHECK(encInto.error().code == ErrorCode::InvalidData);
        CHECK(buf == std::vector<uint8_t>{0x01});

        std::vector<uint8_t> oversized(MAX_MESSAGE_SIZE + 1, 0);
        auto dec = ProtoSerializer::decode_payload(std::span<const uint8_t>{oversized});
        REQUIRE_FALSE(dec.has_value());
        CHECK(dec.error().code == ErrorCode::InvalidData);
    }

    SECTION("Empty, payload-not-set, malformed, and truncated wire bytes") {
        std::vector<uint8_t> empty;
        auto emptyRes = ProtoSerializer::decode_payload(std::span<const uint8_t>{empty});
        REQUIRE_FALSE(emptyRes.has_value());
        CHECK(emptyRes.error().code == ErrorCode::InvalidData);

        // Valid protobuf Envelope with field 1 (version = 2) and PAYLOAD_NOT_SET.
        std::vector<uint8_t> noPayload{0x08, 0x02};
        auto noPayloadRes = ProtoSerializer::decode_payload(std::span<const uint8_t>{noPayload});
        REQUIRE_FALSE(noPayloadRes.has_value());
        CHECK(noPayloadRes.error().code == ErrorCode::InvalidData);

        // Malformed wire bytes (invalid wire type 7).
        std::vector<uint8_t> malformed{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
                                       0xFF, 0xFF, 0xFF, 0xFF, 0xFF};
        auto malformedRes = ProtoSerializer::decode_payload(std::span<const uint8_t>{malformed});
        REQUIRE_FALSE(malformedRes.has_value());
        CHECK(malformedRes.error().code == ErrorCode::SerializationError);

        // Truncated valid serialized message.
        SearchRequest req{};
        req.query = "truncate me please";
        auto valid = ProtoSerializer::encode_payload(makeRequestMsg(req, 55));
        REQUIRE(valid.has_value());
        REQUIRE(valid.value().size() > 6);
        auto truncated = ProtoSerializer::decode_payload(
            std::span<const uint8_t>{valid.value()}.subspan(0, valid.value().size() - 4));
        REQUIRE_FALSE(truncated.has_value());
        CHECK(truncated.error().code == ErrorCode::SerializationError);
    }
}

} // namespace yams::daemon
