// ProtoSerializer roundtrip tests: encode → decode for top message types
#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/AdmissionPolicy.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/ipc_protocol_envelope.h>
#include <yams/daemon/ipc/proto_serializer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace yams::daemon::test {

namespace {

// Minimal protobuf wire-format scanner that extracts top-level field numbers
// without linking full libprotobuf reflection/descriptors (LITE_RUNTIME compatible).
std::optional<std::vector<uint32_t>> topLevelWireFieldNumbers(std::span<const uint8_t> bytes) {
    auto readVarint = [&](size_t& pos) -> std::optional<uint64_t> {
        uint64_t value = 0;
        unsigned shift = 0;
        while (pos < bytes.size() && shift < 64) {
            const uint8_t b = bytes[pos++];
            value |= static_cast<uint64_t>(b & 0x7Fu) << shift;
            if ((b & 0x80u) == 0) {
                return value;
            }
            shift += 7;
        }
        return std::nullopt;
    };

    std::vector<uint32_t> fields;
    size_t pos = 0;
    while (pos < bytes.size()) {
        const auto tag = readVarint(pos);
        if (!tag.has_value()) {
            return std::nullopt;
        }
        const uint32_t fieldNumber = static_cast<uint32_t>(*tag >> 3);
        const uint32_t wireType = static_cast<uint32_t>(*tag & 0x7u);
        if (fieldNumber == 0) {
            return std::nullopt;
        }
        fields.push_back(fieldNumber);
        switch (wireType) {
            case 0: // varint
                if (!readVarint(pos).has_value()) {
                    return std::nullopt;
                }
                break;
            case 1: // 64-bit
                if (bytes.size() - pos < 8) {
                    return std::nullopt;
                }
                pos += 8;
                break;
            case 2: { // length-delimited
                const auto len = readVarint(pos);
                if (!len.has_value() || *len > bytes.size() - pos) {
                    return std::nullopt;
                }
                pos += static_cast<size_t>(*len);
                break;
            }
            case 5: // 32-bit
                if (bytes.size() - pos < 4) {
                    return std::nullopt;
                }
                pos += 4;
                break;
            default:
                return std::nullopt;
        }
    }
    return fields;
}

bool wireHasTopLevelField(std::span<const uint8_t> bytes, uint32_t fieldNumber) {
    const auto fields = topLevelWireFieldNumbers(bytes);
    REQUIRE(fields.has_value());
    return std::find(fields->begin(), fields->end(), fieldNumber) != fields->end();
}

} // namespace

TEST_CASE("ProtoSerializer grep preserves immutable content identity",
          "[proto][serializer][grep]") {
    GrepResponse response;
    GrepMatch indexed;
    indexed.file = "evidence.txt";
    indexed.hash = std::string(64, 'a');
    response.matches.push_back(indexed);
    GrepMatch legacy;
    legacy.file = "unknown.txt";
    response.matches.push_back(legacy);
    Message message{};
    message.payload = Response{response};
    const auto encoded = ProtoSerializer::encode_payload(message);
    REQUIRE(encoded);
    const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded);
    const auto& result = std::get<GrepResponse>(std::get<Response>(decoded.value().payload));
    REQUIRE(result.matches.size() == 2);
    CHECK(result.matches[0].hash == indexed.hash);
    CHECK(result.matches[1].hash.empty());
}

TEST_CASE("Path unlink is admitted as a mutation, not a read", "[proto][admission][unlink-path]") {
    CHECK(AdmissionPolicy::classify(Request{DeleteRequest{}}) == CommandClass::write);
    CHECK(AdmissionPolicy::classify(Request{UnlinkPathRequest{}}) == CommandClass::write);
}

TEST_CASE("ProtoSerializer unlink is a distinct exact-path operation",
          "[proto][serializer][unlink-path]") {
    for (const bool dryRun : {false, true}) {
        UnlinkPathRequest operation;
        operation.path = "/missing/worktree/-path with spaces\nand a newline.txt";
        operation.dryRun = dryRun;
        operation.sessionId = "unlink-session";
        operation.instanceId = "unlink-instance";
        Request request{operation};
        CHECK(getMessageType(request) == MessageType::UnlinkPathRequest);
        CHECK(getMessageType(request) != MessageType::DeleteRequest);
        CHECK(getRequestName(request) == "UnlinkPath");
        CHECK(Request{DeleteRequest{}}.index() == 5);
        CHECK(static_cast<uint8_t>(MessageType::DeleteRequest) == 4);
        Message message{};
        message.requestId = 4242;
        message.payload = request;
        const auto encoded = ProtoSerializer::encode_payload(message);
        INFO("Encode failure: " << (encoded ? std::string{} : encoded.error().message));
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        REQUIRE(std::holds_alternative<Request>(decoded.value().payload));
        const auto& result = std::get<Request>(decoded.value().payload);
        REQUIRE(std::holds_alternative<UnlinkPathRequest>(result));
        CHECK_FALSE(std::holds_alternative<DeleteRequest>(result));
        const auto& unlinked = std::get<UnlinkPathRequest>(result);
        CHECK(unlinked.path == operation.path);
        CHECK(unlinked.dryRun == dryRun);
        CHECK(unlinked.sessionId == operation.sessionId);
        CHECK(unlinked.instanceId == operation.instanceId);
    }
}

TEST_CASE("A legacy delete schema cannot interpret a path unlink as deletion",
          "[proto][serializer][unlink-path][compat]") {
    // Field 17 on Envelope is delete_request; a legacy daemon only recognizing field 17
    // must see DeleteRequest on field 17 and must NOT see UnlinkPathRequest on field 17.
    constexpr uint32_t kDeleteRequestFieldNumber = 17;

    DeleteRequest hashDelete;
    hashDelete.hash = std::string(64, 'a');
    Message message{};
    message.payload = Request{hashDelete};
    const auto oldWire = ProtoSerializer::encode_payload(message);
    REQUIRE(oldWire.has_value());
    CHECK(wireHasTopLevelField(oldWire.value(), kDeleteRequestFieldNumber));

    UnlinkPathRequest unlink;
    unlink.path = "/worktree/retired.txt";
    message.payload = Request{unlink};
    const auto newWire = ProtoSerializer::encode_payload(message);
    REQUIRE(newWire.has_value());
    CHECK_FALSE(wireHasTopLevelField(newWire.value(), kDeleteRequestFieldNumber));
}

TEST_CASE("Status explicitly advertises path unlink support and defaults to unsupported",
          "[proto][serializer][unlink-capability]") {
    CHECK_FALSE(StatusResponse{}.supportsPathUnlink);
    for (const bool supported : {false, true}) {
        StatusResponse response;
        response.supportsPathUnlink = supported;
        Message message{};
        message.payload = Response{response};
        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& status = std::get<StatusResponse>(std::get<Response>(decoded.value().payload));
        CHECK(status.supportsPathUnlink == supported);
    }
}

TEST_CASE("ProtoSerializer PingRequest roundtrip", "[proto][serializer][ping]") {
    PingRequest req{};
    req.timestamp = std::chrono::steady_clock::now();

    Message msg{};
    msg.requestId = 1;
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());
    REQUIRE(!encoded.value().empty());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    REQUIRE(decoded.value().requestId == 1);
}

TEST_CASE("ProtoSerializer SearchRequest roundtrip", "[proto][serializer][search]") {
    SearchRequest req{};
    req.query = "test query";
    req.limit = 10;
    req.fuzzy = true;
    req.similarity = 0.85;
    req.cancellationSignal = std::make_shared<std::atomic<bool>>(true);

    Message msg{};
    msg.requestId = 2;
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    REQUIRE(decoded.value().requestId == 2);
    const auto* decodedRequest =
        std::get_if<SearchRequest>(&std::get<Request>(decoded.value().payload));
    REQUIRE(decodedRequest != nullptr);
    CHECK_FALSE(decodedRequest->cancellationSignal);
}

TEST_CASE("ProtoSerializer StatusRequest roundtrip", "[proto][serializer][status]") {
    StatusRequest req{};
    req.detailed = true;

    Message msg{};
    msg.requestId = 3;
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
}

TEST_CASE("ProtoSerializer MemorySync request and response preserve binary values",
          "[proto][serializer][memory-sync]") {
    MemorySyncRequest request{MemorySyncOperation::Delete, "binary", std::string{"a\0b", 3}};
    Message requestMessage{};
    requestMessage.requestId = 90;
    requestMessage.payload = Request{request};

    auto encodedRequest = ProtoSerializer::encode_payload(requestMessage);
    REQUIRE(encodedRequest.has_value());
    auto decodedRequest = ProtoSerializer::decode_payload(std::span{encodedRequest.value()});
    REQUIRE(decodedRequest.has_value());
    const auto* roundTrippedRequest =
        std::get_if<MemorySyncRequest>(&std::get<Request>(decodedRequest.value().payload));
    REQUIRE(roundTrippedRequest != nullptr);
    CHECK(roundTrippedRequest->operation == MemorySyncOperation::Delete);
    CHECK(roundTrippedRequest->key == "binary");
    CHECK(roundTrippedRequest->value == std::string{"a\0b", 3});

    for (const auto operation : {MemorySyncOperation::Connect, MemorySyncOperation::Disconnect,
                                 MemorySyncOperation::Peers, MemorySyncOperation::Identity,
                                 MemorySyncOperation::Enroll, MemorySyncOperation::Forget}) {
        request.operation = operation;
        requestMessage.payload = Request{request};
        encodedRequest = ProtoSerializer::encode_payload(requestMessage);
        REQUIRE(encodedRequest.has_value());
        decodedRequest = ProtoSerializer::decode_payload(std::span{encodedRequest.value()});
        REQUIRE(decodedRequest.has_value());
        roundTrippedRequest =
            std::get_if<MemorySyncRequest>(&std::get<Request>(decodedRequest.value().payload));
        REQUIRE(roundTrippedRequest != nullptr);
        CHECK(roundTrippedRequest->operation == operation);
    }

    MemorySyncResponse response;
    response.published = true;
    response.started = true;
    response.value = std::string{"x\0y", 3};
    response.records = 4;
    response.quarantinedRecords = 3;
    response.authFailures = 2;
    response.successfulCycles = 11;
    response.failedCycles = 5;
    response.lastSuccessAgeMs = 250;
    response.backend = "filesystem";
    response.nodeId = "node-a";
    response.corpusId = "corpus-a";
    response.corpusEpoch = 7;
    response.mode = "persistent";
    response.trustMode = "authenticated-writers";
    response.peerCount = 6;
    response.inboundSessions = 9;
    response.inboundFailures = 2;
    response.lastInboundFailureStage = "handshake";
    response.lastInboundFailure = "peer is not enrolled";
    response.lastInboundFailureAgeMs = 1500;
    response.applyCycles = 1268;
    response.applyFailedCycles = 3;
    response.deferredContent = 1;
    response.deferredMetadata = 2;
    response.deferredVector = 17;
    response.deferredTopology = 4;
    response.oldestDeferralAgeMs = 90'000;
    response.applyFailuresContent = 5;
    response.applyFailuresMetadata = 6;
    response.applyFailuresVector = 7;
    response.applyFailuresTopology = 8;
    response.lastApplyFailureStage = "topology";
    response.lastApplyFailure = "topology edge identity does not match logical key";
    response.lastApplyFailureAgeMs = 4200;
    response.publishSkippedCycles = 9;
    response.publishFailedCycles = 10;
    response.quarantinedWriters = 1;
    response.outboundSessions = 40;
    response.outboundFailures = 3;
    response.lastOutboundFailure = "peer-b: p2p peer made no causal progress";
    response.lastOutboundFailureAgeMs = 2500;
    Message responseMessage{};
    responseMessage.requestId = 91;
    responseMessage.payload = Response{response};

    auto encodedResponse = ProtoSerializer::encode_payload(responseMessage);
    REQUIRE(encodedResponse.has_value());
    auto decodedResponse = ProtoSerializer::decode_payload(std::span{encodedResponse.value()});
    REQUIRE(decodedResponse.has_value());
    const auto* roundTrippedResponse =
        std::get_if<MemorySyncResponse>(&std::get<Response>(decodedResponse.value().payload));
    REQUIRE(roundTrippedResponse != nullptr);
    CHECK(roundTrippedResponse->published);
    CHECK(roundTrippedResponse->started);
    CHECK(roundTrippedResponse->value == std::string{"x\0y", 3});
    CHECK(roundTrippedResponse->records == 4);
    CHECK(roundTrippedResponse->quarantinedRecords == 3);
    CHECK(roundTrippedResponse->authFailures == 2);
    CHECK(roundTrippedResponse->successfulCycles == 11);
    CHECK(roundTrippedResponse->failedCycles == 5);
    CHECK(roundTrippedResponse->lastSuccessAgeMs == 250);
    CHECK(roundTrippedResponse->backend == "filesystem");
    CHECK(roundTrippedResponse->nodeId == "node-a");
    CHECK(roundTrippedResponse->corpusId == "corpus-a");
    CHECK(roundTrippedResponse->corpusEpoch == 7);
    CHECK(roundTrippedResponse->mode == "persistent");
    CHECK(roundTrippedResponse->trustMode == "authenticated-writers");
    CHECK(roundTrippedResponse->peerCount == 6);
    CHECK(roundTrippedResponse->inboundSessions == 9);
    CHECK(roundTrippedResponse->inboundFailures == 2);
    CHECK(roundTrippedResponse->lastInboundFailureStage == "handshake");
    CHECK(roundTrippedResponse->lastInboundFailure == "peer is not enrolled");
    CHECK(roundTrippedResponse->lastInboundFailureAgeMs == 1500);
    CHECK(roundTrippedResponse->quarantinedWriters == 1);
    CHECK(roundTrippedResponse->outboundSessions == 40);
    CHECK(roundTrippedResponse->outboundFailures == 3);
    CHECK(roundTrippedResponse->lastOutboundFailure == "peer-b: p2p peer made no causal progress");
    CHECK(roundTrippedResponse->lastOutboundFailureAgeMs == 2500);
    CHECK(roundTrippedResponse->applyCycles == 1268);
    CHECK(roundTrippedResponse->applyFailedCycles == 3);
    CHECK(roundTrippedResponse->deferredContent == 1);
    CHECK(roundTrippedResponse->deferredMetadata == 2);
    CHECK(roundTrippedResponse->deferredVector == 17);
    CHECK(roundTrippedResponse->deferredTopology == 4);
    CHECK(roundTrippedResponse->deferredRecords() == 24);
    CHECK(roundTrippedResponse->oldestDeferralAgeMs == 90'000);
    CHECK(roundTrippedResponse->applyFailuresContent == 5);
    CHECK(roundTrippedResponse->applyFailuresMetadata == 6);
    CHECK(roundTrippedResponse->applyFailuresVector == 7);
    CHECK(roundTrippedResponse->applyFailuresTopology == 8);
    CHECK(roundTrippedResponse->applyFailures() == 26);
    CHECK(roundTrippedResponse->lastApplyFailureStage == "topology");
    CHECK(roundTrippedResponse->lastApplyFailure ==
          "topology edge identity does not match logical key");
    CHECK(roundTrippedResponse->lastApplyFailureAgeMs == 4200);
    CHECK(roundTrippedResponse->publishSkippedCycles == 9);
    CHECK(roundTrippedResponse->publishFailedCycles == 10);
}

TEST_CASE("ProtoSerializer StatusResponse preserves daemon log file path",
          "[proto][serializer][status][daemon-log]") {
    yams::daemon::StatusResponse response;
    response.running = true;
    response.ready = true;
    response.version = "0.19.0";
    response.overallStatus = "ready";
    response.dataDir = "/tmp/yams-data";
    response.logFile = "/tmp/yams-test-daemon.log";
    response.requestsProcessed = 7;

    Message message{};
    message.requestId = 92;
    message.payload = Response{response};

    auto encoded = ProtoSerializer::encode_payload(message);
    REQUIRE(encoded.has_value());
    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    const auto* roundTripped =
        std::get_if<yams::daemon::StatusResponse>(&std::get<Response>(decoded.value().payload));
    REQUIRE(roundTripped != nullptr);
    CHECK(roundTripped->logFile == "/tmp/yams-test-daemon.log");
    CHECK(roundTripped->dataDir == "/tmp/yams-data");
}

TEST_CASE("ProtoSerializer GetRequest roundtrip", "[proto][serializer][get]") {
    GetRequest req{};
    req.hash = "abc123def456";
    req.name = "test_document";
    req.byName = true;

    Message msg{};
    msg.requestId = 4;
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
}

TEST_CASE("ProtoSerializer DeleteRequest roundtrip", "[proto][serializer][delete]") {
    DeleteRequest req{};
    req.hash = "deadbeef";
    req.name = "delete_me";
    req.pattern = "*.tmp";

    Message msg{};
    msg.requestId = 5;
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
}

TEST_CASE("ProtoSerializer DeleteResponse preserves per-target outcomes",
          "[proto][serializer][delete]") {
    DeleteResponse response{};
    response.dryRun = true;
    response.successCount = 1;
    response.failureCount = 1;
    response.results.push_back(DeleteResponse::DeleteResult{
        .name = "deleted.txt", .hash = "deleted-hash", .success = true, .error = ""});
    response.results.push_back(DeleteResponse::DeleteResult{.name = "failed.txt",
                                                            .hash = "failed-hash",
                                                            .success = false,
                                                            .errorCode = ErrorCode::CorruptedData,
                                                            .error = "typed failure"});

    Message msg{};
    msg.requestId = 55;
    msg.payload = Response{response};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());
    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    REQUIRE(std::holds_alternative<Response>(decoded.value().payload));
    const auto& decodedResponse = std::get<Response>(decoded.value().payload);
    REQUIRE(std::holds_alternative<DeleteResponse>(decodedResponse));
    const auto& value = std::get<DeleteResponse>(decodedResponse);
    CHECK(value.dryRun);
    CHECK((value.successCount == 1));
    CHECK((value.failureCount == 1));
    REQUIRE((value.results.size() == 2));
    CHECK((value.results[0].name == "deleted.txt"));
    CHECK(value.results[0].success);
    CHECK((value.results[1].name == "failed.txt"));
    CHECK_FALSE(value.results[1].success);
    CHECK(value.results[1].errorCode == ErrorCode::CorruptedData);
    CHECK((value.results[1].error == "typed failure"));
}

TEST_CASE("ProtoSerializer with session info", "[proto][serializer][session]") {
    SearchRequest req{};
    req.query = "session test";
    req.limit = 5;

    Message msg{};
    msg.requestId = 6;
    msg.sessionId = "session-abc-123";
    msg.clientVersion = "1.2.3";
    msg.payload = Request{req};

    auto encoded = ProtoSerializer::encode_payload(msg);
    REQUIRE(encoded.has_value());

    auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    REQUIRE(decoded.value().requestId == 6);
}

TEST_CASE("ProtoSerializer error on empty input", "[proto][serializer][error]") {
    std::vector<uint8_t> empty{};
    auto result = ProtoSerializer::decode_payload(std::span{empty});
    REQUIRE(!result.has_value());
}

TEST_CASE("ProtoSerializer error on garbage input", "[proto][serializer][error]") {
    std::vector<uint8_t> garbage{0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01, 0x02, 0x03};
    auto result = ProtoSerializer::decode_payload(std::span{garbage});
    REQUIRE(!result.has_value());
}

TEST_CASE("ProtoSerializer encode_payload_into appends", "[proto][serializer][buffer]") {
    SearchRequest req{};
    req.query = "buffer test";
    req.limit = 3;

    Message msg{};
    msg.requestId = 7;
    msg.payload = Request{req};

    std::vector<uint8_t> buffer{0xAA, 0xBB, 0xCC};
    const auto initialSize = buffer.size();

    auto result = ProtoSerializer::encode_payload_into(msg, buffer);
    REQUIRE(result.has_value());
    REQUIRE(buffer.size() > initialSize);
    REQUIRE(buffer[0] == 0xAA);
    REQUIRE(buffer[1] == 0xBB);
    REQUIRE(buffer[2] == 0xCC);
}

TEST_CASE("ProtoSerializer multi-type roundtrip", "[proto][serializer][roundtrip]") {
    auto testEncodeDecode = [](Message msg) {
        auto encoded = ProtoSerializer::encode_payload(msg);
        REQUIRE(encoded.has_value());
        REQUIRE(!encoded.value().empty());

        auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
    };

    // PingRequest
    {
        Message msg{};
        msg.requestId = 100;
        msg.payload = Request{PingRequest{std::chrono::steady_clock::now()}};
        testEncodeDecode(msg);
    }

    // ShutdownRequest
    {
        Message msg{};
        msg.requestId = 101;
        msg.payload = Request{ShutdownRequest{}};
        testEncodeDecode(msg);
    }

    // ModelStatusRequest
    {
        Message msg{};
        msg.requestId = 102;
        msg.payload = Request{ModelStatusRequest{}};
        testEncodeDecode(msg);
    }

    // PrepareSessionRequest
    {
        Message msg{};
        msg.requestId = 103;
        msg.payload = Request{PrepareSessionRequest{}};
        testEncodeDecode(msg);
    }
}

namespace {
template <typename Variant> Variant roundTripVariant(Variant value) {
    Message message{};
    message.requestId = 77;
    message.payload = std::move(value);
    const auto encoded = ProtoSerializer::encode_payload(message);
    INFO("Encode failure: " << (encoded ? std::string{} : encoded.error().message));
    REQUIRE(encoded.has_value());
    const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    REQUIRE(std::holds_alternative<Variant>(decoded.value().payload));
    return std::get<Variant>(decoded.value().payload);
}
template <typename T> T roundTripRequest(const T& value) {
    auto request = roundTripVariant(Request{value});
    REQUIRE(std::holds_alternative<T>(request));
    return std::get<T>(request);
}
template <typename T> T roundTripResponse(const T& value) {
    auto response = roundTripVariant(Response{value});
    REQUIRE(std::holds_alternative<T>(response));
    return std::get<T>(response);
}
} // namespace

TEST_CASE("ProtoSerializer carries graph ingest over the socket transport",
          "[proto][serializer][kg-ingest]") {
    KgIngestRequest request;
    request.nodes.push_back(KgIngestNode{"paper:1", "One", "paper", R"({"ns":"pb"})"});
    request.edges.push_back(KgIngestEdge{"paper:1", "paper:2", "cites", 0.5f, R"({"ns":"pb"})"});
    request.aliases.push_back(KgIngestAlias{"paper:1", "P1", "doi", 0.75f});
    request.documentHash = "doc-hash";
    request.skipExistingNodes = true;
    request.skipExistingEdges = false;
    request.ns = "pb";

    const auto decoded = roundTripRequest(request);
    CHECK(decoded.ns == "pb");
    REQUIRE(decoded.nodes.size() == 1);
    CHECK(decoded.nodes[0].nodeKey == "paper:1");
    CHECK(decoded.nodes[0].label == "One");
    CHECK(decoded.nodes[0].type == "paper");
    CHECK(decoded.nodes[0].properties == R"({"ns":"pb"})");
    REQUIRE(decoded.edges.size() == 1);
    CHECK(decoded.edges[0].dstNodeKey == "paper:2");
    CHECK(decoded.edges[0].relation == "cites");
    CHECK(decoded.edges[0].weight == 0.5f);
    REQUIRE(decoded.aliases.size() == 1);
    CHECK(decoded.aliases[0].confidence == 0.75f);
    CHECK(decoded.documentHash == "doc-hash");
    CHECK(decoded.skipExistingNodes);
    CHECK_FALSE(decoded.skipExistingEdges);

    KgIngestResponse response;
    response.nodesInserted = 3;
    response.nodesUpdated = 4;
    response.nodesSkipped = 1;
    response.edgesInserted = 5;
    response.edgesUpdated = 6;
    response.edgesSkipped = 2;
    response.errors = {"Edge destination node not found: paper:9"};
    response.unresolvedEdges.push_back(
        KgIngestUnresolvedEdge{"paper:1", "paper:9", "cites", false, true});
    response.aliasesUpdated = 7;
    response.nsConflicts.push_back(
        KgIngestNsConflict{"node", "sym:x", "", "", "", "", "pb", "ns_change"});
    const auto decodedResponse = roundTripResponse(response);
    CHECK(decodedResponse.aliasesUpdated == 7);
    REQUIRE(decodedResponse.nsConflicts.size() == 1);
    CHECK(decodedResponse.nsConflicts[0].nodeKey == "sym:x");
    CHECK(decodedResponse.nsConflicts[0].requestedNs == "pb");
    CHECK(decodedResponse.nsConflicts[0].reason == "ns_change");
    CHECK(decodedResponse.nodesInserted == 3);
    CHECK(decodedResponse.nodesUpdated == 4);
    CHECK(decodedResponse.nodesSkipped == 1);
    CHECK(decodedResponse.edgesInserted == 5);
    CHECK(decodedResponse.edgesUpdated == 6);
    CHECK(decodedResponse.edgesSkipped == 2);
    CHECK(decodedResponse.errors == response.errors);
    REQUIRE(decodedResponse.unresolvedEdges.size() == 1);
    CHECK(decodedResponse.unresolvedEdges[0].dstNodeKey == "paper:9");
    CHECK_FALSE(decodedResponse.unresolvedEdges[0].srcMissing);
    CHECK(decodedResponse.unresolvedEdges[0].dstMissing);
}

TEST_CASE("Graph removal is a distinct, admitted write operation",
          "[proto][serializer][kg-remove]") {
    CHECK(AdmissionPolicy::classify(Request{KgRemoveRequest{}}) == CommandClass::write);
    Request request{KgRemoveRequest{"pb", "cites", true}};
    CHECK(getMessageType(request) == MessageType::KgRemoveRequest);
    CHECK(getMessageType(request) != MessageType::KgIngestRequest);
    CHECK(getRequestName(request) == "KgRemove");
    CHECK(getMessageType(Response{KgRemoveResponse{}}) == MessageType::KgRemoveResponse);

    const auto decoded = roundTripRequest(KgRemoveRequest{"pb", "cites", true, true});
    CHECK(decoded.ns == "pb");
    CHECK(decoded.relation == "cites");
    CHECK(decoded.dryRun);
    CHECK(decoded.includeForeignEdges);

    const auto decodedResponse = roundTripResponse(KgRemoveResponse{2, 7, true, 3, true});
    CHECK(decodedResponse.nodesRemoved == 2);
    CHECK(decodedResponse.edgesRemoved == 7);
    CHECK(decodedResponse.dryRun);
    CHECK(decodedResponse.foreignEdgesRemoved == 3);
    CHECK(decodedResponse.refused);

    // An older daemon only knows kg_ingest_request (54); it must not see removal as ingest.
    constexpr uint32_t kKgIngestRequestFieldNumber = 54;
    Message message{};
    message.payload = request;
    const auto wire = ProtoSerializer::encode_payload(message);
    REQUIRE(wire.has_value());
    CHECK_FALSE(wireHasTopLevelField(wire.value(), kKgIngestRequestFieldNumber));
}

TEST_CASE("GraphLink and GraphUnlink are distinct, admitted operations",
          "[proto][serializer][graph-link]") {
    CHECK(AdmissionPolicy::classify(Request{GraphLinkRequest{}}) == CommandClass::write);
    CHECK(AdmissionPolicy::classify(Request{GraphUnlinkRequest{}}) == CommandClass::write);

    GraphLinkRequest link{"paper:a", "paper:b", "cites", 0.5f, "pb", "note", {{"k", "v"}}, "/cwd"};
    Request linkRequest{link};
    CHECK(getMessageType(linkRequest) == MessageType::GraphLinkRequest);
    CHECK(getRequestName(linkRequest) == "GraphLink");
    CHECK(getMessageType(Response{GraphLinkResponse{}}) == MessageType::GraphLinkResponse);

    GraphUnlinkRequest unlink{"paper:a", "paper:b", "cites", "pb", true, "/cwd"};
    Request unlinkRequest{unlink};
    CHECK(getMessageType(unlinkRequest) == MessageType::GraphUnlinkRequest);
    CHECK(getRequestName(unlinkRequest) == "GraphUnlink");
    CHECK(getMessageType(Response{GraphUnlinkResponse{}}) == MessageType::GraphUnlinkResponse);

    Message message{};
    message.payload = linkRequest;
    const auto wire = ProtoSerializer::encode_payload(message);
    REQUIRE(wire.has_value());
    CHECK_FALSE(wireHasTopLevelField(wire.value(), 54)); // kg_ingest_request
}

TEST_CASE("ProtoSerializer ErrorResponse round-trips structured conflict detailsJson",
          "[proto][serializer][error][conflict]") {
    SECTION("with conflict detailsJson populated") {
        ErrorResponse er{};
        er.code = ErrorCode::Conflict;
        er.message = "conflict: current_hash=abc123 owner=agent-a";
        er.detailsJson =
            R"({"current_hash":"abc123","current_version":4,"current_metadata":{"owner":"agent-a","status":"claimed"}})";

        Message message{};
        message.requestId = 9001;
        message.payload = Response{er};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        REQUIRE(std::holds_alternative<Response>(decoded.value().payload));
        const auto& resp = std::get<Response>(decoded.value().payload);
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        const auto& roundTripped = std::get<ErrorResponse>(resp);
        CHECK(roundTripped.code == ErrorCode::Conflict);
        CHECK(roundTripped.message == er.message);
        REQUIRE(roundTripped.detailsJson.has_value());
        CHECK(*roundTripped.detailsJson == *er.detailsJson);
    }

    SECTION("without detailsJson remains nullopt") {
        ErrorResponse er{};
        er.code = ErrorCode::NotFound;
        er.message = "missing";

        Message message{};
        message.requestId = 9002;
        message.payload = Response{er};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& roundTripped =
            std::get<ErrorResponse>(std::get<Response>(decoded.value().payload));
        CHECK(roundTripped.code == ErrorCode::NotFound);
        CHECK_FALSE(roundTripped.detailsJson.has_value());
    }
}

TEST_CASE("ProtoSerializer ListRequest ifNoneMatch and ListResponse etag/unchanged roundtrip",
          "[proto][serializer][list][etag]") {
    SECTION("ListRequest ifNoneMatch roundtrip") {
        ListRequest req{};
        req.limit = 50;
        req.ifNoneMatch = "1733580000000-42";

        Message message{};
        message.requestId = 9101;
        message.payload = Request{req};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& rt = std::get<ListRequest>(std::get<Request>(decoded.value().payload));
        CHECK(rt.limit == 50);
        CHECK(rt.ifNoneMatch == "1733580000000-42");
    }

    SECTION("ListResponse changeSeq, etag, and unchanged roundtrip") {
        ListResponse resp{};
        resp.totalCount = 0;
        resp.queryInfo = "unchanged";
        resp.changeSeq = 42;
        resp.etag = "1733580000000-42";
        resp.unchanged = true;

        Message message{};
        message.requestId = 9102;
        message.payload = Response{resp};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& rt = std::get<ListResponse>(std::get<Response>(decoded.value().payload));
        CHECK(rt.changeSeq == 42);
        CHECK(rt.etag == "1733580000000-42");
        CHECK(rt.unchanged);
        CHECK(rt.queryInfo == "unchanged");
    }
    SECTION("ListRequest waitTimeoutMs and afterSeq roundtrip") {
        ListRequest req{};
        req.limit = 25;
        req.afterSeq = 12345;
        req.waitTimeoutMs = 15000;

        Message message{};
        message.requestId = 9103;
        message.payload = Request{req};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& rt = std::get<ListRequest>(std::get<Request>(decoded.value().payload));
        CHECK(rt.limit == 25);
        CHECK(rt.afterSeq == 12345);
        CHECK(rt.waitTimeoutMs == 15000);
    }

    SECTION("ListResponse timedOut roundtrip") {
        ListResponse resp{};
        resp.totalCount = 0;
        resp.queryInfo = "timed_out";
        resp.changeSeq = 12345;
        resp.unchanged = true;
        resp.timedOut = true;

        Message message{};
        message.requestId = 9104;
        message.payload = Response{resp};

        const auto encoded = ProtoSerializer::encode_payload(message);
        REQUIRE(encoded.has_value());
        const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
        REQUIRE(decoded.has_value());
        const auto& rt = std::get<ListResponse>(std::get<Response>(decoded.value().payload));
        CHECK(rt.changeSeq == 12345);
        CHECK(rt.unchanged);
        CHECK(rt.timedOut);
        CHECK(rt.queryInfo == "timed_out");
    }
}

TEST_CASE("ProtoSerializer AddDocumentRequest integrity and active-lease cap roundtrip",
          "[proto][serializer][add][integrity][lease-cap]") {
    AddDocumentRequest req{};
    req.name = "lease/lane-1";
    req.content = "lease payload";
    req.ttlSeconds = 300;
    req.expectHash = "none";
    req.immutable = true;
    req.lockMetaKeys = {"owner", "author"};
    req.maxActiveLeases = 2;
    req.leasePrefix = "lease/";
    req.leaseMetadataFilters["owner"] = "swarm-2";

    Message message{};
    message.requestId = 9201;
    message.payload = Request{req};

    const auto encoded = ProtoSerializer::encode_payload(message);
    REQUIRE(encoded.has_value());
    const auto decoded = ProtoSerializer::decode_payload(std::span{encoded.value()});
    REQUIRE(decoded.has_value());
    const auto& rt = std::get<AddDocumentRequest>(std::get<Request>(decoded.value().payload));
    CHECK(rt.name == "lease/lane-1");
    CHECK(rt.ttlSeconds == 300);
    CHECK(rt.expectHash == "none");
    CHECK(rt.immutable);
    CHECK(rt.lockMetaKeys == std::vector<std::string>{"owner", "author"});
    CHECK(rt.maxActiveLeases == 2);
    CHECK(rt.leasePrefix == "lease/");
    REQUIRE(rt.leaseMetadataFilters.count("owner") == 1);
    CHECK(rt.leaseMetadataFilters.at("owner") == "swarm-2");
}

TEST_CASE("ProtoSerializer preserves buffer prefix and sanitizes malformed UTF-8 after ASCII run",
          "[proto][serializer][utf8][arena]") {
    ErrorResponse er{};
    er.code = yams::ErrorCode::InvalidData;
    // >16-byte pure ASCII prefix exercises the 8-byte SWAR loop before hitting malformed bytes.
    er.message = std::string("0123456789abcdef_prefix_\xFF\xFE_surrogate_\xED\xA0\x80_tail");

    Message msg{};
    msg.requestId = 9202;
    msg.payload = Response{er};

    std::vector<uint8_t> framed{0xAA, 0xBB, 0xCC, 0xDD};
    REQUIRE(ProtoSerializer::encode_payload_into(msg, framed).has_value());
    REQUIRE(framed.size() > 4);
    CHECK(framed[0] == 0xAA);
    CHECK(framed[1] == 0xBB);
    CHECK(framed[2] == 0xCC);
    CHECK(framed[3] == 0xDD);

    const auto decoded =
        ProtoSerializer::decode_payload(std::span<const uint8_t>(framed).subspan(4));
    REQUIRE(decoded.has_value());
    const auto& rt = std::get<ErrorResponse>(std::get<Response>(decoded.value().payload));
    CHECK(rt.code == yams::ErrorCode::InvalidData);
    CHECK(rt.message == "0123456789abcdef_prefix_??_surrogate_???_tail");
}

TEST_CASE("ProtoSerializer TLS arena handles concurrent encode and decode across threads",
          "[proto][serializer][arena][concurrency]") {
    constexpr int kThreads = 4;
    constexpr int kIters = 150;
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);

    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([t, &failures]() {
            std::vector<uint8_t> buf;
            for (int i = 0; i < kIters; ++i) {
                SearchResponse resp{};
                resp.totalCount = static_cast<size_t>(t * 1000 + i);
                resp.queryInfo = "thread_" + std::to_string(t) + "_iter_" + std::to_string(i);
                for (int r = 0; r < 8; ++r) {
                    SearchResult sr{};
                    sr.id = "hash_" + std::to_string(t) + "_" + std::to_string(r);
                    sr.path = "src/file_" + std::to_string(r) + ".cpp";
                    sr.snippet = "snippet payload " + std::to_string(i);
                    sr.score = 0.9 - 0.01 * r;
                    sr.metadata["t"] = std::to_string(t);
                    resp.results.push_back(std::move(sr));
                }

                Message msg{};
                msg.requestId = static_cast<uint64_t>(t * 10000 + i);
                msg.payload = Response{std::move(resp)};

                buf.clear();
                if (!ProtoSerializer::encode_payload_into(msg, buf)) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                auto dec = ProtoSerializer::decode_payload(buf);
                if (!dec) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                const auto& rt = std::get<SearchResponse>(std::get<Response>(dec.value().payload));
                if (rt.totalCount != static_cast<size_t>(t * 1000 + i) || rt.results.size() != 8) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }
    CHECK(failures.load() == 0);
}

} // namespace yams::daemon::test
