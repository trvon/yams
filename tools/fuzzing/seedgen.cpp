// SPDX-License-Identifier: GPL-3.0-or-later
// Structured seed generator for IPC fuzzers.

#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/daemon/ipc/message_framing.h>
#include <yams/daemon/ipc/proto_serializer.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

using namespace yams::daemon;

namespace fs = std::filesystem;

namespace {

struct Args {
    fs::path outRoot;
    uint32_t maxSeeds = 40;
};

bool parseArgs(int argc, char** argv, Args& out) {
    for (int i = 1; i < argc; ++i) {
        std::string_view arg(argv[i]);
        if (arg == "--out" && i + 1 < argc) {
            out.outRoot = fs::path(argv[++i]);
        } else if (arg == "--max-seeds" && i + 1 < argc) {
            out.maxSeeds = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--help" || arg == "-h") {
            return false;
        } else {
            std::cerr << "Unknown arg: " << arg << "\n";
            return false;
        }
    }

    if (out.outRoot.empty()) {
        std::cerr << "Missing required --out <dir>\n";
        return false;
    }
    if (out.maxSeeds == 0) {
        out.maxSeeds = 1;
    }
    return true;
}

bool writeFile(const fs::path& path, std::span<const uint8_t> bytes) {
    std::ofstream out(path, std::ios::binary);
    if (!out.is_open()) {
        return false;
    }
    out.write(reinterpret_cast<const char*>(bytes.data()),
              static_cast<std::streamsize>(bytes.size()));
    return static_cast<bool>(out);
}

std::vector<uint8_t> flipOneByte(std::vector<uint8_t> bytes) {
    if (!bytes.empty()) {
        bytes[bytes.size() / 2] ^= 0xA5;
    }
    return bytes;
}

Message makeMsg(uint64_t requestId, Request req) {
    Message msg{};
    msg.version = 1;
    msg.requestId = requestId;
    msg.payload = std::move(req);
    msg.expectsStreamingResponse = false;
    return msg;
}

std::vector<Message> buildStructuredMessages() {
    std::vector<Message> msgs;
    uint64_t id = 1;

    // SearchRequest edge cases
    {
        SearchRequest r{};
        r.query = "";
        r.limit = 0;
        r.fuzzy = false;
        r.literalText = true;
        r.similarity = 0.0;
        r.timeout = std::chrono::milliseconds{0};
        r.searchType = "keyword";
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<SearchRequest>, std::move(r)}));
    }
    {
        SearchRequest r{};
        r.query = "   ";
        r.limit = 1;
        r.fuzzy = true;
        r.literalText = false;
        r.similarity = 1.0;
        r.timeout = std::chrono::milliseconds{1};
        r.searchType = "semantic";
        r.pathPatterns = {"**/*.cpp", "**/*.hpp", "**/*"};
        r.tags = {"", "pinned", "pinned"};
        r.matchAllTags = true;
        r.afterContext = 3;
        r.beforeContext = 3;
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<SearchRequest>, std::move(r)}));
    }
    {
        SearchRequest r{};
        r.query = std::string(4096, 'A');
        r.limit = static_cast<size_t>(std::numeric_limits<uint32_t>::max());
        r.fuzzy = true;
        r.literalText = true;
        r.similarity = std::numeric_limits<double>::quiet_NaN();
        r.timeout = std::chrono::milliseconds{-1};
        r.searchType = "hybrid";
        r.extension = ".txt";
        r.mimeType = "text/plain";
        r.textOnly = true;
        r.binaryOnly = true; // conflicting on purpose
        r.vectorStageTimeoutMs = -1;
        r.keywordStageTimeoutMs = 0;
        r.snippetHydrationTimeoutMs = 1;
        r.useSession = true;
        r.sessionName = "sess";
        r.instanceId = "instance-00000000-0000-0000-0000-000000000000";
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<SearchRequest>, std::move(r)}));
    }
    {
        SearchRequest r{};
        r.query = std::string("nul\0byte", 8);
        r.limit = 20;
        r.fuzzy = false;
        r.literalText = false;
        r.similarity = std::numeric_limits<double>::infinity();
        r.timeout = std::chrono::milliseconds{5000};
        r.searchType = "unknown-type";
        r.pathsOnly = true;
        r.jsonOutput = true;
        r.showLineNumbers = true;
        r.context = -1;
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<SearchRequest>, std::move(r)}));
    }

    // GrepRequest edge cases
    {
        GrepRequest r{};
        r.pattern = "";
        r.path = "";
        r.paths = {};
        r.caseInsensitive = false;
        r.invertMatch = false;
        r.contextLines = 0;
        r.maxMatches = 0;
        r.recursive = true;
        r.literalText = true;
        r.regexOnly = false;
        r.semanticLimit = 0;
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<GrepRequest>, std::move(r)}));
    }
    {
        GrepRequest r{};
        r.pattern = "(.+)+";
        r.path = "./";
        r.paths = {".", "..", "src", "include"};
        r.caseInsensitive = true;
        r.invertMatch = true;
        r.contextLines = -1;
        r.maxMatches = static_cast<size_t>(std::numeric_limits<uint64_t>::max());
        r.includePatterns = {"**/*.cpp", "**/*.h", "**/*.md"};
        r.recursive = false;
        r.wholeWord = true;
        r.showLineNumbers = true;
        r.showFilename = true;
        r.noFilename = true; // conflicting
        r.countOnly = true;
        r.filesOnly = true;
        r.filesWithoutMatch = true; // conflicting
        r.pathsOnly = true;
        r.literalText = false;
        r.regexOnly = true;
        r.semanticLimit = static_cast<size_t>(std::numeric_limits<uint64_t>::max());
        r.filterTags = {"pinned", "", "fuzz"};
        r.matchAllTags = true;
        r.colorMode = "always";
        r.beforeContext = std::numeric_limits<int>::min();
        r.afterContext = std::numeric_limits<int>::max();
        r.showDiff = true;
        r.useSession = true;
        r.sessionName = "sess";
        r.instanceId = "instance-11111111-1111-1111-1111-111111111111";
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<GrepRequest>, std::move(r)}));
    }
    {
        GrepRequest r{};
        r.pattern = std::string(2048, 'B');
        r.path = "src/daemon/ipc";
        r.paths = {"src/daemon/ipc/proto_serializer.cpp"};
        r.caseInsensitive = false;
        r.invertMatch = false;
        r.contextLines = 999999;
        r.maxMatches = 1;
        r.includePatterns = {"**/*"};
        r.recursive = true;
        r.literalText = true;
        r.regexOnly = false;
        r.semanticLimit = 10;
        r.colorMode = "never";
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<GrepRequest>, std::move(r)}));
    }

    // DeleteRequest edge cases
    {
        DeleteRequest r{};
        r.hash = "";
        r.purge = false;
        r.name = "";
        r.force = false;
        r.dryRun = true;
        r.keepRefs = true;
        r.recursive = false;
        r.verbose = true;
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<DeleteRequest>, std::move(r)}));
    }
    {
        DeleteRequest r{};
        r.hash = "deadbeef";
        r.purge = true;
        r.name = "../../etc/passwd";
        r.names = {"a", "b", "..", "./x", std::string(256, 'C')};
        r.pattern = "**/*";
        r.directory = "/tmp";
        r.force = true;
        r.dryRun = false;
        r.keepRefs = false;
        r.recursive = true;
        r.verbose = true;
        r.sessionId = "sess";
        r.instanceId = "instance-22222222-2222-2222-2222-222222222222";
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<DeleteRequest>, std::move(r)}));
    }
    {
        DeleteRequest r{};
        r.hash = std::string(64, 'f');
        r.purge = false;
        r.pattern = "["; // malformed glob-ish
        r.directory = "";
        r.force = true;
        r.dryRun = true;
        r.recursive = true;
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<DeleteRequest>, std::move(r)}));
    }

    // A couple of simple baseline requests
    {
        PingRequest r{};
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<PingRequest>, std::move(r)}));
    }
    {
        StatusRequest r{};
        msgs.push_back(makeMsg(id++, Request{std::in_place_type<StatusRequest>, std::move(r)}));
    }

    return msgs;
}

bool writeString(const fs::path& path, std::string_view text) {
    return writeFile(
        path, std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(text.data()), text.size()));
}

void emitP2pInviteTrustSeeds(const fs::path& outDir) {
    using namespace yams::memory_sync;
    fs::create_directories(outDir);

    auto inviter = generateWriterKeyPair();
    auto peerWriter = generateWriterKeyPair();
    auto peerReader = generateWriterKeyPair();

    if (inviter && peerWriter && peerReader) {
        InviteRegistry registry("seed-corpus", 1, std::chrono::minutes{10},
                                [] { return std::int64_t{1700000000}; });

        if (auto tok = registry.issue("inviter-node-1", inviter.value().privateKeyPem,
                                      inviter.value().publicKeyPem, SyncRole::Writer);
            tok) {
            if (auto wire = tok.value().toTokenString(); wire) {
                (void)writeString(outDir / "seed_invite_writer_valid.txt", wire.value());

                auto tampered = wire.value();
                if (tampered.size() > 24) {
                    tampered[tampered.size() - 4] =
                        (tampered[tampered.size() - 4] == 'A') ? 'B' : 'A';
                }
                (void)writeString(outDir / "seed_invite_writer_tampered.txt", tampered);
            }
        }

        if (auto tok = registry.issue("inviter-node-1", inviter.value().privateKeyPem,
                                      inviter.value().publicKeyPem, SyncRole::Reader);
            tok) {
            if (auto wire = tok.value().toTokenString(); wire) {
                (void)writeString(outDir / "seed_invite_reader_valid.txt", wire.value());
            }
        }

        RuntimeTrustStore store;
        (void)store.enrollPeer("peer-writer", peerWriter.value().publicKeyPem, SyncRole::Writer);
        (void)store.enrollPeer("peer-reader", peerReader.value().publicKeyPem, SyncRole::Reader);
        (void)store.enrollPeer("peer-revoked", inviter.value().publicKeyPem, SyncRole::Writer);
        (void)store.revokePeer("peer-revoked", 42);
        (void)writeString(outDir / "seed_trust_store_valid.json", store.toJsonString());
    }

    // Adversarial wire/JSON/role seeds.
    (void)writeString(outDir / "seed_adv_prefix_only.txt", "yams-invite-v1:");
    (void)writeString(outDir / "seed_adv_bad_b64.txt", "yams-invite-v1:!!!not-base64!!!");
    (void)writeString(outDir / "seed_adv_role_reader.txt", "reader");
    (void)writeString(outDir / "seed_adv_role_writer.txt", "writer");
    (void)writeString(
        outDir / "seed_adv_trust_bad_role.json",
        R"({"schema_version":1,"peers":[{"node_id":"p1","public_key_pem":"bad","role":"admin","revoked":true,"revoked_after_counter":0}]})");
}

void emitIngestionPipelineSeeds(const fs::path& outDir) {
    fs::create_directories(outDir);

    auto makeSeed = [](uint8_t extSel, uint8_t modeByte, uint8_t chunkByte, uint8_t sizeByte,
                       std::string_view path, std::string_view payload) {
        std::vector<uint8_t> buf;
        buf.reserve(4 + path.size() + 1 + payload.size());
        buf.push_back(extSel);
        buf.push_back(modeByte);
        buf.push_back(chunkByte);
        buf.push_back(sizeByte);
        buf.insert(buf.end(), path.begin(), path.end());
        buf.push_back(0);
        buf.insert(buf.end(), payload.begin(), payload.end());
        return buf;
    };

    (void)writeFile(
        outDir / "seed_html_doc.bin",
        makeSeed(1, 0x12, 1, 8, "docs/index.html",
                 "<!DOCTYPE html><html><head><title>YAMS</title><script>alert(1)</script></head>"
                 "<body><h1>Overview</h1><p>Alpha &amp; Beta.</p></body></html>"));

    (void)writeFile(
        outDir / "seed_markdown_traversal.bin",
        makeSeed(3, 0x0A, 4, 4, "../../etc/passwd",
                 "# Heading\n\nParagraph one.\n\n## Subheading\n\n```cpp\nint x = 1;\n```\n"));

    (void)writeFile(outDir / "seed_pdf_magic.bin",
                    makeSeed(6, 0x00, 0, 16, "/var/data/report.pdf",
                             "%PDF-1.7\n1 0 obj\n<< /Type /Catalog >>\nendobj\n%%EOF\n"));

    const std::string epubPayload = std::string("PK\x03\x04\x14\x00\x00\x00\x00\x00", 10) +
                                    "mimetypeapplication/epub+zipMETA-INF/container.xmlcontent.opf";
    (void)writeFile(outDir / "seed_epub_zip.bin",
                    makeSeed(7, 0x18, 2, 12, "books/sample.epub", epubPayload));

    (void)writeFile(
        outDir / "seed_xml_entity.bin",
        makeSeed(5, 0x14, 3, 2, "dir//sub/./feed.xml",
                 "<?xml version=\"1.0\"?><!DOCTYPE x [<!ENTITY a \"AAAA\">]><r>&a;</r>"));

    const std::string utf16Payload("\xff\xfeH\x00e\x00l\x00l\x00o\x00\x00\xd8"
                                   "A\x00",
                                   16);
    (void)writeFile(outDir / "seed_utf16_invalid.bin",
                    makeSeed(0, 0x01, 0, 1, "notes\\win\\file.txt", utf16Payload));
}

} // namespace

int main(int argc, char** argv) {
    Args args;
    if (!parseArgs(argc, argv, args)) {
        std::cerr << "Usage: seedgen --out <dir> [--max-seeds N]\n";
        return 2;
    }

    const fs::path ipcProtocolDir = args.outRoot / "ipc_protocol";
    const fs::path ipcRoundtripDir = args.outRoot / "ipc_roundtrip";
    const fs::path requestHandlerDir = args.outRoot / "request_handler";
    const fs::path protoSerializerDir = args.outRoot / "proto_serializer";

    fs::create_directories(ipcProtocolDir);
    fs::create_directories(ipcRoundtripDir);
    fs::create_directories(requestHandlerDir);
    fs::create_directories(protoSerializerDir);

    MessageFramer framer;
    auto msgs = buildStructuredMessages();

    uint32_t written = 0;
    auto emit = [&](std::string_view stem, const Message& msg) {
        if (written >= args.maxSeeds) {
            return;
        }

        auto payloadRes = ProtoSerializer::encode_payload(msg);
        if (payloadRes) {
            auto payload = std::move(payloadRes.value());
            const auto outPath = protoSerializerDir / (std::string(stem) + "_payload.bin");
            if (writeFile(outPath, payload)) {
                ++written;
            }
        }

        auto frameRes = framer.frame_message(msg);
        if (frameRes) {
            auto frame = std::move(frameRes.value());

            const auto out1 = ipcProtocolDir / (std::string(stem) + "_frame.bin");
            const auto out2 = ipcRoundtripDir / (std::string(stem) + "_frame.bin");
            const auto out3 = requestHandlerDir / (std::string(stem) + "_frame.bin");
            (void)writeFile(out1, frame);
            (void)writeFile(out2, frame);
            (void)writeFile(out3, frame);

            // Mutations that preserve overall shape but exercise error paths
            auto badCrc = flipOneByte(frame);
            (void)writeFile(ipcProtocolDir / (std::string(stem) + "_badcrc.bin"), badCrc);
            (void)writeFile(ipcRoundtripDir / (std::string(stem) + "_badcrc.bin"), badCrc);
            (void)writeFile(requestHandlerDir / (std::string(stem) + "_badcrc.bin"), badCrc);
        }

        auto chunkRes = framer.frame_message_chunk(msg, /*last_chunk=*/true);
        if (chunkRes) {
            auto chunk = std::move(chunkRes.value());
            (void)writeFile(ipcProtocolDir / (std::string(stem) + "_chunk_last.bin"), chunk);
            (void)writeFile(ipcRoundtripDir / (std::string(stem) + "_chunk_last.bin"), chunk);
            (void)writeFile(requestHandlerDir / (std::string(stem) + "_chunk_last.bin"), chunk);
        }
    };

    uint32_t idx = 0;
    for (const auto& msg : msgs) {
        const std::string stem = "llm_" + std::to_string(idx++);
        emit(stem, msg);
    }

    emitP2pInviteTrustSeeds(args.outRoot / "p2p_invite_trust");
    emitIngestionPipelineSeeds(args.outRoot / "ingestion_pipeline");

    std::cout << "Wrote structured seeds (max=" << args.maxSeeds << ") into "
              << args.outRoot.string() << "\n";
    return 0;
}
