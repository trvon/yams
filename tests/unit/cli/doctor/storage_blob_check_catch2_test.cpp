// Unit tests for StorageBlobCheck — blob integrity verification
#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store_builder.h>
#include <yams/cli/doctor/checks/storage_blob_check.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/yams_cli.h>
#include <yams/compression/framed_payload.h>
#include <yams/crypto/hasher.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/storage/storage_engine.h>

#include <sqlite3.h>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <span>
#include <sstream>
#include <string>
#include <vector>

#include "../../../common/test_helpers_catch2.h"

namespace fs = std::filesystem;
using namespace yams::cli::doctor;

namespace {

struct DoctorTestEnv {
    fs::path dataDir;
    yams::test::ScopedEnvVar dataEnv;
    yams::test::ScopedEnvVar homeEnv;

    explicit DoctorTestEnv()
        : dataDir(yams::test::make_temp_dir("yams_doctor_test_")),
          dataEnv("YAMS_DATA_DIR", dataDir.string()), homeEnv("HOME", dataDir.string()) {
        fs::create_directories(dataDir);
    }

    std::unique_ptr<yams::cli::YamsCLI> makeCli() { return std::make_unique<yams::cli::YamsCLI>(); }
};

} // namespace

TEST_CASE("StorageBlobCheck - empty data dir has no issues", "[doctor][storage]") {
    DoctorTestEnv env;
    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;
    auto result = check.execute(ctx);

    CHECK(result.storageObjects == 0);
    CHECK(result.metadataDocuments == 0);
    CHECK(result.missingBlobs == 0);
    CHECK(result.orphanedBlobs == 0);
    CHECK(result.ok == true);
}

TEST_CASE("StorageBlobCheck - counts storage objects on disk", "[doctor][storage]") {
    DoctorTestEnv env;

    auto objectsDir = env.dataDir / "storage" / "objects";
    fs::create_directories(objectsDir);
    {
        std::ofstream f(objectsDir / "abc123deadbeef");
        f << "test content";
        f.close();
    }
    {
        std::ofstream f(objectsDir / "def456cafebabe");
        f << "more test content with longer data";
        f.close();
    }

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;
    auto result = check.execute(ctx);

    CHECK(result.storageObjects == 2);
    CHECK(result.storageBytes > 0);
    // No metadata DB (empty corpus): orphans can't be detected, ok is true
    CHECK(result.orphanedBlobs == 0);
    CHECK(result.ok == true);
}

TEST_CASE("StorageBlobCheck - render produces output", "[doctor][storage]") {
    DoctorTestEnv env;
    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;
    auto result = check.execute(ctx);

    std::ostringstream os;
    StorageBlobCheck::render(os, result);
    auto output = os.str();

    CHECK_FALSE(output.empty());
    CHECK(output.find("empty") != std::string::npos);
}

namespace {

void createDocumentsDb(const fs::path& dbPath,
                       const std::vector<std::pair<std::string, std::string>>& docs) {
    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open(dbPath.string().c_str(), &db) == SQLITE_OK);
    const char* createSql = "CREATE TABLE documents ("
                            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
                            "file_path TEXT NOT NULL,"
                            "sha256_hash TEXT,"
                            "extraction_status TEXT NOT NULL DEFAULT 'completed'"
                            ");";
    REQUIRE(sqlite3_exec(db, createSql, nullptr, nullptr, nullptr) == SQLITE_OK);

    sqlite3_stmt* stmt = nullptr;
    REQUIRE(sqlite3_prepare_v2(db,
                               "INSERT INTO documents (file_path, sha256_hash, extraction_status) "
                               "VALUES (?, ?, 'completed')",
                               -1, &stmt, nullptr) == SQLITE_OK);
    for (const auto& [filePath, hash] : docs) {
        sqlite3_reset(stmt);
        sqlite3_bind_text(stmt, 1, filePath.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, hash.c_str(), -1, SQLITE_TRANSIENT);
        REQUIRE(sqlite3_step(stmt) == SQLITE_DONE);
    }
    sqlite3_finalize(stmt);
    sqlite3_close(db);
}

void writeShardedObject(const fs::path& objectsDir, const std::string& hash,
                        std::span<const std::byte> data) {
    auto p = objectsDir / hash.substr(0, 2) / hash.substr(2);
    fs::create_directories(p.parent_path());
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    REQUIRE(out.good());
    out.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
    out.close();
    REQUIRE(out.good());
}

void writeShardedManifest(const fs::path& manifestsDir, const std::string& docHash,
                          std::span<const std::byte> data) {
    auto p = manifestsDir / docHash.substr(0, 2) / (docHash.substr(2) + ".manifest");
    fs::create_directories(p.parent_path());
    std::ofstream out(p, std::ios::binary | std::ios::trunc);
    REQUIRE(out.good());
    out.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
    out.close();
    REQUIRE(out.good());
}

std::vector<std::byte> bytesOf(std::string_view text) {
    std::vector<std::byte> out(text.size());
    std::memcpy(out.data(), text.data(), text.size());
    return out;
}

} // namespace

TEST_CASE("StorageBlobCheck - reconstructs 64-char sharded object hashes", "[doctor][storage]") {
    DoctorTestEnv env;
    const auto payload = bytesOf("single sharded blob content for doctor check");
    const auto hash = yams::crypto::SHA256Hasher::hash(payload);
    REQUIRE(hash.size() == 64);

    writeShardedObject(env.dataDir / "storage" / "objects", hash, payload);
    createDocumentsDb(env.dataDir / "yams.db", {{"/tmp/single.txt", hash}});

    auto cli = env.makeCli();
    REQUIRE(cli->ensureMetadataInitialized().has_value());
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;
    auto result = check.execute(ctx);

    CHECK(result.storageObjects == 1);
    CHECK(result.metadataDocuments == 1);
    CHECK(result.missingBlobs == 0);
    CHECK(result.orphanedBlobs == 0);
    CHECK(result.ok == true);
}

TEST_CASE("StorageBlobCheck - accounts for chunks in plain and CNRK-compressed manifests",
          "[doctor][storage]") {
    DoctorTestEnv env;
    const auto objectsDir = env.dataDir / "storage" / "objects";
    const auto manifestsDir = env.dataDir / "storage" / "manifests";

    const auto c1 = bytesOf(std::string(2048, 'a'));
    const auto c2 = bytesOf(std::string(2048, 'b'));
    const auto c3 = bytesOf(std::string(2048, 'c'));
    const auto c4 = bytesOf(std::string(2048, 'd'));
    const auto orphan = bytesOf("unreferenced orphan payload");

    const auto h1 = yams::crypto::SHA256Hasher::hash(c1);
    const auto h2 = yams::crypto::SHA256Hasher::hash(c2);
    const auto h3 = yams::crypto::SHA256Hasher::hash(c3);
    const auto h4 = yams::crypto::SHA256Hasher::hash(c4);
    const auto hOrphan = yams::crypto::SHA256Hasher::hash(orphan);

    std::vector<std::byte> doc1Bytes;
    doc1Bytes.insert(doc1Bytes.end(), c1.begin(), c1.end());
    doc1Bytes.insert(doc1Bytes.end(), c2.begin(), c2.end());
    const auto doc1Hash = yams::crypto::SHA256Hasher::hash(doc1Bytes);

    std::vector<std::byte> doc2Bytes;
    doc2Bytes.insert(doc2Bytes.end(), c3.begin(), c3.end());
    doc2Bytes.insert(doc2Bytes.end(), c4.begin(), c4.end());
    const auto doc2Hash = yams::crypto::SHA256Hasher::hash(doc2Bytes);

    writeShardedObject(objectsDir, h1, c1);
    writeShardedObject(objectsDir, h2, c2);
    writeShardedObject(objectsDir, h3, c3);
    writeShardedObject(objectsDir, h4, c4);
    writeShardedObject(objectsDir, hOrphan, orphan);

    yams::manifest::ManifestManager::Config mCfg;
    mCfg.enableCaching = false;
    yams::manifest::ManifestManager manifestManager(mCfg);

    // Doc 1: plain serialized manifest
    {
        yams::FileInfo info{};
        info.hash = doc1Hash;
        info.size = doc1Bytes.size();
        info.originalName = "doc1.bin";
        info.mimeType = "application/octet-stream";
        std::vector<yams::manifest::ChunkRef> chunks{
            {.hash = h1, .offset = 0, .size = static_cast<uint32_t>(c1.size())},
            {.hash = h2, .offset = c1.size(), .size = static_cast<uint32_t>(c2.size())},
        };
        auto m = manifestManager.createManifest(info, chunks);
        REQUIRE(m.has_value());
        auto ser = manifestManager.serialize(m.value());
        REQUIRE(ser.has_value());
        writeShardedManifest(manifestsDir, doc1Hash, ser.value());
    }

    // Doc 2: CNRK-compressed manifest
    {
        yams::FileInfo info{};
        info.hash = doc2Hash;
        info.size = doc2Bytes.size();
        info.originalName = "doc2.bin";
        info.mimeType = "application/octet-stream";
        std::vector<yams::manifest::ChunkRef> chunks{
            {.hash = h3, .offset = 0, .size = static_cast<uint32_t>(c3.size())},
            {.hash = h4, .offset = c3.size(), .size = static_cast<uint32_t>(c4.size())},
        };
        auto m = manifestManager.createManifest(info, chunks);
        REQUIRE(m.has_value());
        auto ser = manifestManager.serialize(m.value());
        REQUIRE(ser.has_value());
        auto framed = yams::compression::encodeFramedPayload(ser.value());
        REQUIRE(framed.has_value());
        writeShardedManifest(manifestsDir, doc2Hash, framed.value());
    }

    createDocumentsDb(env.dataDir / "yams.db",
                      {{"/tmp/doc1.bin", doc1Hash}, {"/tmp/doc2.bin", doc2Hash}});

    auto cli = env.makeCli();
    REQUIRE(cli->ensureMetadataInitialized().has_value());
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;

    auto withOrphan = check.execute(ctx);
    CHECK(withOrphan.storageObjects == 5);
    CHECK(withOrphan.metadataDocuments == 2);
    CHECK(withOrphan.missingBlobs == 0);
    CHECK(withOrphan.orphanedBlobs == 1);
    REQUIRE(withOrphan.orphanedBlobDetails.size() == 1);
    CHECK(withOrphan.orphanedBlobDetails[0].objectPath == hOrphan);
    CHECK(withOrphan.ok == false);

    // Removing the genuine orphan makes the corpus clean.
    fs::remove(objectsDir / hOrphan.substr(0, 2) / hOrphan.substr(2));
    auto clean = check.execute(ctx);
    CHECK(clean.storageObjects == 4);
    CHECK(clean.missingBlobs == 0);
    CHECK(clean.orphanedBlobs == 0);
    CHECK(clean.ok == true);
}

TEST_CASE("StorageBlobCheck - corrupted manifest fails closed and suppresses false orphans",
          "[doctor][storage]") {
    DoctorTestEnv env;
    const auto objectsDir = env.dataDir / "storage" / "objects";
    const auto manifestsDir = env.dataDir / "storage" / "manifests";

    const auto c1 = bytesOf(std::string(2048, 'x'));
    const auto c2 = bytesOf(std::string(2048, 'y'));
    const auto h1 = yams::crypto::SHA256Hasher::hash(c1);
    const auto h2 = yams::crypto::SHA256Hasher::hash(c2);

    std::vector<std::byte> docBytes;
    docBytes.insert(docBytes.end(), c1.begin(), c1.end());
    docBytes.insert(docBytes.end(), c2.begin(), c2.end());
    const auto docHash = yams::crypto::SHA256Hasher::hash(docBytes);

    writeShardedObject(objectsDir, h1, c1);
    writeShardedObject(objectsDir, h2, c2);

    // Write a corrupted manifest for docHash (not valid protobuf or valid CNRK frame).
    const auto corruptManifest = bytesOf("not-a-valid-manifest-payload");
    writeShardedManifest(manifestsDir, docHash, corruptManifest);

    createDocumentsDb(env.dataDir / "yams.db", {{"/tmp/corrupt_manifest_doc.bin", docHash}});

    auto cli = env.makeCli();
    REQUIRE(cli->ensureMetadataInitialized().has_value());
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;
    auto result = check.execute(ctx);

    CHECK(result.storageObjects == 2);
    CHECK(result.metadataDocuments == 1);
    CHECK(result.missingBlobs == 1);
    // Fail closed: corrupted manifest must suppress orphan flagging so live chunks aren't reported.
    CHECK(result.orphanedBlobs == 0);
    CHECK(result.orphanedBlobDetails.empty());
    CHECK(result.ok == false);
}

TEST_CASE("StorageBlobCheck - deep verification catches bit-flipped plain and CNRK blobs",
          "[doctor][storage][deep]") {
    DoctorTestEnv env;
    const auto objectsDir = env.dataDir / "storage" / "objects";

    const auto plainPayload = bytesOf(std::string(2048, 'p'));
    const auto plainHash = yams::crypto::SHA256Hasher::hash(plainPayload);
    writeShardedObject(objectsDir, plainHash, plainPayload);

    const auto cnrkPayload = bytesOf(std::string(4096, 'z'));
    const auto cnrkHash = yams::crypto::SHA256Hasher::hash(cnrkPayload);
    auto framed = yams::compression::encodeFramedPayload(cnrkPayload);
    REQUIRE(framed.has_value());
    writeShardedObject(objectsDir, cnrkHash, framed.value());

    // Uncompressed blob whose literal content starts with "CNRK" must not false-positive
    const auto literalCnrk = bytesOf("CNRK_uncompressed_literal_blob_content");
    const auto literalCnrkHash = yams::crypto::SHA256Hasher::hash(literalCnrk);
    writeShardedObject(objectsDir, literalCnrkHash, literalCnrk);

    createDocumentsDb(env.dataDir / "yams.db", {{"/tmp/plain.bin", plainHash},
                                                {"/tmp/cnrk.bin", cnrkHash},
                                                {"/tmp/literal_cnrk.bin", literalCnrkHash}});

    auto cli = env.makeCli();
    REQUIRE(cli->ensureMetadataInitialized().has_value());
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;

    // Healthy deep check passes via explicit verifyHashes=true
    auto clean = check.execute(ctx, /*verifyHashes=*/true);
    CHECK(clean.verifiedBlobs == 3);
    CHECK(clean.corruptedBlobs == 0);
    CHECK(clean.ok == true);

    // Bit-flip one byte in the plain blob and one byte in the CNRK blob
    auto flipLastByte = [&](const std::string& hash) {
        auto p = objectsDir / hash.substr(0, 2) / hash.substr(2);
        std::fstream f(p, std::ios::in | std::ios::out | std::ios::binary);
        REQUIRE(f.good());
        f.seekg(-1, std::ios::end);
        char b = 0;
        f.get(b);
        b ^= static_cast<char>(0xFF);
        f.seekp(-1, std::ios::end);
        f.put(b);
        f.close();
    };
    flipLastByte(plainHash);
    flipLastByte(cnrkHash);

    // Shallow check does not detect bit-flips
    auto shallow = check.execute(ctx, /*verifyHashes=*/false);
    CHECK(shallow.corruptedBlobs == 0);
    CHECK(shallow.ok == true);

    // Deep check via DoctorContext::setDeep(true) catches both corrupted blobs
    ctx.setDeep(true);
    auto deep = check.execute(ctx);
    CHECK(deep.verifiedBlobs == 1);
    CHECK(deep.corruptedBlobs == 2);
    CHECK(deep.corruptedBlobDetails.size() == 2);
    CHECK(deep.ok == false);
}

TEST_CASE("StorageBlobCheck - verifies packed .ypk + loose objects strictly read-only",
          "[doctor][storage][packed]") {
    DoctorTestEnv env;
    const auto storageDir = env.dataDir / "storage";

    yams::api::ContentStoreConfig cfg;
    cfg.storagePath = storageDir;
    cfg.enableCompression = true;
    cfg.enableDeduplication = true;
    cfg.enablePackedStorage = true;
    cfg.packMaxObjectBytes = 64 * 1024;
    cfg.packSegmentBytes = 256 * 1024;
    auto storeRes = yams::api::ContentStoreBuilder().withConfig(cfg).build();
    REQUIRE(storeRes.has_value());
    auto store = std::move(storeRes).value();

    const auto packedPayload = bytesOf(std::string(4096, 'P'));
    auto rPacked = store->storeBytes(packedPayload, yams::api::ContentMetadata{.name = "p.txt"});
    REQUIRE(rPacked.has_value());

    std::vector<std::byte> loosePayload(96 * 1024);
    uint64_t rngState = 0x9e3779b97f4a7c15ULL;
    for (auto& b : loosePayload) {
        rngState ^= rngState >> 12;
        rngState ^= rngState << 25;
        rngState ^= rngState >> 27;
        b = static_cast<std::byte>((rngState * 0x2545F4914F6CDD1DULL) >> 56);
    }
    const auto looseHash = yams::crypto::SHA256Hasher::hash(loosePayload);
    REQUIRE(store->getStorageEngine()->store(looseHash, loosePayload).has_value());
    REQUIRE(fs::exists(storageDir / "objects" / looseHash.substr(0, 2) / looseHash.substr(2)));
    store.reset();

    // Remove storage/temp to prove read-only doctor does not recreate it.
    std::error_code rmEc;
    fs::remove_all(storageDir / "temp", rmEc);
    REQUIRE_FALSE(fs::exists(storageDir / "temp"));

    const auto segPath = storageDir / "packs" / "pack_00000001.ypk";
    REQUIRE(fs::exists(segPath));
    const auto segSizeBefore = fs::file_size(segPath);

    createDocumentsDb(env.dataDir / "yams.db",
                      {{"/tmp/p.txt", rPacked.value().contentHash}, {"/tmp/l.bin", looseHash}});

    auto cli = env.makeCli();
    REQUIRE(cli->ensureMetadataInitialized().has_value());
    DoctorContext ctx(cli.get());
    StorageBlobCheck check;

    auto res = check.execute(ctx, /*verifyHashes=*/true);
    CHECK(res.storageObjects == 2);
    CHECK(res.storageBytes > 0);
    CHECK(res.verifiedBlobs == 2);
    CHECK(res.missingBlobs == 0);
    CHECK(res.corruptedBlobs == 0);
    CHECK(res.ok == true);
    CHECK(fs::file_size(segPath) == segSizeBefore);
    CHECK_FALSE(fs::exists(storageDir / "temp"));
}
