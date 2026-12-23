// SPDX-License-Identifier: GPL-3.0-or-later
// Clean-room Slice 3 benchmark: Database statement/bind/tx, ConnectionPool acquire/release &
// concurrent contention, and storage::Database (reference_db) throughput.

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/storage/reference_db.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

double usSince(Clock::time_point start) {
    return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
}

struct ScopedTempDir {
    std::filesystem::path dir;
    ScopedTempDir() {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        dir = std::filesystem::temp_directory_path() /
              ("yams_slice3_sqlite_bench_" + std::to_string(stamp));
        std::filesystem::create_directories(dir);
    }
    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

struct BenchResult {
    double usPerOp{0.0};
    std::uint64_t checksum{0};
};

// Bench 1: Database prepareCached + bind(int64/string/string_view/blob) + execute/step + tx
BenchResult benchMetadataDb(const std::filesystem::path& dbPath, std::size_t rows) {
    yams::metadata::Database db;
    auto openRes = db.open(dbPath.string(), yams::metadata::ConnectionMode::Create);
    if (!openRes) {
        std::cerr << "open failed: " << openRes.error().message << "\n";
        std::exit(1);
    }
    (void)db.execute("PRAGMA synchronous = NORMAL");
    (void)db.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, k TEXT, v TEXT, payload BLOB)");

    std::vector<std::byte> blob(64, std::byte{0x5A});
    std::uint64_t acc = 0;

    const auto t0 = Clock::now();
    // Insert in 20-row transactions
    constexpr std::size_t kBatch = 20;
    for (std::size_t base = 0; base < rows; base += kBatch) {
        if (!db.beginTransaction()) {
            std::exit(2);
        }
        auto stmtRes = db.prepareCached("INSERT INTO kv (id, k, v, payload) VALUES (?, ?, ?, ?)");
        if (!stmtRes) {
            std::exit(3);
        }
        auto stmt = std::move(stmtRes).value();
        const std::size_t end = std::min(base + kBatch, rows);
        for (std::size_t i = base; i < end; ++i) {
            const std::string key = "key_" + std::to_string(i);
            const std::string_view valView = key;
            (void)stmt->bindAll(static_cast<int64_t>(i), key, valView,
                                std::span<const std::byte>(blob));
            if (stmt->execute()) {
                acc += i;
            }
            (void)stmt->reset();
            (void)stmt->clearBindings();
        }
        if (!db.commit()) {
            std::exit(4);
        }
    }

    // Point lookups via prepareCached
    for (std::size_t i = 0; i < rows; ++i) {
        auto stmtRes = db.prepareCached("SELECT k, payload FROM kv WHERE id = ?");
        auto stmt = std::move(stmtRes).value();
        (void)stmt->bind(1, static_cast<int64_t>(i));
        auto stepRes = stmt->step();
        if (stepRes && stepRes.value()) {
            acc += stmt->getString(0).size() + stmt->getBlob(1).size();
        }
    }
    const double elapsedUs = usSince(t0);
    db.close();
    return {elapsedUs / static_cast<double>(rows), acc};
}

// Bench 2: Single-threaded ConnectionPool acquire/release + default callerTag + cached query
BenchResult benchPoolAcquireRelease(const std::filesystem::path& dbPath, std::size_t iters) {
    yams::metadata::ConnectionPoolConfig cfg{};
    cfg.minConnections = 2;
    cfg.maxConnections = 6;
    cfg.readOnly = true;
    yams::metadata::ConnectionPool pool(dbPath.string(), cfg);
    if (!pool.initialize()) {
        std::exit(5);
    }

    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    for (std::size_t i = 0; i < iters; ++i) {
        auto connRes = pool.acquire(); // Empty callerTag -> exercises default source_location tag!
        if (!connRes) {
            std::exit(6);
        }
        auto conn = std::move(connRes).value();
        auto stmtRes = (*conn)->prepareCached("SELECT k FROM kv WHERE id = ?");
        auto stmt = std::move(stmtRes).value();
        (void)stmt->bind(1, static_cast<int64_t>(i % 500));
        auto stepRes = stmt->step();
        if (stepRes && stepRes.value()) {
            acc += stmt->getString(0).size();
        }
    }
    const double elapsedUs = usSince(t0);
    pool.shutdown();
    return {elapsedUs / static_cast<double>(iters), acc};
}

// Bench 3: Multi-threaded ConnectionPool contention (8 readers on 4 connections)
BenchResult benchPoolConcurrent(const std::filesystem::path& dbPath, std::size_t opsPerThread) {
    yams::metadata::ConnectionPoolConfig cfg{};
    cfg.minConnections = 2;
    cfg.maxConnections = 4;
    cfg.readOnly = true;
    yams::metadata::ConnectionPool pool(dbPath.string(), cfg);
    if (!pool.initialize()) {
        std::exit(7);
    }

    constexpr std::size_t kThreads = 8;
    std::atomic<std::uint64_t> acc{0};
    const auto t0 = Clock::now();
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (std::size_t t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            std::uint64_t local = 0;
            for (std::size_t i = 0; i < opsPerThread; ++i) {
                auto connRes =
                    pool.acquire(std::chrono::milliseconds(5000),
                                 (t % 2 == 0) ? yams::metadata::ConnectionPriority::High
                                              : yams::metadata::ConnectionPriority::Normal);
                if (!connRes) {
                    continue;
                }
                auto conn = std::move(connRes).value();
                auto stmtRes = (*conn)->prepareCached("SELECT k FROM kv WHERE id = ?");
                if (!stmtRes) {
                    continue;
                }
                auto stmt = std::move(stmtRes).value();
                (void)stmt->bind(1, static_cast<int64_t>((t * 131 + i) % 500));
                auto stepRes = stmt->step();
                if (stepRes && stepRes.value()) {
                    local += stmt->getString(0).size();
                }
            }
            acc.fetch_add(local, std::memory_order_relaxed);
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    const double elapsedUs = usSince(t0);
    pool.shutdown();
    return {elapsedUs / static_cast<double>(kThreads * opsPerThread), acc.load()};
}

// Bench 4: storage::Database (reference_db.cpp) transactions + StatementCache
BenchResult benchReferenceDb(const std::filesystem::path& dbPath, std::size_t rows) {
    yams::storage::Database db(dbPath);
    db.execute("CREATE TABLE refs (hash TEXT PRIMARY KEY, cnt INTEGER)");
    yams::storage::StatementCache cache(db);

    std::uint64_t acc = 0;
    const auto t0 = Clock::now();
    constexpr std::size_t kBatch = 25;
    for (std::size_t base = 0; base < rows; base += kBatch) {
        db.beginTransaction();
        const std::size_t end = std::min(base + kBatch, rows);
        for (std::size_t i = base; i < end; ++i) {
            auto stmt = cache.get("ins", "INSERT OR REPLACE INTO refs (hash, cnt) VALUES (?, ?)");
            stmt.bind(1, "h_" + std::to_string(i));
            stmt.bind(2, static_cast<int64_t>(i + 1));
            stmt.execute();
        }
        db.commit();
    }
    for (std::size_t i = 0; i < rows; ++i) {
        auto stmt = cache.get("sel", "SELECT cnt FROM refs WHERE hash = ?");
        stmt.bind(1, "h_" + std::to_string(i));
        if (stmt.step()) {
            acc += static_cast<std::uint64_t>(stmt.getInt64(0));
        }
    }
    const double elapsedUs = usSince(t0);
    return {elapsedUs / static_cast<double>(rows), acc};
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);

    std::size_t dbRows = 1000;
    std::size_t poolIters = 6000;
    std::size_t concOpsPerThread = 1000;
    std::size_t refRows = 1000;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--scale" && i + 1 < argc) {
            const std::size_t s = static_cast<std::size_t>(std::stoul(argv[++i]));
            dbRows *= s;
            poolIters *= s;
            concOpsPerThread *= s;
            refRows *= s;
        }
    }

    ScopedTempDir tmp;
    const auto metaPath = tmp.dir / "meta.db";
    const auto refPath = tmp.dir / "refs.db";

    const auto meta = benchMetadataDb(metaPath, dbRows);
    const auto poolSeq = benchPoolAcquireRelease(metaPath, poolIters);
    const auto poolConc = benchPoolConcurrent(metaPath, concOpsPerThread);
    const auto ref = benchReferenceDb(refPath, refRows);

    std::ostringstream oracle;
    oracle << "meta=" << meta.checksum << ";seq=" << poolSeq.checksum
           << ";conc=" << poolConc.checksum << ";ref=" << ref.checksum;

    json out = {
        {"db_bind_step_tx_us_per_op", meta.usPerOp},
        {"pool_acquire_release_us_per_op", poolSeq.usPerOp},
        {"pool_concurrent_read_us_per_op", poolConc.usPerOp},
        {"reference_db_ops_us_per_op", ref.usPerOp},
        {"oracle", oracle.str()},
    };
    std::cout << out.dump() << "\n";
    return 0;
}
