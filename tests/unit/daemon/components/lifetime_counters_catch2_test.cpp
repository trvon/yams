// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <yams/daemon/components/LifetimeCounters.h>

#include <filesystem>
#include <fstream>
#include <random>
#include <string>

using yams::daemon::LifetimeCounter;
using yams::daemon::LifetimeCounters;

namespace {

struct CounterFile {
    std::filesystem::path dir =
        std::filesystem::temp_directory_path() /
        ("yams_lifetime_counters_" + std::to_string(std::random_device{}()));
    std::filesystem::path path = dir / "lifetime_counters.json";
    CounterFile() { std::filesystem::create_directories(dir); }
    ~CounterFile() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
    void write(const std::string& text) const { std::ofstream(path) << text; }
};

std::uint64_t total(const LifetimeCounters& counters, LifetimeCounter counter) {
    return counters.totals()[static_cast<std::size_t>(counter)];
}

} // namespace

TEST_CASE("Lifetime totals continue across processes", "[daemon][metrics][lifetime]") {
    CounterFile file;
    {
        LifetimeCounters first;
        REQUIRE(first.open(file.path));
        first.observe(LifetimeCounter::Requests, 5);
        first.observe(LifetimeCounter::Requests, 12);
        first.observe(LifetimeCounter::DedupSavedBytes, 1ULL << 40U);
        REQUIRE(first.save());
    }
    LifetimeCounters second;
    second.observe(LifetimeCounter::Requests, 2); // counted before the file is opened
    REQUIRE(second.open(file.path));
    second.observe(LifetimeCounter::Requests, 3);
    CHECK(total(second, LifetimeCounter::Requests) == 15);
    CHECK(second.sinceStart()[static_cast<std::size_t>(LifetimeCounter::Requests)] == 3);
    CHECK(total(second, LifetimeCounter::DedupSavedBytes) == 1ULL << 40U);
    CHECK_FALSE(std::filesystem::exists(file.path.string() + ".tmp"));
}

TEST_CASE("Lifetime totals never go backwards when a source restarts",
          "[daemon][metrics][lifetime]") {
    LifetimeCounters counters;
    counters.observe(LifetimeCounter::Searches, 10);
    counters.observe(LifetimeCounter::Searches, 0);
    CHECK(total(counters, LifetimeCounter::Searches) == 10);
    counters.observe(LifetimeCounter::Searches, 4);
    CHECK(total(counters, LifetimeCounter::Searches) == 14);
    CHECK(counters.sinceStart() == counters.totals());
}

TEST_CASE("Lifetime counters write only when a total changed", "[daemon][metrics][lifetime]") {
    CounterFile file;
    LifetimeCounters counters;
    counters.observe(LifetimeCounter::Requests, 1);
    REQUIRE(counters.save()); // not open yet
    CHECK_FALSE(counters.isOpen());
    CHECK_FALSE(std::filesystem::exists(file.path));

    REQUIRE(counters.open(file.path));
    REQUIRE(counters.save());
    REQUIRE(std::filesystem::exists(file.path));

    std::filesystem::remove(file.path);
    REQUIRE(counters.save());
    CHECK_FALSE(std::filesystem::exists(file.path));
}

TEST_CASE("A damaged lifetime counters file is kept aside", "[daemon][metrics][lifetime]") {
    CounterFile file;
    const std::string damaged = GENERATE(std::string{}, std::string{"{\"requests\": 12"},
                                         std::string{"[]"}, std::string{"{\"requests\": -1}"});
    file.write(damaged);
    LifetimeCounters counters;
    REQUIRE(counters.open(file.path));
    counters.observe(LifetimeCounter::Requests, 1);
    REQUIRE(counters.save());
    CHECK(total(counters, LifetimeCounter::Requests) == 1);
    CHECK(std::filesystem::exists(file.path.string() + ".corrupt"));
}

TEST_CASE("Lifetime counters accept files without newer counters", "[daemon][metrics][lifetime]") {
    CounterFile file;
    file.write(R"({"requests": 7, "from_a_newer_version": 3})");
    LifetimeCounters counters;
    REQUIRE(counters.open(file.path));
    CHECK(total(counters, LifetimeCounter::Requests) == 7);
    CHECK(total(counters, LifetimeCounter::Searches) == 0);
}
