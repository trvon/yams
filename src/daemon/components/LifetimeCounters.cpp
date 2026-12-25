// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/components/LifetimeCounters.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <fstream>
#include <limits>
#include <string>
#include <string_view>
#include <system_error>

namespace yams::daemon {

namespace {

// Names in the saved file, in LifetimeCounter order. Renaming one drops its saved total.
constexpr std::array<std::string_view, kLifetimeCounterCount> kNames{
    "requests",       "searches",          "post_ingest_processed", "post_ingest_failed",
    "repair_batches", "repair_embeddings", "dedup_saved_bytes",
};

std::uint64_t addSaturating(std::uint64_t a, std::uint64_t b) noexcept {
    const auto room = std::numeric_limits<std::uint64_t>::max() - a;
    return a + (b < room ? b : room);
}

Result<LifetimeTotals> parseTotals(std::istream& in) {
    const auto payload = nlohmann::json::parse(in, nullptr, /*allow_exceptions=*/false);
    if (!payload.is_object()) {
        return Error{ErrorCode::InvalidData, "lifetime counters file is not a JSON object"};
    }
    LifetimeTotals totals{};
    for (std::size_t i = 0; i < kNames.size(); ++i) {
        const auto it = payload.find(kNames[i]);
        if (it == payload.end()) {
            continue; // written before this counter existed
        }
        if (!it->is_number_unsigned()) {
            return Error{ErrorCode::InvalidData,
                         "lifetime counter is not an unsigned number: " + std::string(kNames[i])};
        }
        totals[i] = it->get<std::uint64_t>();
    }
    return totals;
}

} // namespace

Result<void> LifetimeCounters::open(const std::filesystem::path& path) {
    namespace fs = std::filesystem;
    LifetimeTotals loaded{};
    std::error_code ec;
    const bool present = fs::exists(path, ec);
    if (ec) {
        return Error{ErrorCode::IOError,
                     "cannot check lifetime counters file: " + path.string() + ": " + ec.message()};
    }
    if (present) {
        std::ifstream in(path);
        if (!in) {
            return Error{ErrorCode::IOError, "cannot open lifetime counters: " + path.string()};
        }
        auto parsed = parseTotals(in);
        in.close();
        if (parsed) {
            loaded = parsed.value();
        } else {
            auto aside = path;
            aside += ".corrupt";
            fs::rename(path, aside, ec);
            if (ec) {
                return Error{ErrorCode::IOError,
                             "cannot set aside " + path.string() + ": " + ec.message()};
            }
            spdlog::warn("Lifetime counters restart from zero: {} (kept as {})",
                         parsed.error().message, aside.string());
        }
    }

    std::lock_guard lock(mutex_);
    path_ = path;
    for (std::size_t i = 0; i < totals_.size(); ++i) {
        totals_[i] = addSaturating(totals_[i], loaded[i]);
    }
    saved_ = loaded;
    return {};
}

bool LifetimeCounters::isOpen() const {
    std::lock_guard lock(mutex_);
    return !path_.empty();
}

void LifetimeCounters::observe(LifetimeCounter counter, std::uint64_t current) {
    const auto i = static_cast<std::size_t>(counter);
    std::lock_guard lock(mutex_);
    const auto growth = current >= lastSeen_[i] ? current - lastSeen_[i] : current;
    totals_[i] = addSaturating(totals_[i], growth);
    sinceStart_[i] = addSaturating(sinceStart_[i], growth);
    lastSeen_[i] = current;
}

LifetimeCounters::LifetimeReadout LifetimeCounters::observeBatch(const LifetimeTotals& currents,
                                                                 std::uint8_t presentMask) {
    std::lock_guard lock(mutex_);
    for (std::size_t i = 0; i < kLifetimeCounterCount; ++i) {
        if ((presentMask & static_cast<std::uint8_t>(1U << i)) == 0) {
            continue;
        }
        const auto current = currents[i];
        const auto growth = current >= lastSeen_[i] ? current - lastSeen_[i] : current;
        totals_[i] = addSaturating(totals_[i], growth);
        sinceStart_[i] = addSaturating(sinceStart_[i], growth);
        lastSeen_[i] = current;
    }
    return LifetimeReadout{sinceStart_, totals_, !path_.empty()};
}

LifetimeTotals LifetimeCounters::totals() const {
    std::lock_guard lock(mutex_);
    return totals_;
}

LifetimeTotals LifetimeCounters::sinceStart() const {
    std::lock_guard lock(mutex_);
    return sinceStart_;
}

Result<void> LifetimeCounters::save() {
    namespace fs = std::filesystem;
    std::lock_guard saveLock(saveMutex_);
    fs::path path;
    LifetimeTotals totals{};
    {
        std::lock_guard lock(mutex_);
        if (path_.empty() || totals_ == saved_) {
            return {};
        }
        path = path_;
        totals = totals_;
    }

    nlohmann::json payload = nlohmann::json::object();
    for (std::size_t i = 0; i < kNames.size(); ++i) {
        payload[std::string(kNames[i])] = totals[i];
    }
    auto tmp = path;
    tmp += ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        out << payload.dump(2) << '\n';
        out.close();
        if (!out) {
            return Error{ErrorCode::IOError, "cannot write lifetime counters: " + tmp.string()};
        }
    }
    std::error_code ec;
    fs::rename(tmp, path, ec);
    if (ec) {
        return Error{ErrorCode::IOError, "cannot replace " + path.string() + ": " + ec.message()};
    }

    std::lock_guard lock(mutex_);
    saved_ = totals;
    return {};
}

} // namespace yams::daemon
