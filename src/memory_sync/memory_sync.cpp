// SPDX-License-Identifier: GPL-3.0-or-later
// Bodies of MemorySyncLoop, moved out of the header (see memory_sync.h for the contract).
#include <yams/memory_sync/memory_sync.h>
#include <yams/profiling.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <yams/memory_sync/sync_failure_reporter.h>

#include <mutex>
#include <queue>
#include <tuple>
#include <typeinfo>
#include <unordered_map>

#include "sweep_store.h"

namespace yams::memory_sync {

void logSyncCycleReport(std::string_view line, bool failure) {
    if (failure) {
        spdlog::warn("[MemorySync] {}", line);
    } else {
        spdlog::info("[MemorySync] {}", line);
    }
}

namespace {
/// One attempt per window once a sweep proves it cannot satisfy its own bounds.
constexpr std::chrono::seconds kSweepBackoffBase{5};
constexpr std::chrono::seconds kSweepBackoffCap{600};

/// Order a multi-writer delta batch causally via Kahn's topological sort over
/// version-vector dependencies, tie-breaking deterministically by
/// `(origin, vv[origin], originalIndex)`. Any cycle members (impossible in valid
/// causal histories) are appended at the end so `classifyDirectDelta` rejects them.
std::vector<const MemoryDelta*> causalTopologicalOrder(std::span<const MemoryDelta> deltas) {
    const std::size_t n = deltas.size();
    std::vector<const MemoryDelta*> ordered;
    ordered.reserve(n);
    if (n == 0) {
        return ordered;
    }

    // Group indices by origin -> counter -> list of delta indices.
    std::map<NodeId, std::map<std::uint64_t, std::vector<std::size_t>>> byWriter;
    for (std::size_t i = 0; i < n; ++i) {
        const auto& rec = deltas[i].record;
        byWriter[rec.origin][rec.vv.get(rec.origin)].push_back(i);
    }

    std::vector<std::vector<std::size_t>> adj(n);
    std::vector<std::size_t> inDegree(n, 0);

    // 1. Same-writer sequential edges: (w, c_k) -> (w, c_{k+1}).
    for (const auto& [writer, counters] : byWriter) {
        (void)writer;
        auto prevIt = counters.begin();
        if (prevIt == counters.end()) {
            continue;
        }
        for (auto it = std::next(prevIt); it != counters.end(); ++it) {
            for (const std::size_t u : prevIt->second) {
                for (const std::size_t v : it->second) {
                    adj[u].push_back(v);
                    ++inDegree[v];
                }
            }
            prevIt = it;
        }
    }

    // 2. Cross-writer causal edges: if delta j observes depOrigin at depCounter > 0,
    // link the largest present counter <= depCounter for depOrigin to j.
    // Same-writer chain edges transitively enforce all smaller counters.
    for (std::size_t j = 0; j < n; ++j) {
        const auto& rec = deltas[j].record;
        for (const auto& [depOrigin, depCounter] : rec.vv.counters()) {
            if (depOrigin == rec.origin || depCounter == 0) {
                continue;
            }
            const auto writerIt = byWriter.find(depOrigin);
            if (writerIt == byWriter.end() || writerIt->second.empty()) {
                continue;
            }
            auto upper = writerIt->second.upper_bound(depCounter);
            if (upper == writerIt->second.begin()) {
                continue;
            }
            --upper;
            for (const std::size_t u : upper->second) {
                if (u != j) {
                    adj[u].push_back(j);
                    ++inDegree[j];
                }
            }
        }
    }

    const auto keyOf = [&](std::size_t idx) {
        const auto& rec = deltas[idx].record;
        return std::tuple<std::string_view, std::uint64_t, std::size_t>{
            rec.origin, rec.vv.get(rec.origin), idx};
    };
    const auto greaterIdx = [&](std::size_t lhs, std::size_t rhs) {
        return keyOf(lhs) > keyOf(rhs);
    };

    std::priority_queue<std::size_t, std::vector<std::size_t>, decltype(greaterIdx)> ready(
        greaterIdx);
    for (std::size_t i = 0; i < n; ++i) {
        if (inDegree[i] == 0) {
            ready.push(i);
        }
    }

    std::vector<bool> emitted(n, false);
    while (!ready.empty()) {
        const std::size_t u = ready.top();
        ready.pop();
        emitted[u] = true;
        ordered.push_back(&deltas[u]);
        for (const std::size_t v : adj[u]) {
            if (--inDegree[v] == 0) {
                ready.push(v);
            }
        }
    }

    // Append any unemitted (cyclic) entries deterministically so downstream validation rejects
    // them.
    if (ordered.size() < n) {
        std::vector<std::size_t> remaining;
        remaining.reserve(n - ordered.size());
        for (std::size_t i = 0; i < n; ++i) {
            if (!emitted[i]) {
                remaining.push_back(i);
            }
        }
        std::ranges::sort(
            remaining, [&](std::size_t lhs, std::size_t rhs) { return keyOf(lhs) < keyOf(rhs); });
        for (const std::size_t idx : remaining) {
            ordered.push_back(&deltas[idx]);
        }
    }
    return ordered;
}

/// Bounded content-addressed memo of already-verified index envelopes.
/// Because an index key's trailing digest is SHA-256(serialized_envelope), the
/// deserialized MemoryIndexRecord and serialized size are immutable functions of
/// that digest. Loops only consult this cache when their own `verifiedEnvelopes_`
/// set already vouches for the digest under the loop's trust/corpus/epoch policy,
/// eliminating O(N) redundant backend_->retrieve(key) calls across sync cycles.
struct CachedEnvelope {
    MemoryIndexRecord record;
    std::size_t envelopeBytes{0};
    std::size_t accountedBytes{0};
};

constexpr std::size_t kMaxCachedEnvelopes = 65536;
constexpr std::size_t kMaxCachedEnvelopeBytes = 16ULL * 1024ULL * 1024ULL;

struct EnvelopeCacheState {
    std::unordered_map<std::string, CachedEnvelope> entries;
    std::size_t totalBytes{0};
};

std::mutex& envelopeCacheMutex() {
    static std::mutex mu;
    return mu;
}

EnvelopeCacheState& envelopeCache() {
    static EnvelopeCacheState state;
    return state;
}

std::optional<CachedEnvelope> lookupCachedEnvelope(const std::string& recordHash) {
    std::lock_guard lock(envelopeCacheMutex());
    auto& state = envelopeCache();
    auto it = state.entries.find(recordHash);
    if (it == state.entries.end()) {
        return std::nullopt;
    }
    return it->second;
}

void storeCachedEnvelope(const std::string& recordHash, const MemoryIndexRecord& record,
                         std::size_t envelopeBytes) {
    const std::size_t entryBytes = envelopeBytes + recordHash.size() + sizeof(CachedEnvelope);
    if (entryBytes > kMaxCachedEnvelopeBytes) {
        return;
    }
    try {
        std::lock_guard lock(envelopeCacheMutex());
        auto& state = envelopeCache();
        if (state.entries.contains(recordHash)) {
            return;
        }
        if (state.entries.size() >= kMaxCachedEnvelopes ||
            state.totalBytes + entryBytes > kMaxCachedEnvelopeBytes) {
            state.entries.clear();
            state.totalBytes = 0;
        }
        auto [_, inserted] =
            state.entries.emplace(recordHash, CachedEnvelope{record, envelopeBytes, entryBytes});
        if (inserted) {
            state.totalBytes += entryBytes;
        }
    } catch (...) {
        // Cache is purely an optimization; ignore allocation failures.
    }
}
} // namespace

bool MemorySyncLoop::WriteCountingBackend::filesystemSnapshotEligible() const {
    // getType() is descriptive, not a cursor contract: a decorator may keep that name
    // while using opaque tokens. Only the built-in backend has known lexical cursors.
    return exclusive_ && !listingCacheDisabled_ &&
           (typeid(inner_) == typeid(storage::FilesystemBackend) || testing_lexicalBackend) &&
           !inner_.isRemote();
}

void MemorySyncLoop::WriteCountingBackend::incrementWrites() {
    if (writes_ == std::numeric_limits<std::uint64_t>::max()) {
        listingCacheDisabled_ = true;
        clearListingCaches();
        return;
    }
    ++writes_;
}

void MemorySyncLoop::WriteCountingBackend::clearExactPages() const {
    for (const auto& [_, page] : pages_) {
        unaccountKeys(page.keys);
    }
    pages_.clear();
}

void MemorySyncLoop::WriteCountingBackend::clearListingCaches() const noexcept {
    // Cache construction may have failed between allocation and accounting. Discard
    // everything without relying on potentially partial bookkeeping.
    pages_.clear();
    prefixListings_.clear();
    windows_.clear();
    declinedSnapshots_.clear();
    retainedKeyCount_ = 0;
    retainedKeyBytes_ = 0;
}

bool MemorySyncLoop::WriteCountingBackend::canRetainKeys(
    const std::vector<std::string>& keys) const {
    if (retainedKeyCount_ > maxRetainedKeys_ ||
        keys.size() > maxRetainedKeys_ - retainedKeyCount_) {
        return false;
    }
    auto remainingBytes = maxRetainedKeyBytes_ - std::min(retainedKeyBytes_, maxRetainedKeyBytes_);
    for (const auto& key : keys) {
        if (key.size() > remainingBytes) {
            return false;
        }
        remainingBytes -= key.size();
    }
    return true;
}

bool MemorySyncLoop::WriteCountingBackend::canRetainKey(std::string_view key) const {
    return retainedKeyCount_ < maxRetainedKeys_ && retainedKeyBytes_ <= maxRetainedKeyBytes_ &&
           key.size() <= maxRetainedKeyBytes_ - retainedKeyBytes_;
}

void MemorySyncLoop::WriteCountingBackend::accountKeys(const std::vector<std::string>& keys) const {
    retainedKeyCount_ += keys.size();
    for (const auto& key : keys) {
        retainedKeyBytes_ += key.size();
    }
}

void MemorySyncLoop::WriteCountingBackend::unaccountKeys(
    const std::vector<std::string>& keys) const {
    retainedKeyCount_ -= keys.size();
    for (const auto& key : keys) {
        retainedKeyBytes_ -= key.size();
    }
}

void MemorySyncLoop::WriteCountingBackend::invalidateIncompleteListings(std::string_view key) {
    for (auto it = prefixListings_.begin(); it != prefixListings_.end();) {
        if (!it->second.complete && key.starts_with(it->first)) {
            unaccountKeys(it->second.keys);
            it = prefixListings_.erase(it);
        } else {
            ++it;
        }
    }
}

void MemorySyncLoop::WriteCountingBackend::invalidateCompleteListings(std::string_view key) {
    for (auto it = prefixListings_.begin(); it != prefixListings_.end();) {
        if (it->second.complete && key.starts_with(it->first)) {
            unaccountKeys(it->second.keys);
            it = prefixListings_.erase(it);
        } else {
            ++it;
        }
    }
}

void MemorySyncLoop::WriteCountingBackend::updateCompleteListingsAfterStore(std::string_view key) {
    for (auto it = prefixListings_.begin(); it != prefixListings_.end();) {
        auto& listing = it->second;
        if (!listing.complete || !key.starts_with(it->first)) {
            ++it;
            continue;
        }
        const auto position = std::ranges::lower_bound(listing.keys, key);
        if (position != listing.keys.end() && *position == key) {
            ++it;
            continue;
        }
        if (!canRetainKey(key)) {
            unaccountKeys(listing.keys);
            it = prefixListings_.erase(it);
            continue;
        }
        if (testing_beforeCacheAllocation) {
            testing_beforeCacheAllocation("store-insert");
        }
        listing.keys.insert(position, std::string(key));
        ++retainedKeyCount_;
        retainedKeyBytes_ += key.size();
        ++it;
    }
}

void MemorySyncLoop::WriteCountingBackend::updateCompleteListingsAfterRemove(std::string_view key) {
    for (auto& [prefix, listing] : prefixListings_) {
        if (!listing.complete || !key.starts_with(prefix)) {
            continue;
        }
        const auto position = std::ranges::lower_bound(listing.keys, key);
        if (position == listing.keys.end() || *position != key) {
            continue;
        }
        --retainedKeyCount_;
        retainedKeyBytes_ -= position->size();
        listing.keys.erase(position);
    }
}

void MemorySyncLoop::WriteCountingBackend::beforeMutation(std::string_view key) {
    incrementWrites();
    clearExactPages();
    // A window is a partial traversal too: any matching mutation, applied or not, ends it.
    invalidateWindows(key);
    if (filesystemSnapshotEligible()) {
        // A partial traversal cannot be certified across any matching mutation, including a
        // failed call whose backend may have applied a partial side effect.
        invalidateIncompleteListings(key);
    }
}

void MemorySyncLoop::WriteCountingBackend::finishStore(std::string_view key, bool success) {
    try {
        if (!filesystemSnapshotEligible()) {
            return;
        }
        if (success) {
            updateCompleteListingsAfterStore(key);
        } else {
            invalidateCompleteListings(key);
        }
    } catch (...) {
        // This optimization must not turn a committed store into a publication failure
        // or leave overlapping prefixes with different views of the committed key.
        clearListingCaches();
    }
}

void MemorySyncLoop::WriteCountingBackend::finishRemove(std::string_view key, bool success) {
    try {
        if (!filesystemSnapshotEligible()) {
            return;
        }
        if (success) {
            updateCompleteListingsAfterRemove(key);
            std::erase_if(declinedSnapshots_,
                          [&](const std::string& prefix) { return key.starts_with(prefix); });
        } else {
            invalidateCompleteListings(key);
        }
    } catch (...) {
        clearListingCaches();
    }
}

storage::ObjectListPage MemorySyncLoop::WriteCountingBackend::pageFromSnapshot(
    const PrefixListing& listing, std::optional<std::string_view> cursor, std::size_t limit) const {
    const auto begin = cursor ? std::upper_bound(listing.keys.begin(), listing.keys.end(), *cursor,
                                                 [](std::string_view value,
                                                    const std::string& key) { return value < key; })
                              : listing.keys.begin();
    const auto available = static_cast<std::size_t>(std::distance(begin, listing.keys.end()));
    const auto count = std::min(limit, available);
    storage::ObjectListPage page;
    page.keys.assign(begin, std::next(begin, static_cast<std::ptrdiff_t>(count)));
    if (count < available) {
        page.nextCursor = page.keys.back();
    }
    return page;
}

void MemorySyncLoop::WriteCountingBackend::dropWindow(std::string_view prefix) const {
    if (const auto found = windows_.find(prefix); found != windows_.end()) {
        unaccountKeys(found->second.keys);
        windows_.erase(found);
    }
}

void MemorySyncLoop::WriteCountingBackend::invalidateWindows(std::string_view key) const {
    for (auto it = windows_.begin(); it != windows_.end();) {
        if (key.starts_with(it->first)) {
            unaccountKeys(it->second.keys);
            it = windows_.erase(it);
        } else {
            ++it;
        }
    }
}

std::optional<storage::ObjectListPage> MemorySyncLoop::WriteCountingBackend::pageFromWindow(
    std::string_view prefix, std::optional<std::string_view> cursor, std::size_t limit) const {
    const auto found = windows_.find(prefix);
    if (found == windows_.end() || found->second.keys.empty()) {
        return std::nullopt;
    }
    const auto& window = found->second;
    // The cursor must fall inside the run this window certifies: at or after its start
    // and strictly before its last key (a cursor at the last key needs the next window).
    if (cursor) {
        if ((window.start && *cursor < std::string_view{*window.start}) ||
            *cursor >= std::string_view{window.keys.back()}) {
            return std::nullopt;
        }
    } else if (window.start) {
        return std::nullopt;
    }
    const auto begin = cursor ? std::upper_bound(window.keys.begin(), window.keys.end(), *cursor,
                                                 [](std::string_view value,
                                                    const std::string& key) { return value < key; })
                              : window.keys.begin();
    const auto available = static_cast<std::size_t>(std::distance(begin, window.keys.end()));
    const auto count = std::min(limit, available);
    storage::ObjectListPage page;
    page.keys.assign(begin, std::next(begin, static_cast<std::ptrdiff_t>(count)));
    if (count < available || window.more) {
        page.nextCursor = page.keys.back();
    }
    return page;
}

Result<storage::ObjectListPage> MemorySyncLoop::WriteCountingBackend::listPageThroughWindow(
    std::string_view prefix, std::optional<std::string_view> cursor, std::size_t limit) const {
    if (auto served = pageFromWindow(prefix, cursor, limit)) {
        return std::move(*served);
    }
    dropWindow(prefix);
    const auto remainingKeys = maxRetainedKeys_ - std::min(retainedKeyCount_, maxRetainedKeys_);
    if (remainingKeys <= limit || (!windows_.contains(prefix) && windows_.size() >= kMaxPrefixes)) {
        return inner_.listPage(prefix, cursor, limit);
    }
    auto fetched = inner_.listPage(prefix, cursor, remainingKeys);
    if (!fetched) {
        return fetched.error();
    }
    auto& run = fetched.value();
    // Keep the longest prefix of the run that fits the byte budget; the rest is "more".
    auto remainingBytes = maxRetainedKeyBytes_ - std::min(retainedKeyBytes_, maxRetainedKeyBytes_);
    std::size_t fits = 0;
    for (; fits < run.keys.size(); ++fits) {
        if (run.keys[fits].size() > remainingBytes) {
            break;
        }
        remainingBytes -= run.keys[fits].size();
    }
    if (fits < limit && fits < run.keys.size()) {
        // Not even one page fits the budget: answer this page from the run, retain nothing.
        storage::ObjectListPage page;
        const auto count = std::min(limit, run.keys.size());
        page.keys.assign(run.keys.begin(),
                         std::next(run.keys.begin(), static_cast<std::ptrdiff_t>(count)));
        if (count < run.keys.size() || run.nextCursor) {
            page.nextCursor = page.keys.back();
        }
        return page;
    }
    ListingWindow window;
    if (cursor) {
        window.start = std::string(*cursor);
    }
    window.more = fits < run.keys.size() || run.nextCursor.has_value();
    run.keys.resize(fits);
    window.keys = std::move(run.keys);
    if (testing_beforeCacheAllocation) {
        testing_beforeCacheAllocation("window-insert");
    }
    const auto [inserted, retained] = windows_.emplace(std::string(prefix), std::move(window));
    if (retained) {
        accountKeys(inserted->second.keys);
    }
    if (auto served = pageFromWindow(prefix, cursor, limit)) {
        return std::move(*served);
    }
    // An empty run (nothing after the cursor) is a complete, empty final page.
    dropWindow(prefix);
    return storage::ObjectListPage{};
}

void MemorySyncLoop::WriteCountingBackend::observeFilesystemPage(
    std::string_view prefix, std::optional<std::string_view> cursor,
    const storage::ObjectListPage& page) const {
    auto existing = prefixListings_.find(prefix);
    if (!cursor) {
        if (existing != prefixListings_.end()) {
            unaccountKeys(existing->second.keys);
            prefixListings_.erase(existing);
        }
        if (prefixListings_.size() >= kMaxPrefixes || !canRetainKeys(page.keys)) {
            return;
        }
        PrefixListing listing;
        listing.keys.insert(listing.keys.end(), page.keys.begin(), page.keys.end());
        if (page.nextCursor) {
            listing.expectedCursor = *page.nextCursor;
        } else {
            listing.complete = true;
            std::ranges::sort(listing.keys);
        }
        if (testing_beforeCacheAllocation) {
            testing_beforeCacheAllocation("prefix-insert");
        }
        const auto [inserted, retained] =
            prefixListings_.emplace(std::string(prefix), std::move(listing));
        if (retained) {
            accountKeys(inserted->second.keys);
        }
        return;
    }

    if (existing == prefixListings_.end() || existing->second.complete ||
        std::string_view(existing->second.expectedCursor) != *cursor) {
        return;
    }
    if (!canRetainKeys(page.keys)) {
        unaccountKeys(existing->second.keys);
        prefixListings_.erase(existing);
        return;
    }
    if (testing_beforeCacheAllocation) {
        testing_beforeCacheAllocation("page-append");
    }
    existing->second.keys.insert(existing->second.keys.end(), page.keys.begin(), page.keys.end());
    accountKeys(page.keys);
    if (page.nextCursor) {
        existing->second.expectedCursor = *page.nextCursor;
    } else {
        existing->second.expectedCursor.clear();
        existing->second.complete = true;
        std::ranges::sort(existing->second.keys);
    }
}

Result<storage::ObjectListPage> MemorySyncLoop::WriteCountingBackend::listPage(
    std::string_view prefix, std::optional<std::string_view> cursor, std::size_t limit) const {
    // Preserve the backend's InvalidArgument result; a cached empty page must not turn a zero
    // limit into a successful non-progressing pagination loop.
    if (limit == 0 || !exclusive_ || listingCacheDisabled_) {
        return inner_.listPage(prefix, cursor, limit);
    }

    if (filesystemSnapshotEligible()) {
        if (const auto found = prefixListings_.find(prefix);
            found != prefixListings_.end() && found->second.complete) {
            try {
                return pageFromSnapshot(found->second, cursor, limit);
            } catch (...) {
                clearListingCaches();
            }
        }
        // Only the built-in filesystem traversal certifies completeness. A backend that
        // merely describes itself as filesystem may return an opaque, short, cursor-less
        // page; the ordinary cursor-gap checks below remain authoritative for those.
        // A prefix already declined as too large is not re-probed every sweep: the probe walks
        // most of the tree only to decline again. Removals under it clear the mark (it may fit).
        if (!cursor && typeid(inner_) == typeid(storage::FilesystemBackend) &&
            !prefixListings_.contains(prefix) && !declinedSnapshots_.contains(prefix) &&
            prefixListings_.size() < kMaxPrefixes) {
            const auto remainingKeys =
                maxRetainedKeys_ - std::min(retainedKeyCount_, maxRetainedKeys_);
            const auto remainingBytes =
                maxRetainedKeyBytes_ - std::min(retainedKeyBytes_, maxRetainedKeyBytes_);
            if (remainingKeys && remainingBytes) {
                auto snapshot =
                    static_cast<const storage::FilesystemBackend&>(inner_).listBoundedSnapshot(
                        prefix, remainingKeys, remainingBytes);
                if (!snapshot) {
                    return snapshot.error();
                }
                if (!snapshot.value()) {
                    // The whole prefix does not fit: page through bounded windows instead.
                    // Bounded like the other per-prefix caches; past the cap a prefix simply
                    // keeps ordinary paging.
                    if (declinedSnapshots_.size() < kMaxPrefixes) {
                        declinedSnapshots_.insert(std::string(prefix));
                    }
                } else {
                    declinedSnapshots_.erase(std::string(prefix));
                    try {
                        PrefixListing listing;
                        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                        listing.keys = std::move(*snapshot.value());
                        listing.complete = true;
                        if (testing_beforeCacheAllocation) {
                            testing_beforeCacheAllocation("prefix-insert");
                        }
                        auto [found, inserted] =
                            prefixListings_.emplace(std::string(prefix), std::move(listing));
                        if (inserted) {
                            accountKeys(found->second.keys);
                        }
                        return pageFromSnapshot(found->second, cursor, limit);
                    } catch (...) {
                        clearListingCaches();
                    }
                }
            }
        }
        // A prefix whose complete snapshot was declined as too large reads budget-sized
        // windows instead of walking the whole tree for every page.
        if (declinedSnapshots_.contains(prefix)) {
            try {
                return listPageThroughWindow(prefix, cursor, limit);
            } catch (...) {
                clearListingCaches();
                return inner_.listPage(prefix, cursor, limit);
            }
        }
        auto page = inner_.listPage(prefix, cursor, limit);
        if (page) {
            try {
                observeFilesystemPage(prefix, cursor, page.value());
            } catch (...) {
                clearListingCaches();
            }
        }
        return page;
    }

    std::string cacheKey(prefix);
    cacheKey.push_back('\0');
    if (cursor) {
        cacheKey.push_back('c');
        cacheKey.append(*cursor);
    }
    cacheKey.push_back('\0');
    cacheKey.append(std::to_string(limit));
    if (const auto found = pages_.find(cacheKey); found != pages_.end()) {
        try {
            if (testing_beforeCacheAllocation) {
                testing_beforeCacheAllocation("exact-page-copy");
            }
            return found->second;
        } catch (...) {
            clearListingCaches();
        }
    }
    auto page = inner_.listPage(prefix, cursor, limit);
    if (!page) {
        return page;
    }
    if (pages_.size() >= kMaxCachedPages) {
        clearExactPages();
    }
    if (canRetainKeys(page.value().keys)) {
        try {
            const auto [inserted, retained] = pages_.emplace(std::move(cacheKey), page.value());
            if (retained) {
                accountKeys(inserted->second.keys);
            }
        } catch (...) {
            clearListingCaches();
        }
    }
    return page;
}

namespace {

bool verifyRecordWithRuntimeTrust(const RuntimeTrustStore& trust,
                                  const std::shared_ptr<const WriterAuthenticator>& writerAuth,
                                  const std::string& corpusId, std::uint64_t corpusEpoch,
                                  const MemoryIndexRecord& record) noexcept {
    if (writerAuth && writerAuth->verify(record)) {
        return true;
    }
    if (record.schemaVersion != kAuthenticatedMemoryIndexSchemaVersion ||
        record.signingKeyId.empty() || record.signature.empty()) {
        return false;
    }
    const auto peer = trust.getPeer(record.origin);
    if (!peer) {
        return false;
    }
    WriterAuthConfig cfg;
    cfg.required = false;
    cfg.trustedKeys.push_back(TrustedWriterKey{
        .writerId = peer->nodeId,
        .keyId = record.signingKeyId,
        .publicKeyPem = peer->publicKeyPem,
        .revoked = false,
    });
    auto verifier = WriterAuthenticator::create(std::move(cfg), corpusId, corpusEpoch);
    return verifier.has_value() && verifier.value()->verify(record);
}

} // namespace

Result<void> MemorySyncLoop::publish(std::string_view logicalKey,
                                     std::span<const std::byte> content) {
    YAMS_ZONE_SCOPED_N("memory_sync.publish");
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot publish local memory records"};
    }
    if (auto valid = validateLogicalKey(logicalKey); !valid) {
        return valid.error();
    }
    if (content.size() > limits_.maxValueBytes || content.size() > limits_.maxCacheBytes) {
        return Error{ErrorCode::InvalidArgument,
                     "memory sync value exceeds configured resident limit"};
    }

    // Reconcile first so this node's version vector and logical clock resume from
    // the last known state. Preserves causal ordering across fresh loop instances
    // (e.g. a stateless CLI process publishing after a prior one).
    if (auto reconciled = reconcileBeforeWrite(); !reconciled) {
        return reconciled.error();
    }
    if (writerQuarantined(nodeId_)) {
        return Error{ErrorCode::InvalidState, "quarantined writer cannot publish"};
    }
    if (auto committed = requireLocalHistoryCommitment(); !committed) {
        return committed.error();
    }

    const std::string hash = hashContent(content);
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    const auto existingBlob = backend_->exists(blobKey(hash));
    if (!existingBlob) {
        return existingBlob.error();
    }
    if (!existingBlob.value()) {
        if (auto r = backend_->store(blobKey(hash), content); !r) {
            return r.error();
        }
    }
    if (nodeId_.empty() || nodeId_ == "default" || corpusId_.empty() || corpusEpoch_ == 0) {
        return Error{ErrorCode::InvalidArgument, "memory sync identity is not configured"};
    }
    if (!version_.increment(nodeId_)) {
        return Error{ErrorCode::InvalidState, "memory sync writer counter exhausted"};
    }
    ++logicalClock_;

    MemoryIndexRecord record;
    record.entryHash = hash;
    record.ts.physicalMs = nowMs();
    record.ts.logical = logicalClock_;
    record.origin = nodeId_;
    record.vv = version_;
    record.corpusId = corpusId_;
    record.corpusEpoch = corpusEpoch_;
    record.operationId = makeOperationId(nodeId_, version_.get(nodeId_));
    record.logicalKey = logicalKey;
    record.recordKind = std::string(kMemoryValueRecordKind);
    if (writerAuth_) {
        if (auto signedRecord = writerAuth_->sign(record); !signedRecord) {
            return signedRecord.error();
        }
    }

    const auto recordBytes = serialize(record);
    const std::string recordHash = hashContent(recordBytes);
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    if (auto r = backend_->store(indexKey(logicalKey, recordHash), recordBytes); !r) {
        return r.error();
    }
    if (auto committed = commitRecordHistory(record, recordHash); !committed) {
        return committed.error();
    }
    if (committedStore_) {
        if (auto selected = committedStore_->select(record); !selected) {
            return selected.error();
        }
        cacheWinner(logicalKey, record, content);
        // Only our own contiguous, committed writer can bypass a new security sweep.
        // Arbitrary direct ingress still invalidates reconciliation below.
        completeScan_ = CompleteScanStamp{countedBackend_->writes(), durableQuarantineGeneration_};
    }
    return {};
}

Result<void> MemorySyncLoop::erase(std::string_view logicalKey, std::string tombstonePayload) {
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    if (auto staged = stageErase(logicalKey, tombstonePayload, true); !staged) {
        return staged.error();
    }
    return publishStagedErase(logicalKey);
}

Result<bool> MemorySyncLoop::eraseIfCurrent(std::string_view logicalKey,
                                            const MemoryIndexRecord& expected,
                                            std::string tombstonePayload) {
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    if (auto valid = validateLogicalKey(logicalKey); !valid) {
        return valid.error();
    }
    if (tombstonePayload.size() > limits_.maxEnvelopeBytes ||
        !expected.hasValidIdentity(corpusId_, corpusEpoch_, logicalKey)) {
        return Error{ErrorCode::InvalidArgument, "invalid conditional erase identity or payload"};
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    if (expected.isTombstone() || expected.origin != nodeId_) {
        return false;
    }
    if (auto valid = validatePinnedPayloadRead(expected); !valid) {
        return valid.error();
    }
    const auto matches = [&]() -> Result<bool> {
        auto current = committedWinner(logicalKey);
        if (!current) {
            if (current.error().code == ErrorCode::NotFound) {
                return false;
            }
            return current.error();
        }
        return current.value() == expected;
    };
    auto current = matches();
    if (!current || !current.value()) {
        return current;
    }
    // The ordinary pre-write security/history gate is still required. The exclusive
    // native backend reuses its complete stamp; no per-value capture/snapshot is made.
    if (auto reconciled = reconcileBeforeWrite(); !reconciled) {
        return reconciled.error();
    }
    if (auto valid = validatePinnedPayloadRead(expected); !valid) {
        return valid.error();
    }
    current = matches();
    if (!current || !current.value()) {
        return current;
    }
    auto retained = loadEraseIntent(logicalKey);
    if (!retained) {
        return retained.error();
    }
    if (retained.value()) {
        return Error{ErrorCode::InvalidState, "conditional erase conflicts with retained intent"};
    }
    auto intents = loadEraseIntents();
    if (!intents) {
        return intents.error();
    }
    if (intents.value().size() >= limits_.maxMergedKeys) {
        return Error{ErrorCode::ResourceExhausted, "durable erase outbox limit reached"};
    }
    EraseIntentState intent;
    intent.logicalKey = logicalKey;
    intent.tombstonePayload = std::move(tombstonePayload);
    intent.readinessProbe = EraseReadinessProbe::Explicit;
    if (auto prepared = prepareEraseIntent(intent); !prepared) {
        return prepared.error();
    }
    // Preparation is the conditional deletion's linearization point. Retain the exact
    // durable envelope on failure, as for ordinary erases; never reuse its counter.
    if (auto committed = commitPreparedErase(intent); !committed) {
        return committed.error();
    }
    return true;
}

Result<void> MemorySyncLoop::stageErase(std::string_view logicalKey, std::string tombstonePayload,
                                        bool ready, EraseReadinessProbe readinessProbe) {
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    if (auto valid = validateLogicalKey(logicalKey); !valid) {
        return valid.error();
    }
    if (tombstonePayload.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidArgument,
                     "memory sync tombstone payload exceeds envelope limit"};
    }
    if (nodeId_.empty() || nodeId_ == "default" || corpusId_.empty() || corpusEpoch_ == 0) {
        return Error{ErrorCode::InvalidArgument, "memory sync identity is not configured"};
    }
    auto existing = loadEraseIntent(logicalKey);
    if (!existing) {
        return existing.error();
    }
    EraseIntentState intent;
    if (existing.value()) {
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        if (existing.value()->tombstonePayload != tombstonePayload ||
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            existing.value()->readinessProbe != readinessProbe) {
            return Error{ErrorCode::InvalidState,
                         "staged erase payload conflicts with retained intent"};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        intent = std::move(*existing.value());
        if (!ready || intent.ready) {
            return {};
        }
    } else {
        auto allIntents = loadEraseIntents();
        if (!allIntents) {
            return allIntents.error();
        }
        if (allIntents.value().size() >= limits_.maxMergedKeys) {
            return Error{ErrorCode::ResourceExhausted, "durable erase outbox limit reached"};
        }
        intent.logicalKey = logicalKey;
        intent.tombstonePayload = std::move(tombstonePayload);
        intent.readinessProbe = readinessProbe;
        if (!ready) {
            if (writerAuth_) {
                if (auto reconciled = reconcileBeforeWrite(); !reconciled) {
                    return reconciled.error();
                }
                auto authorization = prepareEraseRecord(
                    intent.logicalKey,
                    eraseAuthorizationPayload(intent.tombstonePayload, readinessProbe));
                if (!authorization) {
                    return authorization.error();
                }
                intent.authorization = std::move(authorization.value());
            }
            return storeEraseIntent(intent);
        }
    }
    if (auto reconciled = reconcileBeforeWrite(); !reconciled) {
        return reconciled.error();
    }
    return prepareEraseIntent(intent);
}

Result<void> MemorySyncLoop::prepareEraseIntent(EraseIntentState& intent) {
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    if (writerAuth_ && !intent.authorization) {
        auto authorization =
            prepareEraseRecord(intent.logicalKey, eraseAuthorizationPayload(intent.tombstonePayload,
                                                                            intent.readinessProbe));
        if (!authorization) {
            return authorization.error();
        }
        intent.authorization = std::move(authorization.value());
    }
    auto prepared = prepareEraseRecord(intent.logicalKey, intent.tombstonePayload);
    if (!prepared) {
        return prepared.error();
    }
    intent.ready = true;
    intent.record = std::move(prepared.value());
    intent.recordHash = hashContent(serialize(*intent.record));
    auto commitment = preparedEraseCommitment(*intent.record, intent.recordHash);
    if (!commitment) {
        return commitment.error();
    }
    intent.preparedCommitment = std::move(commitment.value());
    return storeEraseIntent(intent);
}

Result<void> MemorySyncLoop::stageErases(std::span<const EraseStageRequest> requests) {
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    if (requests.empty()) {
        return {};
    }
    auto existing = loadEraseIntents();
    if (!existing) {
        return existing.error();
    }

    std::set<std::string> existingKeys;
    for (const auto& intent : existing.value()) {
        existingKeys.insert(intent.logicalKey);
    }
    std::set<std::string> requestedKeys;
    std::size_t newIntentCount = 0;
    for (const auto& request : requests) {
        if (auto valid = validateLogicalKey(request.logicalKey); !valid) {
            return valid.error();
        }
        if (request.tombstonePayload.size() > limits_.maxEnvelopeBytes) {
            return Error{ErrorCode::InvalidArgument,
                         "memory sync tombstone payload exceeds envelope limit"};
        }
        if (!requestedKeys.insert(request.logicalKey).second) {
            return Error{ErrorCode::InvalidArgument,
                         "erase staging batch contains a duplicate logical key"};
        }
        const auto retained = std::ranges::find_if(existing.value(), [&](const auto& intent) {
            return intent.logicalKey == request.logicalKey;
        });
        if (retained != existing.value().end() &&
            (retained->tombstonePayload != request.tombstonePayload ||
             retained->readinessProbe != request.readinessProbe)) {
            return Error{ErrorCode::InvalidState,
                         "staged erase payload conflicts with retained intent"};
        }
        newIntentCount += existingKeys.contains(request.logicalKey) ? 0U : 1U;
    }
    if (existing.value().size() > limits_.maxMergedKeys ||
        newIntentCount > limits_.maxMergedKeys - existing.value().size()) {
        return Error{ErrorCode::ResourceExhausted,
                     "erase staging batch exceeds the durable outbox limit"};
    }

    std::vector<std::string> newlyStored;
    newlyStored.reserve(newIntentCount);
    for (const auto& request : requests) {
        auto staged =
            stageErase(request.logicalKey, request.tombstonePayload, false, request.readinessProbe);
        if (!staged) {
            std::string rollbackFailure;
            for (auto key = newlyStored.rbegin(); key != newlyStored.rend(); ++key) {
                if (auto cancelled = cancelStagedErase(*key); !cancelled) {
                    rollbackFailure += rollbackFailure.empty() ? "" : "; ";
                    rollbackFailure += *key + ": " + cancelled.error().message;
                }
            }
            if (!rollbackFailure.empty()) {
                return Error{staged.error().code,
                             staged.error().message +
                                 "; batch rollback failed: " + rollbackFailure};
            }
            return staged.error();
        }
        if (!existingKeys.contains(request.logicalKey)) {
            newlyStored.push_back(request.logicalKey);
        }
    }
    return {};
}

Result<std::vector<PendingEraseIntent>> MemorySyncLoop::pendingErases() {
    auto loaded = loadEraseIntents();
    if (!loaded) {
        return loaded.error();
    }
    std::vector<PendingEraseIntent> pending;
    pending.reserve(loaded.value().size());
    for (const auto& intent : loaded.value()) {
        pending.push_back(PendingEraseIntent{
            .logicalKey = intent.logicalKey,
            .tombstonePayload = intent.tombstonePayload,
            .readinessProbe = intent.readinessProbe,
            .ready = intent.ready,
            .prepared = intent.record.has_value(),
            .preparedCounter = intent.record ? intent.record->vv.get(nodeId_) : 0});
    }
    return pending;
}

Result<void> MemorySyncLoop::publishStagedErase(std::string_view logicalKey,
                                                EraseReadyValidator validator) {
    YAMS_ZONE_SCOPED_N("memory_sync.publish_erase");
    if (!RuntimeTrustStore::canLocalPublish(localRole_)) {
        return Error{ErrorCode::Unauthorized, "reader role cannot mutate local memory records"};
    }
    auto loaded = loadEraseIntent(logicalKey);
    if (!loaded) {
        return loaded.error();
    }
    if (!loaded.value()) {
        return Error{ErrorCode::NotFound, "staged erase intent is missing"};
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    auto intent = std::move(*loaded.value());
    bool readinessValidated = false;
    if (!intent.ready && validator) {
        auto allowed = validator();
        if (!allowed) {
            return allowed.error();
        }
        if (!allowed.value()) {
            return backend_->remove(eraseOutboxKey(logicalKey));
        }
        readinessValidated = true;
    }
    if (!intent.ready) {
        if (auto reconciled = reconcileBeforeWrite(true); !reconciled) {
            return reconciled.error();
        }
        auto allIntents = loadEraseIntents();
        if (!allIntents) {
            return allIntents.error();
        }
        const bool earlierPrepared =
            std::ranges::any_of(allIntents.value(), [&](const EraseIntentState& candidate) {
                return candidate.logicalKey != intent.logicalKey && candidate.ready &&
                       candidate.record.has_value();
            });
        if (earlierPrepared) {
            return Error{ErrorCode::InvalidState,
                         "an earlier prepared deletion must commit or cancel first"};
        }
        if (writerAuth_ && !intent.authorization) {
            return Error{ErrorCode::Unauthorized,
                         "erase intent lost its signed readiness authorization"};
        }
        auto prepared = prepareEraseRecord(intent.logicalKey, intent.tombstonePayload);
        if (!prepared) {
            return prepared.error();
        }
        intent.ready = true;
        intent.record = std::move(prepared.value());
        intent.recordHash = hashContent(serialize(*intent.record));
        auto commitment = preparedEraseCommitment(*intent.record, intent.recordHash);
        if (!commitment) {
            return commitment.error();
        }
        intent.preparedCommitment = std::move(commitment.value());
        if (auto stored = storeEraseIntent(intent); !stored) {
            return stored.error();
        }
    } else if (auto reconciled = reconcileBeforeWrite(true); !reconciled) {
        return reconciled.error();
    }
    auto retained = loadEraseIntent(logicalKey);
    if (!retained) {
        return retained.error();
    }
    if (!retained.value()) {
        return {};
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    intent = std::move(*retained.value());
    const auto durable = historyCommitments_.find(nodeId_);
    const bool pointOfNoReturn =
        durable != historyCommitments_.end() && durable->second == intent.preparedCommitment;
    if (validator && !pointOfNoReturn && !readinessValidated) {
        auto allowed = validator();
        if (!allowed) {
            return allowed.error();
        }
        if (!allowed.value()) {
            return Error{ErrorCode::ResourceBusy,
                         "prepared erase must commit before its counter can be reused"};
        }
    }
    return commitPreparedErase(intent);
}

Result<void> MemorySyncLoop::cancelStagedErase(std::string_view logicalKey) {
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    auto intent = loadEraseIntent(logicalKey);
    if (!intent) {
        return intent.error();
    }
    if (!intent.value()) {
        return {};
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    if (intent.value()->ready && !intent.value()->record) {
        return Error{ErrorCode::InvalidState, "ready erase intent lacks prepared envelope"};
    }
    const auto durable = historyCommitments_.find(nodeId_);
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    if (intent.value()->record && durable != historyCommitments_.end() &&
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        durable->second == intent.value()->preparedCommitment) {
        // The full-history frontier already includes this exact operation. Cancellation is no
        // longer safe; finish its idempotent index publication instead.
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        return commitPreparedErase(*intent.value());
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    if (intent.value()->record) {
        return Error{ErrorCode::ResourceBusy,
                     "prepared erase must commit before it can be removed"};
    }
    return backend_->remove(eraseOutboxKey(logicalKey));
}

Result<std::size_t> MemorySyncLoop::replayReadyErases() {
    auto before = loadEraseIntents();
    if (!before) {
        return before.error();
    }
    const auto ready = std::ranges::count_if(before.value(), [](const EraseIntentState& intent) {
        return intent.ready && intent.readinessProbe == EraseReadinessProbe::Explicit;
    });
    if (ready == 0) {
        return std::size_t{0};
    }
    if (auto replayed = reconcileBeforeWrite(true); !replayed) {
        return replayed.error();
    }
    return static_cast<std::size_t>(ready);
}

bool MemorySyncLoop::verifiedEnvelope(const std::string& envelopeHash,
                                      const MemoryIndexRecord& record) {
    if (verifiedEnvelopes_.find(envelopeHash) != verifiedEnvelopes_.end()) {
        return true;
    }
    ++fixedLayoutVerifyAttempts_; // counts real verifications, not lookups
    const bool verified =
        (writerAuth_ && writerAuth_->verify(record)) ||
        (runtimeTrust_ && verifyRecordWithRuntimeTrust(*runtimeTrust_, writerAuth_, corpusId_,
                                                       corpusEpoch_, record));
    if (!verified) {
        return false;
    }
    try {
        if (verifiedEnvelopes_.size() >= limits_.maxVerifiedEnvelopes) {
            // Bounded residency: drop the whole set rather than evict selectively. A miss
            // costs one verification, never an acceptance.
            verifiedEnvelopes_.clear();
        }
        verifiedEnvelopes_.insert(envelopeHash);
    } catch (...) {
        verifiedEnvelopes_.clear();
    }
    return true;
}

Result<std::map<std::string, MemoryIndexRecord>> MemorySyncLoop::sync() {
    lastSyncReusedCompleteScan_ = false;
    scanBudgetGrew_ = false;
    if (control_.isCancelled && control_.isCancelled()) {
        discardSweep();
        return Error{ErrorCode::OperationCancelled, "memory sync reconciliation cancelled"};
    }
    if (sweepDegraded_ && std::chrono::steady_clock::now() < nextSweepAttempt_) {
        return Error{sweepDegradedCode_, sweepDegradedReason_};
    }
    auto result = syncImpl();
    if (!result) {
        // Only a bound that the store itself cannot satisfy is remembered. Governed
        // backpressure, cancellation, listing errors and throwing pages are transient
        // and must retry freely, so they are excluded even though a governor denial
        // also reports ResourceExhausted.
        if (result.error().code == ErrorCode::ResourceExhausted && sweepBoundExhausted_) {
            // A store that outgrew the scan budget is not stuck: retry with a larger one.
            if (scanBudgetExhausted_ && growScanBudget()) {
                scanBudgetGrew_ = true;
                return result;
            }
            noteSweepFailure(result.error().code, result.error().message);
        }
        return result;
    }
    if (scanCursor_.empty()) {
        clearSweepDegraded();
    }
    return result;
}

void MemorySyncLoop::noteSweepFailure(ErrorCode code, std::string_view reason) {
    sweepDegraded_ = true;
    sweepDegradedCode_ = code;
    sweepDegradedReason_.assign(reason);
    ++sweepDegradedAttempts_;
    // One free retry: a single exhaustion may reflect a store that is about to fit
    // (an erase or quarantine that lands between attempts), so latching on the first
    // failure would turn a recoverable condition into a stuck one. From the second
    // consecutive failure the loop is demonstrably not converging.
    if (sweepDegradedAttempts_ < 2) {
        nextSweepAttempt_ = {};
        return;
    }
    // Bounded exponential backoff: one attempt per window instead of one per caller.
    const auto shift = std::min<std::size_t>(sweepDegradedAttempts_ - 2, 7);
    const auto delay = std::min<std::chrono::seconds>(kSweepBackoffBase * (std::size_t{1} << shift),
                                                      kSweepBackoffCap);
    nextSweepAttempt_ = std::chrono::steady_clock::now() + delay;
}

void MemorySyncLoop::clearSweepDegraded() noexcept {
    sweepDegraded_ = false;
    sweepDegradedReason_.clear();
    sweepDegradedAttempts_ = 0;
    nextSweepAttempt_ = {};
}

void MemorySyncLoop::discardSweep() noexcept {
    scanCursor_.clear();
    std::vector<ScanCandidate>{}.swap(scanCandidates_);
    sweepStore_.reset();
    scanBytes_ = 0;
    operations_.clear();
    vectorIdentities_.clear();
    forkedOperations_.clear();
    completeScan_.reset();
}

Result<std::shared_ptr<MemorySyncLoop::AdapterIndex>>
MemorySyncLoop::createAdapterIndex(const std::filesystem::path& directory, std::size_t maxBytes,
                                   std::size_t maxRowBytes,
                                   const std::function<Result<void>()>& cooperate) {
    if (maxBytes == 0 || maxRowBytes == 0) {
        return Error{ErrorCode::ResourceExhausted, "adapter workspace budget is zero"};
    }
    try {
        auto root = directory;
        if (root.empty()) {
            // Non-filesystem backends have no corpus-local scratch path. Keep their existing
            // shared-store limits, but never substitute a corpus-sized in-memory map here.
            // Their explicit temporary workspace has the same file/cache/lease bounds.
            auto name = std::string{"yams-memory-sync-adapters"};
#ifndef _WIN32
            name += "-" + std::to_string(::geteuid());
#endif
            root = std::filesystem::temp_directory_path() / name;
        }
        auto store = SweepStore::create(root, maxBytes, {}, 1, maxRowBytes, cooperate,
                                        /*openTransaction=*/false);
        if (!store) {
            return store.error();
        }
        return std::static_pointer_cast<AdapterIndex>(store.value());
    } catch (const std::exception& error) {
        return Error{ErrorCode::IOError,
                     "cannot create adapter workspace: " + std::string(error.what())};
    }
}
#ifdef YAMS_TESTING
void MemorySyncLoop::testingSetScratchAllocationObserver(std::function<void()> observer) {
    detail::SweepFile::testingSetAllocationObserver(std::move(observer));
}
#endif

Result<std::shared_ptr<MemorySyncLoop::SweepStore>> MemorySyncLoop::makeSweepStore() {
    auto verifier = [auth = writerAuth_, trustHolder = runtimeTrustHolder_, corpus = corpusId_,
                     epoch = corpusEpoch_](const MemoryIndexRecord& record) {
        if (!record.hasValidIdentity(corpus, epoch, record.logicalKey)) {
            return false;
        }
        std::shared_ptr<RuntimeTrustStore> trust;
        if (trustHolder) {
            std::lock_guard<std::mutex> lock(trustHolder->mutex);
            trust = trustHolder->store;
        }
        const bool signedRecord = record.schemaVersion == kAuthenticatedMemoryIndexSchemaVersion;
        if (!(signedRecord || (auth && auth->required()) || trust != nullptr)) {
            return true;
        }
        return (auth && auth->verify(record)) ||
               (trust && verifyRecordWithRuntimeTrust(*trust, auth, corpus, epoch, record));
    };
    const auto rowBytes = std::max<std::size_t>(
        4096,
        std::min<std::size_t>(limits_.maxEnvelopeBytes, std::numeric_limits<int>::max() / 4) * 4);
    auto store = SweepStore::create(sweepDirectory_, scanBudget_, std::move(verifier),
                                    limits_.maxIndexObjectsPerSync, rowBytes,
                                    [this] { return beforeRemoteWork(); });
    if (store) {
        store.value()->setLocalOrigin(nodeId_);
    }
    return store;
}

Result<void> MemorySyncLoop::ensureCommittedStore() {
    if (committedStore_ || sweepDirectory_.empty()) {
        return {};
    }
    if (limits_.maxMergedKeys == 0) {
        return Error{ErrorCode::ResourceExhausted, "exclusive winner working set has no key slots"};
    }
    auto store = makeSweepStore();
    if (!store) {
        return store.error();
    }
    for (const auto& [key, record] : merged_) {
        (void)key;
        if (!writerQuarantined(record.origin)) {
            if (auto selected = store.value()->select(record); !selected) {
                return selected.error();
            }
        }
    }
    if (auto sealed = store.value()->seal(); !sealed) {
        return sealed.error();
    }
    committedStore_ = std::move(store.value());
    return {};
}

Result<std::map<std::string, MemoryIndexRecord>> MemorySyncLoop::syncImpl() {
    YAMS_ZONE_SCOPED_N("memory_sync.sync");
    sweepBoundExhausted_ = false;
    scanBudgetExhausted_ = false;
    // Any failed/throwing page restarts the entire security decision. Keeping a cursor
    // with half-observed identities could miss forks or double-charge a retried page.
    const auto resetScan = [&]() noexcept { discardSweep(); };
    struct ScanGuard {
        const decltype(resetScan)& reset;
        bool keep{false};
        ~ScanGuard() {
            if (!keep) {
                reset();
            }
        }
    } guard{resetScan};
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (auto recovered = recoverColdBootstrap(); !recovered) {
        return recovered.error();
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    // An exclusive backend changes only through this loop, so the last complete scan is
    // still the store's merge until the loop writes again or a writer is quarantined.
    if (control_.exclusiveBackend && countedBackend_->completeScanReuseEligible() &&
        scanCursor_.empty() && completeScan_ &&
        (!committedStore_ || !committedStore_->needsCompaction()) &&
        completeScan_->writes == countedBackend_->writes() &&
        completeScan_->quarantineGeneration == durableQuarantineGeneration_) {
        guard.keep = true;
        lastSyncReusedCompleteScan_ = true;
        return merged_;
    }
    if (!sweepDirectory_.empty() && scanCursor_.empty()) {
        auto workspace = makeSweepStore();
        if (!workspace) {
            sweepBoundExhausted_ = workspace.error().code == ErrorCode::ResourceExhausted;
            return workspace.error();
        }
        sweepStore_ = std::move(workspace.value());
    }
    auto listed = backend_->listPage(
        "index/", scanCursor_.empty() ? std::nullopt : std::optional<std::string_view>{scanCursor_},
        limits_.maxIndexObjectsPerSync);
    ++sweepAttempts_;
    if (!listed) {
        return listed.error();
    }

    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    quarantined_.clear();

    auto page = std::move(listed.value());
    auto keys = std::move(page.keys);
    if (scanCursor_.empty()) {
        operations_.clear();
        vectorIdentities_.clear();
        forkedOperations_.clear();
        scanCandidates_.clear();
        scanBytes_ = 0;
    }
    std::ranges::sort(keys);

    for (auto keyIt = keys.begin(); keyIt != keys.end(); ++keyIt) {
        const auto& key = *keyIt;
        const std::string logicalKey = logicalKeyFromIndexKey(key);
        const std::string expectedRecordHash = recordHashFromIndexKey(key);
        if (logicalKey.empty() || !isSha256Digest(expectedRecordHash)) {
            quarantine(key, "invalid index key shape");
            continue;
        }
        std::string candidateRecordHash = expectedRecordHash;
        std::size_t envelopeBytes = 0;
        Result<MemoryIndexRecord> record = Error{ErrorCode::NotFound, "unloaded"};

        // Skip backend_->retrieve(key) only on an exclusive backend where no external
        // writer can overwrite or corrupt key between sweeps, and this loop already
        // completed a sweep that verified expectedRecordHash.
        bool cacheHit = false;
        if (control_.exclusiveBackend && completeScan_.has_value() &&
            verifiedEnvelopes_.contains(expectedRecordHash)) {
            if (auto cached = lookupCachedEnvelope(expectedRecordHash);
                cached && cached->envelopeBytes <= limits_.maxEnvelopeBytes &&
                cached->record.schemaVersion >= kMemoryIndexSchemaVersion) {
                record = std::move(cached->record);
                envelopeBytes = cached->envelopeBytes;
                cacheHit = true;
            }
        }

        if (!cacheHit) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            auto fetched = backend_->retrieve(key);
            if (!fetched) {
                quarantine(key, fetched.error().message);
                continue;
            }
            if (fetched.value().size() > limits_.maxEnvelopeBytes) {
                quarantine(key, "index envelope exceeds configured size limit");
                continue;
            }
            const auto envelopeHash = hashContent(fetched.value());
            if (envelopeHash != expectedRecordHash) {
                quarantine(key, "index envelope digest mismatch");
                continue;
            }
            record = deserialize(fetched.value());
            if (!record) {
                quarantine(key, record.error().message);
                continue;
            }
            const bool authenticationRequired = writerAuth_ && writerAuth_->required();
            if (authenticationRequired &&
                record.value().schemaVersion != kAuthenticatedMemoryIndexSchemaVersion) {
                legacyUnauthenticatedHistory_ = true;
            }
            envelopeBytes = fetched.value().size();
            if (record.value().schemaVersion < kMemoryIndexSchemaVersion) {
                if (!allowLegacyUnbound_ || (writerAuth_ && writerAuth_->required())) {
                    quarantine(key, "legacy envelope lacks authenticated corpus binding");
                    continue;
                }
                if (record.value().origin.empty() ||
                    record.value().vv.get(record.value().origin) == 0) {
                    quarantine(key, "legacy envelope has invalid causal origin");
                    continue;
                }
                record.value().schemaVersion = kMemoryIndexSchemaVersion;
                record.value().corpusId = corpusId_;
                record.value().corpusEpoch = corpusEpoch_;
                record.value().logicalKey = logicalKey;
                record.value().recordKind = std::string(kMemoryValueRecordKind);
                record.value().operationId = makeOperationId(
                    record.value().origin, record.value().vv.get(record.value().origin));
                const auto upgradedBytes = serialize(record.value());
                envelopeBytes = std::max(envelopeBytes, upgradedBytes.size());
                candidateRecordHash = hashContent(upgradedBytes);
                const auto upgradedKey = indexKey(logicalKey, candidateRecordHash);
                const auto upgradedExists = backend_->exists(upgradedKey);
                if (!upgradedExists) {
                    quarantine(key, upgradedExists.error().message);
                    continue;
                }
                if (!upgradedExists.value()) {
                    if (auto upgraded = backend_->store(upgradedKey, upgradedBytes); !upgraded) {
                        quarantine(key, upgraded.error().message);
                        continue;
                    }
                }
            }
            if (!record.value().hasValidCausalIdentity(corpusId_, corpusEpoch_)) {
                quarantine(key,
                           "record identity does not match configured corpus or causal origin");
                continue;
            }
            if (runtimeTrust_) {
                const auto trustDecision = runtimeTrust_->authorizeRecord(
                    record.value().origin, record.value().vv.get(record.value().origin));
                if (trustDecision == TrustDecision::ReaderWriteRejected) {
                    continue;
                }
                if (trustDecision == TrustDecision::Revoked) {
                    quarantine(key, "writer is revoked after counter");
                    continue;
                }
                if (trustDecision == TrustDecision::Unauthorized &&
                    !(writerAuth_ && writerAuth_->verify(record.value()))) {
                    quarantine(key, "writer is not authorized");
                    continue;
                }
            }
            const bool authenticatedSchema =
                record.value().schemaVersion == kAuthenticatedMemoryIndexSchemaVersion;
            if ((authenticatedSchema || authenticationRequired || runtimeTrust_ != nullptr) &&
                !verifiedEnvelope(envelopeHash, record.value())) {
                recordAuthFailure();
                quarantine(key, "writer authentication failed");
                continue;
            }
            // Memoize verified non-legacy envelopes so subsequent sync cycles skip retrieve().
            if (candidateRecordHash == expectedRecordHash &&
                record.value().schemaVersion >= kMemoryIndexSchemaVersion) {
                if (!authenticatedSchema && !authenticationRequired && runtimeTrust_ == nullptr &&
                    limits_.maxVerifiedEnvelopes > 0) {
                    try {
                        if (verifiedEnvelopes_.size() >= limits_.maxVerifiedEnvelopes) {
                            verifiedEnvelopes_.clear();
                        }
                        verifiedEnvelopes_.insert(expectedRecordHash);
                    } catch (...) {
                        verifiedEnvelopes_.clear();
                    }
                }
                if (verifiedEnvelopes_.contains(expectedRecordHash)) {
                    storeCachedEnvelope(expectedRecordHash, record.value(), envelopeBytes);
                }
            }
        } else {
            if (!record.value().hasValidCausalIdentity(corpusId_, corpusEpoch_)) {
                quarantine(key,
                           "record identity does not match configured corpus or causal origin");
                continue;
            }
            if (runtimeTrust_) {
                const auto trustDecision = runtimeTrust_->authorizeRecord(
                    record.value().origin, record.value().vv.get(record.value().origin));
                if (trustDecision == TrustDecision::ReaderWriteRejected) {
                    continue;
                }
                if (trustDecision == TrustDecision::Revoked) {
                    quarantine(key, "writer is revoked after counter");
                    continue;
                }
                if (trustDecision == TrustDecision::Unauthorized &&
                    !(writerAuth_ && writerAuth_->verify(record.value()))) {
                    quarantine(key, "writer is not authorized");
                    continue;
                }
            }
        }

        // Charge every causally valid observation BEFORE retaining identities, including
        // misplaced envelopes which will not become candidates. Otherwise oversized index
        // keys could fill operations_ without ever being charged to the sweep budget.
        const auto remaining = scanBudget_ - std::min(scanBytes_, scanBudget_);
        if (key.size() > remaining || envelopeBytes > remaining - key.size() ||
            (!sweepStore_ && scanCandidates_.size() >= limits_.maxTrackedIdentities)) {
            sweepBoundExhausted_ = true;
            scanBudgetExhausted_ = sweepStore_ != nullptr;
            return Error{ErrorCode::ResourceExhausted,
                         "memory sync complete-sweep candidate budget exhausted"};
        }
        scanBytes_ += key.size() + envelopeBytes;

        if (sweepStore_) {
            const bool validIdentity =
                record.value().hasValidIdentity(corpusId_, corpusEpoch_, logicalKey);
            if (auto observed = sweepStore_->observe(record.value(), candidateRecordHash,
                                                     logicalKey, validIdentity);
                !observed) {
                sweepBoundExhausted_ = observed.error().code == ErrorCode::ResourceExhausted;
                scanBudgetExhausted_ = SweepStore::isWorkspaceFull(observed.error());
                return observed.error();
            }
            if (!validIdentity) {
                quarantine(key, "record logical identity does not match its index key");
                continue;
            }
            if (auto appended = sweepStore_->append(
                    ScanCandidate{key, logicalKey, candidateRecordHash, std::move(record.value())});
                !appended) {
                sweepBoundExhausted_ = appended.error().code == ErrorCode::ResourceExhausted;
                scanBudgetExhausted_ = SweepStore::isWorkspaceFull(appended.error());
                return appended.error();
            }
            continue;
        }

        // Operation IDs are writer-global within a corpus epoch. Observe them
        // before validating the index logical key so a copied envelope cannot
        // leave the correctly placed sibling accepted as a valid operation.
        if (!operations_.contains(record.value().operationId) &&
            operations_.size() >= limits_.maxTrackedIdentities) {
            sweepBoundExhausted_ = true;
            return Error{ErrorCode::ResourceExhausted,
                         "memory sync complete-sweep operation identity limit reached"};
        }
        const auto [operation, inserted] = operations_.emplace(
            record.value().operationId, std::pair{candidateRecordHash, logicalKey});
        if (!inserted && operation->second != std::pair{candidateRecordHash, logicalKey}) {
            forkedOperations_.insert(record.value().operationId);
        }

        if (!record.value().hasValidIdentity(corpusId_, corpusEpoch_, logicalKey)) {
            quarantine(key, "record logical identity does not match its index key");
            continue;
        }
        const std::string vectorIdentity = nlohmann::json(record.value().vv).dump();
        if (!vectorIdentities_.contains(vectorIdentity) &&
            vectorIdentities_.size() >= limits_.maxTrackedIdentities) {
            sweepBoundExhausted_ = true;
            return Error{ErrorCode::ResourceExhausted,
                         "memory sync complete-sweep vector identity limit reached"};
        }
        const auto [vector, vectorInserted] = vectorIdentities_.emplace(
            vectorIdentity, std::pair{candidateRecordHash, record.value().operationId});
        if (!vectorInserted && vector->second.first != candidateRecordHash) {
            forkedOperations_.insert(vector->second.second);
            forkedOperations_.insert(record.value().operationId);
        }
        scanCandidates_.push_back(
            ScanCandidate{key, logicalKey, candidateRecordHash, std::move(record.value())});
    }

    // Cancellation may arrive during the last fetch/verification, or on an empty page.
    // Observe it before entering durable history finalization, never after it as rollback.
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    scanCursor_ = page.nextCursor.value_or(std::string{});
    if (!scanCursor_.empty()) {
        // A bounded page is not a complete security decision. Keep the last committed
        // snapshot visible until the sweep has observed every operation/fork identity.
        guard.keep = true;
        return merged_;
    }

    auto candidates = std::move(scanCandidates_);
    scanCandidates_.clear();
    scanBytes_ = 0;
    const auto visitCandidates = [&](const auto& visitor) -> Result<void> {
        if (sweepStore_) {
            return sweepStore_->visit(visitor);
        }
        for (const auto& candidate : candidates) {
            if (auto result =
                    visitor(candidate, forkedOperations_.contains(candidate.record.operationId));
                !result) {
                return result.error();
            }
        }
        return {};
    };
    if (auto captured = visitCandidates([&](const ScanCandidate& candidate, bool) -> Result<void> {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            if (writerQuarantined(candidate.record.origin)) {
                return captureQuarantineInvalidation(candidate.logicalKey, candidate.record);
            }
            return {};
        });
        !captured) {
        return captured.error();
    }
    if (sweepStore_) {
        // Fork decisions are complete before this pass starts. The scratch index orders
        // all writer counters globally, including across chunks and causal gaps.
        std::vector<ScanCandidate> chunk;
        const auto flush = [&]() -> Result<void> {
            auto result = commitScannedHistory(chunk);
            chunk.clear();
            forkedOperations_.clear();
            return result;
        };
        if (auto committed =
                visitCandidates([&](const ScanCandidate& candidate, bool forked) -> Result<void> {
                    if (auto ready = beforeRemoteWork(); !ready) {
                        return ready.error();
                    }
                    if (forked) {
                        forkedOperations_.insert(candidate.record.operationId);
                    }
                    chunk.push_back(candidate);
                    return chunk.size() >= 256 ? flush() : Result<void>{};
                });
            !committed) {
            return committed.error();
        }
        if (auto committed = flush(); !committed) {
            return committed.error();
        }
    } else if (auto committed = commitScannedHistory(candidates); !committed) {
        return committed.error();
    }
    if (sweepStore_) {
        if (auto finalized = finalizeExclusiveSweep(); !finalized) {
            sweepBoundExhausted_ = finalized.error().code == ErrorCode::ResourceExhausted;
            // Winner selection and sealing write to the same budget-sized workspace.
            scanBudgetExhausted_ = SweepStore::isWorkspaceFull(finalized.error());
            return finalized.error();
        }
        guard.keep = true;
        return merged_;
    }
    const auto previousMerged = merged_;
    auto merged = merged_;
    auto nextVersion = version_;
    if (auto selected = visitCandidates([&](const ScanCandidate& candidate,
                                            bool forked) -> Result<void> {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            if (writerQuarantined(candidate.record.origin)) {
                quarantine(candidate.indexKey, "writer is durably quarantined");
                return {};
            }
            if (forked) {
                quarantine(candidate.indexKey, "duplicate writer operation fork");
                return {};
            }
            nextVersion.merge(candidate.record.vv);
            const auto it = merged.find(candidate.logicalKey);
            if (it == merged.end()) {
                if (merged.size() >= limits_.maxMergedKeys) {
                    if (sweepStore_) {
                        sweepBoundExhausted_ = true;
                        return Error{ErrorCode::ResourceExhausted,
                                     "memory sync exclusive recovery live-key budget exhausted"};
                    }
                    quarantine(candidate.indexKey, "merged key limit reached");
                    return {};
                }
                merged[candidate.logicalKey] = candidate.record;
            } else if (resolveLww(candidate.record, it->second) == LwwDecision::First) {
                merged[candidate.logicalKey] = candidate.record;
            }
            return {};
        });
        !selected) {
        return selected.error();
    }

    // Forks and durable writer quarantine invalidate earlier winners.
    for (auto it = merged.begin(); it != merged.end();) {
        if (writerQuarantined(it->second.origin) ||
            forkedOperations_.contains(it->second.operationId)) {
            it = merged.erase(it);
        } else {
            ++it;
        }
    }

    // Hydrate only selected winners. Historical losers never trigger blob reads.
    for (auto it = merged.begin(); it != merged.end();) {
        if (it->second.isTombstone()) {
            ++it;
            continue;
        }
        const auto& hash = it->second.entryHash;
        if (cachedBlobs_.contains(hash)) {
            ++it;
            continue;
        }
        if (auto ready = beforeRemoteWork(); !ready) {
            return ready.error();
        }
        auto blob = backend_->retrieve(blobKey(hash));
        const auto previous = previousMerged.find(it->first);
        auto oldCached = cachedBlobs_.end();
        bool oldWinnerIsShared = false;
        if (previous != previousMerged.end() && previous->second.entryHash != hash) {
            oldCached = cachedBlobs_.find(previous->second.entryHash);
            oldWinnerIsShared = std::ranges::any_of(merged, [&](const auto& entry) {
                return entry.first != it->first &&
                       entry.second.entryHash == previous->second.entryHash;
            });
        }
        std::size_t projectedCacheBytes = cachedBytes_ + (blob ? blob.value().size() : 0);
        if (oldCached != cachedBlobs_.end() && !oldWinnerIsShared) {
            projectedCacheBytes -= oldCached->second.size();
        }
        const bool valid = blob && blob.value().size() <= limits_.maxValueBytes &&
                           hashContent(blob.value()) == hash;
        if (sweepStore_ && valid && projectedCacheBytes > limits_.maxCacheBytes) {
            sweepBoundExhausted_ = true;
            return Error{ErrorCode::ResourceExhausted,
                         "memory sync exclusive recovery value-cache budget exhausted"};
        }
        if (!valid || projectedCacheBytes > limits_.maxCacheBytes) {
            quarantine("index/" + it->first,
                       !blob ? blob.error().message
                             : "winner blob exceeds configured size or cache limit");
            if (previous != previousMerged.end() &&
                cachedBlobs_.contains(previous->second.entryHash)) {
                it->second = previous->second;
                ++it;
            } else {
                it = merged.erase(it);
            }
            continue;
        }
        if (oldCached != cachedBlobs_.end() && !oldWinnerIsShared) {
            cachedBytes_ -= oldCached->second.size();
            cachedBlobs_.erase(oldCached);
        }
        cachedBytes_ += blob.value().size();
        cachedBlobs_.emplace(hash, std::move(blob.value()));
        ++it;
    }

    version_ = std::move(nextVersion);
    merged_ = std::move(merged);
    for (const auto& [_, record] : merged_) {
        if (record.isTombstone() && tombstoneGc_.requiredPeers.contains(nodeId_)) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            if (auto acknowledged = backend_->store(acknowledgementKey(record.operationId, nodeId_),
                                                    std::span<const std::byte>{});
                !acknowledged) {
                return acknowledged.error();
            }
        }
    }
    std::set<std::string> winningHashes;
    for (const auto& [_, record] : merged_) {
        if (!record.isTombstone()) {
            winningHashes.insert(record.entryHash);
        }
    }
    for (auto it = cachedBlobs_.begin(); it != cachedBlobs_.end();) {
        if (!winningHashes.contains(it->first)) {
            cachedBytes_ -= it->second.size();
            it = cachedBlobs_.erase(it);
        } else {
            ++it;
        }
    }
    // Stamp after the scan's own writes (acknowledgements, legacy upgrades) so they do
    // not force another pass over the same store.
    completeScan_ = CompleteScanStamp{countedBackend_->writes(), durableQuarantineGeneration_};
    sweepStore_.reset();
    guard.keep = true;
    return merged_;
}

Result<void> MemorySyncLoop::finalizeExclusiveSweep() {
    if (limits_.maxMergedKeys == 0) {
        return Error{ErrorCode::ResourceExhausted, "exclusive winner working set has no key slots"};
    }
    auto nextVersion = version_;
    // Trusted ingress can land behind an in-flight filesystem cursor. Retain its
    // already-validated winners, but only after this sweep's complete fork decision.
    if (committedStore_) {
        std::string retainedCursor;
        for (;;) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            auto page = committedStore_->page("", retainedCursor, limits_.maxIndexObjectsPerSync);
            if (!page) {
                return page.error();
            }
            if (page.value().empty()) {
                break;
            }
            for (const auto& [key, record] : page.value()) {
                retainedCursor = key;
                if (!writerQuarantined(record.origin)) {
                    if (auto selected = sweepStore_->select(record); !selected) {
                        return selected.error();
                    }
                }
            }
        }
    } else {
        for (const auto& [key, record] : merged_) {
            (void)key;
            if (!writerQuarantined(record.origin)) {
                if (auto selected = sweepStore_->select(record); !selected) {
                    return selected.error();
                }
            }
        }
    }
    if (auto selected =
            sweepStore_->visit([&](const ScanCandidate& candidate, bool forked) -> Result<void> {
                if (auto ready = beforeRemoteWork(); !ready) {
                    return ready.error();
                }
                if (writerQuarantined(candidate.record.origin) || forked) {
                    quarantine(candidate.indexKey, "writer operation is quarantined");
                    return {};
                }
                nextVersion.merge(candidate.record.vv);
                return sweepStore_->select(candidate.record);
            });
        !selected) {
        return selected.error();
    }

    // Warm only a bounded working set. All winners remain in the disk view, including
    // unhydrated values; their integrity is checked on demand before returning bytes.
    std::map<std::string, MemoryIndexRecord> resident;
    std::map<std::string, std::vector<std::byte>> blobs;
    std::size_t residentBytes = 0;
    std::string cursor;
    for (;;) {
        if (auto ready = beforeRemoteWork(); !ready) {
            return ready.error();
        }
        auto page = sweepStore_->page("", cursor, limits_.maxIndexObjectsPerSync);
        if (!page) {
            return page.error();
        }
        if (page.value().empty()) {
            break;
        }
        for (const auto& [key, record] : page.value()) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            cursor = key;
            if (record.isTombstone() && tombstoneGc_.requiredPeers.contains(nodeId_)) {
                if (auto acknowledged =
                        backend_->store(acknowledgementKey(record.operationId, nodeId_),
                                        std::span<const std::byte>{});
                    !acknowledged) {
                    return acknowledged.error();
                }
            }
            if (resident.size() >= limits_.maxMergedKeys) {
                continue;
            }
            if (!record.isTombstone() && !blobs.contains(record.entryHash)) {
                auto blob = cachedBlobs_.contains(record.entryHash)
                                ? Result<std::vector<std::byte>>{cachedBlobs_.at(record.entryHash)}
                                : backend_->retrieve(blobKey(record.entryHash));
                if (!blob || blob.value().size() > limits_.maxValueBytes ||
                    hashContent(blob.value()) != record.entryHash) {
                    quarantine("index/" + key, "winning blob is missing or failed integrity");
                    if (auto removed = sweepStore_->discard(key); !removed) {
                        return removed.error();
                    }
                    continue;
                }
                if (blob.value().size() > limits_.maxCacheBytes) {
                    return Error{ErrorCode::ResourceExhausted,
                                 "single winning value exceeds the resident value budget"};
                }
                if (residentBytes <= limits_.maxCacheBytes - blob.value().size()) {
                    residentBytes += blob.value().size();
                    blobs.emplace(record.entryHash, std::move(blob.value()));
                }
            }
            resident.emplace(key, record);
        }
    }
    if (auto sealed = sweepStore_->seal(); !sealed) {
        return sealed.error();
    }
    version_ = std::move(nextVersion);
    merged_ = std::move(resident);
    cachedBlobs_ = std::move(blobs);
    cachedBytes_ = residentBytes;
    committedStore_ = std::move(sweepStore_);
    completeScan_ = CompleteScanStamp{countedBackend_->writes(), durableQuarantineGeneration_};
    return {};
}

Result<std::map<std::string, MemoryIndexRecord>> MemorySyncLoop::syncFully() {
    for (;;) {
        auto result = sync();
        if (!result && scanBudgetGrew_) {
            continue; // the sweep restarts with the larger budget
        }
        if (!result || scanCursor_.empty()) {
            return result;
        }
    }
}

bool MemorySyncLoop::growScanBudget() {
    if (sweepDirectory_.empty()) {
        return false; // the in-memory sweep keeps its fixed bound
    }
    const auto ceiling = std::max(limits_.maxScanBytes, limits_.maxScanBytesCeiling);
    if (scanBudget_ >= ceiling) {
        return false;
    }
    const auto next =
        scanBudget_ > ceiling / 4 ? ceiling : std::max<std::size_t>(scanBudget_ * 4, 1);
    // The workspace may grow to its page cap (several times the budget), so require free
    // space for the whole cap rather than for the budget alone.
    const auto workspaceCap = SweepStore::workspaceCapBytes(next);
    std::error_code ec;
    const auto space = std::filesystem::space(sweepDirectory_, ec);
    if (ec || space.available < workspaceCap) {
        spdlog::warn("[MemorySync] complete sweep needs more than its {} MiB scan budget, but "
                     "{} has too little free space for a {} MiB workspace",
                     scanBudget_ >> 20, sweepDirectory_.string(), workspaceCap >> 20);
        return false;
    }
    spdlog::info("[MemorySync] complete sweep exceeded its {} MiB scan budget; retrying with "
                 "{} MiB (ceiling {} MiB)",
                 scanBudget_ >> 20, next >> 20, ceiling >> 20);
    scanBudget_ = next;
    return true;
}

Result<MemoryDeltaBatch> MemorySyncLoop::exportLocalDeltasAfter(const VersionVector& peerVersion,
                                                                std::size_t maxDeltas,
                                                                std::uint64_t maxWriterCounter) {
    YAMS_ZONE_SCOPED_N("memory_sync.export_deltas");
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (writerQuarantined(nodeId_)) {
        return Error{ErrorCode::InvalidState, "quarantined writer cannot export deltas"};
    }
    if (maxDeltas == 0) {
        return Error{ErrorCode::InvalidArgument, "direct delta batch size must be positive"};
    }
    const auto durableCounter = std::min(version_.get(nodeId_), maxWriterCounter);
    const auto peerCounter = peerVersion.get(nodeId_);
    if (peerCounter >= durableCounter) {
        return MemoryDeltaBatch{};
    }
    if (auto indexed = ensureHistoryEntries(nodeId_, durableCounter); !indexed) {
        return indexed.error();
    }

    std::vector<MemoryDelta> deltas;
    const auto available = durableCounter - peerCounter;
    const auto count = static_cast<std::size_t>(
        std::min<std::uint64_t>(available, static_cast<std::uint64_t>(maxDeltas)));
    deltas.reserve(count);
    for (std::size_t offset = 1; offset <= count; ++offset) {
        const auto counter = peerCounter + static_cast<std::uint64_t>(offset);
        auto entry = loadHistoryEntry(nodeId_, counter);
        if (!entry && entry.error().code == ErrorCode::NotFound) {
            if (auto rebuilt = ensureHistoryEntries(nodeId_, durableCounter, true); !rebuilt) {
                return rebuilt.error();
            }
            entry = loadHistoryEntry(nodeId_, counter);
        }
        if (!entry) {
            return entry.error();
        }
        auto delta = loadLocalDelta(indexKey(entry.value().logicalKey, entry.value().recordHash),
                                    peerVersion);
        if (!delta) {
            return delta.error();
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        if (!delta.value() || delta.value()->record.vv.get(nodeId_) != counter) {
            return Error{ErrorCode::InvalidState,
                         "writer counter index does not resolve a contiguous delta"};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        deltas.push_back(std::move(*delta.value()));
    }
    return MemoryDeltaBatch{.deltas = std::move(deltas),
                            .hasMore = peerCounter + count < durableCounter};
}

Result<MemoryDeltaBatch>
MemorySyncLoop::exportAllDeltasAfter(const VersionVector& peerVersion, std::size_t maxDeltas,
                                     const std::map<NodeId, std::uint64_t>& maxWriterCounters) {
    YAMS_ZONE_SCOPED_N("memory_sync.export_all_deltas");
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (maxDeltas == 0) {
        return Error{ErrorCode::InvalidArgument, "direct delta batch size must be positive"};
    }

    struct PendingWriter {
        NodeId writerId;
        std::uint64_t nextCounter{0};
        std::uint64_t targetCounter{0};
        std::string nextLogicalKey{};
        std::optional<MemoryIndexRecord> nextRecord{};
    };

    std::vector<PendingWriter> writers;
    for (const auto& [writerId, durableRaw] : version_.counters()) {
        if (writerQuarantined(writerId)) {
            continue;
        }
        std::uint64_t durableCounter = durableRaw;
        if (!maxWriterCounters.empty()) {
            const auto capIt = maxWriterCounters.find(writerId);
            if (capIt == maxWriterCounters.end()) {
                continue;
            }
            durableCounter = std::min(durableCounter, capIt->second);
        }
        const auto peerCounter = peerVersion.get(writerId);
        if (peerCounter >= durableCounter) {
            continue;
        }
        if (auto indexed = ensureHistoryEntries(writerId, durableCounter); !indexed) {
            return indexed.error();
        }
        writers.push_back(PendingWriter{
            .writerId = writerId,
            .nextCounter = peerCounter + 1,
            .targetCounter = durableCounter,
        });
    }

    if (writers.empty()) {
        return MemoryDeltaBatch{};
    }

    const auto loadNextHeader = [&](PendingWriter& writer) -> Result<void> {
        if (writer.nextCounter > writer.targetCounter) {
            writer.nextRecord.reset();
            writer.nextLogicalKey.clear();
            return {};
        }
        auto entry = loadHistoryEntry(writer.writerId, writer.nextCounter);
        if (!entry && entry.error().code == ErrorCode::NotFound) {
            if (auto rebuilt = ensureHistoryEntries(writer.writerId, writer.targetCounter, true);
                !rebuilt) {
                return rebuilt.error();
            }
            entry = loadHistoryEntry(writer.writerId, writer.nextCounter);
        }
        if (!entry) {
            return entry.error();
        }
        auto record = loadWriterRecord(indexKey(entry.value().logicalKey, entry.value().recordHash),
                                       writer.writerId, peerVersion);
        if (!record) {
            return record.error();
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked below
        if (!record.value() || record.value()->vv.get(writer.writerId) != writer.nextCounter) {
            return Error{ErrorCode::InvalidState,
                         "writer counter index does not resolve a contiguous delta"};
        }
        writer.nextLogicalKey = entry.value().logicalKey;
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        writer.nextRecord = std::move(*record.value());
        return {};
    };

    for (auto& writer : writers) {
        if (auto loaded = loadNextHeader(writer); !loaded) {
            return loaded.error();
        }
    }

    VersionVector frontier = peerVersion;
    std::vector<MemoryDelta> deltas;
    deltas.reserve(maxDeltas);

    while (deltas.size() < maxDeltas) {
        std::optional<std::size_t> chosen;
        for (std::size_t i = 0; i < writers.size(); ++i) {
            const auto& writer = writers[i];
            if (!writer.nextRecord) {
                continue;
            }
            const bool causallyReady =
                std::ranges::all_of(writer.nextRecord->vv.counters(), [&](const auto& entry) {
                    return entry.first == writer.writerId ||
                           entry.second <= frontier.get(entry.first);
                });
            if (!causallyReady) {
                continue;
            }
            if (!chosen ||
                std::tuple{writer.writerId, writer.nextCounter} <
                    std::tuple{writers[*chosen].writerId, writers[*chosen].nextCounter}) {
                chosen = i;
            }
        }
        if (!chosen) {
            break;
        }
        auto& selected = writers[*chosen];
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): selected has nextRecord
        auto record = std::move(*selected.nextRecord);
        std::vector<std::byte> payload;
        if (!record.isTombstone()) {
            auto blob = backend_->retrieve(blobKey(record.entryHash));
            if (!blob) {
                return blob.error();
            }
            if (blob.value().size() > limits_.maxValueBytes ||
                hashContent(blob.value()) != record.entryHash) {
                return Error{ErrorCode::HashMismatch,
                             "local direct-delta payload failed integrity validation"};
            }
            payload = std::move(blob.value());
        }
        frontier.observe(selected.writerId, selected.nextCounter);
        deltas.push_back(MemoryDelta{.logicalKey = std::move(selected.nextLogicalKey),
                                     .record = std::move(record),
                                     .payload = std::move(payload)});
        ++selected.nextCounter;
        if (auto loaded = loadNextHeader(selected); !loaded) {
            return loaded.error();
        }
    }

    const bool remaining = std::ranges::any_of(
        writers, [](const PendingWriter& writer) { return writer.nextRecord.has_value(); });
    const bool hasMore = !deltas.empty() && remaining;
    return MemoryDeltaBatch{.deltas = std::move(deltas), .hasMore = hasMore};
}

Result<ColdBootstrapSnapshot> MemorySyncLoop::exportColdBootstrap(const ReplicationState& frozen,
                                                                  std::size_t maxRecords,
                                                                  std::size_t maxPayloadBytes) {
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (auto recovered = recoverColdBootstrap(); !recovered) {
        return recovered.error();
    }
    if (maxRecords == 0 || maxPayloadBytes == 0 ||
        frozen.version.counters() != version_.counters() ||
        frozen.commitments != historyCommitments_ || !frozen.quarantinedWriters.empty() ||
        !durableQuarantinedWriters_.empty() || mergedRecordCount() > maxRecords ||
        (!committedStore_ && merged_.size() > limits_.maxMergedKeys)) {
        return Error{ErrorCode::InvalidState,
                     "cold bootstrap frontier is unavailable or exceeds bounds"};
    }
    if (auto valid = validateFrontierCommitments(frozen.version, frozen.commitments); !valid) {
        return valid.error();
    }
    ColdBootstrapSnapshot snapshot{.frontier = frozen.version, .commitments = frozen.commitments};
    std::size_t payloadBytes = 0;
    const auto expectedWinners = mergedRecordCount();
    snapshot.winners.reserve(expectedWinners);
    const auto append = [&](const std::string& logicalKey,
                            const MemoryIndexRecord& record) -> Result<void> {
        if (auto ready = beforeRemoteWork(); !ready) {
            return ready.error();
        }
        MemoryDelta delta{.logicalKey = logicalKey, .record = record};
        if (!record.isTombstone()) {
            auto payload = backend_->retrieve(blobKey(record.entryHash));
            if (!payload) {
                return payload.error();
            }
            if (payload.value().size() > limits_.maxValueBytes ||
                payload.value().size() > maxPayloadBytes ||
                payloadBytes > maxPayloadBytes - payload.value().size() ||
                hashContent(payload.value()) != record.entryHash) {
                return Error{ErrorCode::ResourceExhausted,
                             "cold bootstrap payload exceeds bounds or failed integrity"};
            }
            payloadBytes += payload.value().size();
            delta.payload = std::move(payload.value());
        }
        if (auto validated = validateBootstrapWinner(delta, frozen.version, frozen.commitments);
            !validated) {
            return validated.error();
        }
        snapshot.winners.push_back(std::move(delta));
        return {};
    };
    if (committedStore_) {
        const auto view = committedStore_->view();
        std::string cursor;
        for (;;) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            auto page = view->page("", cursor, limits_.maxIndexObjectsPerSync);
            if (!page) {
                return page.error();
            }
            if (page.value().empty()) {
                break;
            }
            for (const auto& [key, record] : page.value()) {
                if (auto added = append(key, record); !added) {
                    return added.error();
                }
                cursor = key;
            }
        }
    } else {
        for (const auto& [key, record] : merged_) {
            if (auto added = append(key, record); !added) {
                return added.error();
            }
        }
    }
    // Never attest to a silently clipped manifest, even if a disk view becomes unreadable.
    if (snapshot.winners.size() != expectedWinners) {
        return Error{ErrorCode::InvalidState, "cold bootstrap winner view is incomplete"};
    }
    snapshot.rootDigest = coldBootstrapRoot(snapshot);
    if (!writerAuth_) {
        return Error{ErrorCode::Unauthorized,
                     "cold bootstrap requires an authenticated witness signer"};
    }
    auto signature = writerAuth_->signDigest("cold-bootstrap-v1", snapshot.rootDigest);
    if (!signature) {
        return signature.error();
    }
    snapshot.witnessSignature = std::move(signature.value());
    return snapshot;
}

Result<DeltaApplyResult> MemorySyncLoop::applyColdBootstrap(const ColdBootstrapSnapshot& snapshot,
                                                            std::string_view authenticatedWitness,
                                                            std::size_t maxRecords,
                                                            std::size_t maxPayloadBytes) {
    YAMS_ZONE_SCOPED_N("memory_sync.apply_bootstrap");
    if (authenticatedWitness.empty()) {
        return Error{ErrorCode::Unauthorized, "cold bootstrap witness is empty"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (auto recovered = recoverColdBootstrap(); !recovered) {
        return recovered.error();
    }
    if (!version_.empty() || !historyCommitments_.empty() || !merged_.empty() ||
        !durableQuarantinedWriters_.empty()) {
        return Error{ErrorCode::InvalidState, "cold bootstrap target is not durably empty"};
    }
    auto existingIndex = backend_->listPage("index/", std::nullopt, 1);
    if (!existingIndex) {
        return existingIndex.error();
    }
    auto pending = pendingErases();
    if (!pending) {
        return pending.error();
    }
    if (!existingIndex.value().keys.empty() || !pending.value().empty()) {
        return Error{ErrorCode::InvalidState,
                     "cold bootstrap target has durable operations or erase intents"};
    }
    if (snapshot.winners.size() > maxRecords || snapshot.winners.size() > limits_.maxMergedKeys ||
        snapshot.rootDigest != coldBootstrapRoot(snapshot)) {
        return Error{ErrorCode::InvalidData, "cold bootstrap manifest is invalid"};
    }
    if (!writerAuth_ || snapshot.witnessSignature.writerId != authenticatedWitness ||
        !writerAuth_->verifyDigest(snapshot.witnessSignature, "cold-bootstrap-v1",
                                   snapshot.rootDigest)) {
        return Error{ErrorCode::Unauthorized, "cold bootstrap witness signature is invalid"};
    }
    if (auto valid = validateFrontierCommitments(snapshot.frontier, snapshot.commitments); !valid) {
        return valid.error();
    }
    std::set<std::string> logicalKeys;
    std::set<std::string> operationIds;
    std::size_t payloadBytes = 0;
    for (const auto& delta : snapshot.winners) {
        if (!logicalKeys.insert(delta.logicalKey).second ||
            !operationIds.insert(delta.record.operationId).second) {
            return Error{ErrorCode::InvalidData,
                         "cold bootstrap contains duplicate key or operation identity"};
        }
        if (auto validated =
                validateBootstrapWinner(delta, snapshot.frontier, snapshot.commitments);
            !validated) {
            return validated.error();
        }
        if (delta.payload.size() > maxPayloadBytes ||
            payloadBytes > maxPayloadBytes - delta.payload.size()) {
            return Error{ErrorCode::ResourceExhausted,
                         "cold bootstrap payload exceeds aggregate bound"};
        }
        payloadBytes += delta.payload.size();
    }
    if (payloadBytes > limits_.maxCacheBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "cold bootstrap payload exceeds resident cache bound"};
    }

    if (auto cleared = clearColdBootstrapStaging(); !cleared) {
        return cleared.error();
    }
    for (std::size_t index = 0; index < snapshot.winners.size(); ++index) {
        const auto& delta = snapshot.winners[index];
        if (!delta.record.isTombstone()) {
            if (auto stored = backend_->store(coldBootstrapPayloadKey(index), delta.payload);
                !stored) {
                return stored.error();
            }
        }
        const auto recordBytes = serialize(delta.record);
        if (auto staged = backend_->store(coldBootstrapEntryKey(index), recordBytes); !staged) {
            return staged.error();
        }
    }
    if (auto journal = persistColdBootstrapJournal(snapshot, authenticatedWitness); !journal) {
        return journal.error();
    }
    return finalizeColdBootstrap(snapshot, authenticatedWitness);
}

Result<DeltaApplyResult> MemorySyncLoop::applyDeltas(std::span<const MemoryDelta> deltas) {
    YAMS_ZONE_SCOPED_N("memory_sync.apply_deltas");
    if (auto admitted = beforeDirectIngress(); !admitted) {
        return admitted.error();
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (auto store = ensureCommittedStore(); !store) {
        return store.error();
    }
    if (!committedStore_) {
        std::set<std::string> projectedKeys;
        for (const auto& [key, record] : merged_) {
            (void)record;
            projectedKeys.insert(key);
        }
        for (const auto& delta : deltas) {
            projectedKeys.insert(delta.logicalKey);
            if (projectedKeys.size() > limits_.maxMergedKeys) {
                return Error{ErrorCode::ResourceExhausted,
                             "direct deltas exceed configured merged-key limit"};
            }
        }
    }

    DeltaApplyResult result;
    result.received = deltas.size();
    quarantined_.clear();
    const auto ordered = causalTopologicalOrder(deltas);

    for (const auto* delta : ordered) {
        if (runtimeTrust_) {
            const auto decision = runtimeTrust_->authorizeRecord(
                delta->record.origin, delta->record.vv.get(delta->record.origin));
            if (decision == TrustDecision::ReaderWriteRejected) {
                ++result.readerWritesRejected;
                continue;
            }
            if (decision == TrustDecision::Revoked) {
                result.quarantined[delta->record.operationId] = "writer is revoked after counter";
                continue;
            }
            if (decision == TrustDecision::Unauthorized &&
                !(writerAuth_ && writerAuth_->verify(delta->record))) {
                result.quarantined[delta->record.operationId] = "writer is not authorized";
                continue;
            }
            if (!verifyRecordWithRuntimeTrust(*runtimeTrust_, writerAuth_, corpusId_, corpusEpoch_,
                                              delta->record)) {
                recordAuthFailure();
                quarantineDirectDelta(*delta, "writer authentication failed", result);
                continue;
            }
        }
        if (writerQuarantined(delta->record.origin)) {
            result.quarantined[delta->record.operationId] = "writer is durably quarantined";
            continue;
        }
        auto validated = validateDirectDelta(*delta);
        if (!validated) {
            quarantineDirectDelta(*delta, validated.error().message, result);
            continue;
        }
        const auto decision = classifyDirectDelta(*delta, validated.value());
        if (decision.action == DirectDeltaAction::Replay) {
            ++result.replayed;
            continue;
        }
        if (decision.action == DirectDeltaAction::Reject) {
            if (decision.reason == "duplicate writer operation fork") {
                auto durable = quarantineWriter(delta->record.origin, nodeId_, decision.reason);
                if (!durable) {
                    return durable.error();
                }
            }
            quarantineDirectDelta(*delta, decision.reason, result);
            continue;
        }
        auto plan = planDirectWinner(*delta);
        if (!plan) {
            quarantineDirectDelta(*delta, plan.error().message, result);
            continue;
        }
        if (auto persisted = persistDirectDelta(*delta, validated.value()); !persisted) {
            return persisted.error();
        }
        if (auto committed = commitDirectHistory(*delta, validated.value()); !committed) {
            return committed.error();
        }
        rememberDirectOperation(*delta, validated.value());
        auto committed = commitDirectDelta(*delta, plan.value());
        if (!committed) {
            return committed.error();
        }
        result.merged += committed.value() ? 1U : 0U;
    }
    result.version = version_;
    return result;
}

VersionVector MemorySyncLoop::currentVersion() const {
    return version_;
}

ReplicationState MemorySyncLoop::replicationState() const {
    std::set<NodeId> quarantined;
    for (const auto& [writer, _] : durableQuarantinedWriters_) {
        quarantined.insert(writer);
    }
    return ReplicationState{.version = version_,
                            .commitments = historyCommitments_,
                            .quarantinedWriters = std::move(quarantined)};
}

Result<WriterHistoryCommitment> MemorySyncLoop::localHistoryCommitmentAt(std::uint64_t counter) {
    if (counter == 0) {
        return Error{ErrorCode::InvalidArgument,
                     "zero history prefix has no materialized commitment"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    return computeHistoryCommitmentAt(nodeId_, counter);
}

Result<WriterHistoryCommitment> MemorySyncLoop::localHistoryWindowAfter(std::uint64_t peerCounter,
                                                                        std::size_t maxRecords,
                                                                        std::size_t maxWireBytes) {
    if (maxRecords == 0 || maxWireBytes == 0) {
        return Error{ErrorCode::InvalidArgument, "writer history window bound is zero"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    const auto durableCounter = version_.get(nodeId_);
    if (peerCounter >= durableCounter) {
        return Error{ErrorCode::InvalidArgument,
                     "writer history window has no advancing operation"};
    }
    if (auto indexed = ensureHistoryEntries(nodeId_, durableCounter); !indexed) {
        return indexed.error();
    }
    VersionVector peerVersion;
    peerVersion.observe(nodeId_, peerCounter);
    std::size_t admittedBytes = 0;
    std::uint64_t endpoint = peerCounter;
    const auto recordLimit = std::min<std::uint64_t>(durableCounter - peerCounter,
                                                     static_cast<std::uint64_t>(maxRecords));
    for (std::uint64_t offset = 1; offset <= recordLimit; ++offset) {
        const auto counter = peerCounter + offset;
        auto entry = loadHistoryEntry(nodeId_, counter);
        if (!entry) {
            return entry.error();
        }
        auto delta = loadLocalDelta(indexKey(entry.value().logicalKey, entry.value().recordHash),
                                    peerVersion);
        if (!delta) {
            return delta.error();
        }
        if (!delta.value()) {
            return Error{ErrorCode::InvalidState,
                         "writer counter window does not resolve a durable delta"};
        }
        const auto control =
            nlohmann::json{{"type", "delta_record"},
                           // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                           {"logical_key", delta.value()->logicalKey},
                           // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                           {"record", delta.value()->record},
                           // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                           {"payload_size", delta.value()->payload.size()}}
                .dump()
                .size();
        constexpr std::size_t kFramePrefixBytes = 4;
        constexpr std::size_t kPerRecordBatchHeaderAllowance = 128;
        const auto framing = 2 * kFramePrefixBytes + kPerRecordBatchHeaderAllowance;
        if (control > std::numeric_limits<std::size_t>::max() - framing ||
            control + framing >
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                std::numeric_limits<std::size_t>::max() - delta.value()->payload.size()) {
            return Error{ErrorCode::ResourceExhausted, "writer history wire estimate overflow"};
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        const auto estimated = control + framing + delta.value()->payload.size();
        if (admittedBytes > maxWireBytes || estimated > maxWireBytes - admittedBytes) {
            break;
        }
        admittedBytes += estimated;
        endpoint = counter;
    }
    if (endpoint == peerCounter) {
        return Error{ErrorCode::ResourceExhausted,
                     "next writer operation exceeds negotiated wire window"};
    }
    return computeHistoryCommitmentAt(nodeId_, endpoint);
}

Result<WriterHistoryCommitment> MemorySyncLoop::historyCommitmentAt(std::string_view writerId,
                                                                    std::uint64_t counter) {
    if (writerId.empty() || counter == 0) {
        return Error{ErrorCode::InvalidArgument, "writer history prefix identity is empty"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    return computeHistoryCommitmentAt(writerId, counter);
}

Result<std::optional<WriterHistoryViolation>>
MemorySyncLoop::validateHistoryExtension(std::string_view writerId,
                                         std::span<const MemoryDelta> deltas,
                                         const WriterHistoryCommitment& expectedFrontier) {
    using Verdict = Result<std::optional<WriterHistoryViolation>>;
    const auto violation = [](ErrorCode code, std::string reason) -> Verdict {
        return std::optional<WriterHistoryViolation>{
            WriterHistoryViolation{.code = code, .reason = std::move(reason)}};
    };
    const bool frontierWellFormed = expectedFrontier.counter == 0
                                        ? expectedFrontier.digest.empty()
                                        : isSha256Digest(expectedFrontier.digest);
    if (writerId.empty() || !frontierWellFormed) {
        // The frontier was validated during the handshake; a malformed one is a caller bug.
        return Error{ErrorCode::InvalidArgument, "history extension writer or frontier is invalid"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    const std::string writer(writerId);
    if (writerQuarantined(writer)) {
        return Error{ErrorCode::InvalidState, "history extension writer is already quarantined"};
    }
    // Every staged record must be a valid record of this writer, replay or not.
    std::vector<std::pair<std::uint64_t, std::string>> ordered; // counter, record hash
    ordered.reserve(deltas.size());
    for (const auto& delta : deltas) {
        if (delta.record.origin != writer) {
            return violation(ErrorCode::Unauthorized,
                             "history extension mixes authenticated writers");
        }
        const auto counter = delta.record.vv.get(writer);
        if (counter == 0 || counter > expectedFrontier.counter) {
            return violation(ErrorCode::InvalidData,
                             "staged delta exceeds handshake-frozen writer frontier");
        }
        auto validated = validateDirectDelta(delta);
        if (!validated) {
            return violation(validated.error().code, validated.error().message);
        }
        ordered.emplace_back(counter, std::move(validated.value().recordHash));
    }
    std::ranges::sort(ordered);
    if (std::ranges::adjacent_find(ordered, {}, &std::pair<std::uint64_t, std::string>::first) !=
        ordered.end()) {
        return violation(ErrorCode::InvalidData, "history extension repeats a writer counter");
    }

    // The durable prefix is the starting point. Another session with this writer may have
    // advanced it since this window was frozen; that history was itself verified against the
    // writer's authenticated frontier, so it is the only safe place to resume the chain.
    const auto durable = historyCommitments_.contains(writer) ? historyCommitments_.at(writer)
                                                              : WriterHistoryCommitment{};
    // A staged operation at or below the durable prefix is a replay only if it is the record
    // durable history committed to at that counter. applyDeltas cannot tell on its own: it
    // recognizes a fork only by an operation id it still remembers, and that memory is lost on
    // restart and bounded by maxTrackedIdentities, so a different record for an old counter
    // would otherwise pass as a replay instead of the fork it is.
    for (const auto& [counter, recordHash] : ordered) {
        if (counter > durable.counter) {
            break;
        }
        auto committed = durableRecordHashAt(writer, counter);
        if (!committed) {
            return committed.error();
        }
        if (committed.value() != recordHash) {
            return violation(ErrorCode::HashMismatch, "replayed writer counter " +
                                                          std::to_string(counter) +
                                                          " does not match durable history");
        }
    }
    if (durable.counter >= expectedFrontier.counter) {
        if (expectedFrontier.counter == 0) {
            return std::optional<WriterHistoryViolation>{}; // An empty prefix extends any history.
        }
        auto existing = computeHistoryCommitmentAt(writer, expectedFrontier.counter);
        if (!existing) {
            return existing.error();
        }
        return existing.value() == expectedFrontier
                   ? Verdict{std::optional<WriterHistoryViolation>{}}
                   : violation(ErrorCode::HashMismatch,
                               "existing writer history does not match advertised frontier");
    }
    // Staged operations at or below the durable prefix are verified replays, which applyDeltas
    // leaves untouched. Only the operations above the prefix can change state, and they must
    // link it to the frontier exactly.
    auto commitment = durable;
    for (const auto& [counter, recordHash] : ordered) {
        if (counter <= durable.counter) {
            continue;
        }
        if (counter != commitment.counter + 1) {
            return violation(ErrorCode::InvalidData, "history extension is not contiguous");
        }
        commitment = WriterHistoryCommitment{
            .counter = counter, .digest = advanceHistory(writer, commitment, recordHash, counter)};
    }
    if (commitment != expectedFrontier) {
        return violation(ErrorCode::HashMismatch,
                         "history extension does not match advertised frontier");
    }
    return std::optional<WriterHistoryViolation>{};
}

bool MemorySyncLoop::writerQuarantined(std::string_view writerId) const noexcept {
    return durableQuarantinedWriters_.contains(std::string(writerId));
}

Result<bool> MemorySyncLoop::quarantineWriter(std::string_view writerId,
                                              std::string_view sourceNodeId,
                                              std::string_view reason) {
    if (writerId.empty() || sourceNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "writer quarantine identity is empty"};
    }
    if (auto loaded = ensureDurableQuarantineLoaded(); !loaded) {
        return loaded.error();
    }
    if (writerQuarantined(writerId)) {
        return false;
    }
    if (durableQuarantinedWriters_.size() >= limits_.maxTrackedIdentities) {
        return Error{ErrorCode::ResourceExhausted, "writer quarantine limit reached"};
    }
    auto next = durableQuarantinedWriters_;
    next.emplace(std::string(writerId), std::string(sourceNodeId));
    auto invalidations = quarantineInvalidations_;
    auto invalidationSources = quarantineInvalidationSources_;
    for (const auto& [key, record] : merged_) {
        if (record.origin != writerId) {
            continue;
        }
        auto invalidation = makeQuarantineInvalidation(key, record);
        if (invalidation) {
            if ((!invalidations.contains(key) &&
                 invalidations.size() >= limits_.maxTrackedIdentities) ||
                (!invalidationSources.contains(key) &&
                 invalidationSources.size() >= limits_.maxTrackedIdentities)) {
                return Error{ErrorCode::ResourceExhausted,
                             "memory sync quarantine invalidation limit reached"};
            }
            invalidations[key] = std::move(invalidation.value());
            invalidationSources[key] = record;
        }
    }
    if (auto persisted = persistReplicationCheckpoint(historyCommitments_, next); !persisted) {
        return persisted.error();
    }
    durableQuarantinedWriters_ = std::move(next);
    quarantineInvalidations_ = std::move(invalidations);
    quarantineInvalidationSources_ = std::move(invalidationSources);
    ++durableQuarantineGeneration_;
    removeVisibleWinnersFrom(writerId);
    // The only place a writer becomes quarantined, so the only place that logs it: every path
    // reports why, plus the counters an operator needs to compare against the writer's own.
    const auto history = historyCommitments_.find(std::string(writerId));
    spdlog::warn("[memory_sync] durably quarantined writer {}: {} (source={} history_counter={} "
                 "version_counter={})",
                 writerId, reason, sourceNodeId,
                 history == historyCommitments_.end() ? 0 : history->second.counter,
                 version_.get(std::string(writerId)));
    return true;
}

Result<std::size_t> MemorySyncLoop::collectTombstoneGarbage(std::uint64_t now) {
    if (tombstoneGc_.requiredPeers.empty()) {
        return std::size_t{0};
    }
    std::size_t collected = 0;
    const auto retentionMs = static_cast<std::uint64_t>(
        std::max<std::chrono::milliseconds::rep>(0, tombstoneGc_.minRetention.count()));
    const auto collect = [&](const std::string& logicalKey,
                             const MemoryIndexRecord& record) -> Result<void> {
        if (!record.isTombstone() || now < record.ts.physicalMs ||
            now - record.ts.physicalMs < retentionMs) {
            return {};
        }
        for (const auto& peer : tombstoneGc_.requiredPeers) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            const auto exists = backend_->exists(acknowledgementKey(record.operationId, peer));
            if (!exists) {
                return exists.error();
            }
            if (!exists.value()) {
                return {};
            }
        }
        const std::string prefix = "index/" + logicalKey + "/";
        auto page = backend_->listPage(prefix, std::nullopt, limits_.maxIndexObjectsPerSync);
        if (!page) {
            return page.error();
        }
        if (page.value().nextCursor) {
            return {}; // preserve the bounded, fail-closed history policy
        }
        const auto tombstoneKey = indexKey(logicalKey, hashContent(serialize(record)));
        for (const auto& key : page.value().keys) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            if (key != tombstoneKey) {
                if (auto removed = backend_->remove(key); !removed) {
                    return removed.error();
                }
            }
        }
        if (auto ready = beforeRemoteWork(); !ready) {
            return ready.error();
        }
        if (auto removed = backend_->remove(tombstoneKey); !removed) {
            return removed.error();
        }
        for (const auto& peer : tombstoneGc_.requiredPeers) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            if (auto removed = backend_->remove(acknowledgementKey(record.operationId, peer));
                !removed) {
                return removed.error();
            }
        }
        if (committedStore_) {
            if (auto discarded = committedStore_->discard(logicalKey); !discarded) {
                return discarded.error();
            }
        }
        merged_.erase(logicalKey);
        ++collected;
        return {};
    };
    if (committedStore_) {
        const auto view = committedStore_->view();
        std::string cursor;
        for (;;) {
            if (auto ready = beforeRemoteWork(); !ready) {
                return ready.error();
            }
            auto page = view->page("", cursor, limits_.maxIndexObjectsPerSync);
            if (!page) {
                return page.error();
            }
            if (page.value().empty()) {
                break;
            }
            for (const auto& [key, record] : page.value()) {
                cursor = key;
                if (auto result = collect(key, record); !result) {
                    return result.error();
                }
            }
        }
    } else {
        for (auto it = merged_.begin(); it != merged_.end();) {
            const auto current = it++;
            if (auto result = collect(current->first, current->second); !result) {
                return result.error();
            }
        }
    }
    pruneUnreferencedCachedBlobs();
    return collected;
}

std::size_t MemorySyncLoop::mergedRecordCount() const noexcept {
    return committedStore_ ? committedStore_->size() : merged_.size();
}

std::size_t MemorySyncLoop::quarantinedRecordCount() const noexcept {
    return quarantined_.size();
}

std::size_t MemorySyncLoop::authFailureCount() const noexcept {
    return authFailures_;
}

std::map<std::string, MemoryIndexRecord> MemorySyncLoop::adapterState() const {
    auto state = merged_;
    for (const auto& [key, tombstone] : quarantineInvalidations_) {
        if (!state.contains(key)) {
            state.emplace(key, tombstone);
        }
    }
    return state;
}

MemorySyncLoop::CommittedState MemorySyncLoop::committedState() const {
    return CommittedState{.merged = merged_,
                          .cachedBlobs = cachedBlobs_,
                          .quarantined = quarantined_,
                          .authFailures = authFailures_,
                          .replication = replicationState(),
                          .winners = committedStore_ ? committedStore_->view() : nullptr};
}

std::map<std::string, std::string> MemorySyncLoop::quarantinedReasons() const {
    return quarantined_;
}

bool MemorySyncLoop::legacyUnauthenticatedHistoryObserved() const noexcept {
    return legacyUnauthenticatedHistory_;
}

Result<std::vector<std::byte>> MemorySyncLoop::readCached(std::string_view logicalKey) const {
    if (auto valid = validateLogicalKey(logicalKey); !valid) {
        return valid.error();
    }
    const auto it = merged_.find(std::string(logicalKey));
    if (it == merged_.end()) {
        return Error{ErrorCode::NotFound, "no memory record for key"};
    }
    if (it->second.isTombstone()) {
        return Error{ErrorCode::NotFound, "memory record was deleted"};
    }
    const auto cached = cachedBlobs_.find(it->second.entryHash);
    if (cached == cachedBlobs_.end()) {
        return Error{ErrorCode::NotFound, "memory sync blob was not hydrated during sync"};
    }
    return cached->second;
}

Result<std::vector<std::byte>> MemorySyncLoop::read(std::string_view logicalKey) {
    if (auto valid = validateLogicalKey(logicalKey); !valid) {
        return valid.error();
    }
    auto merged = sync();
    if (!merged) {
        return merged.error();
    }
    return committedStore_ ? readCommitted(logicalKey) : readCached(logicalKey);
}

Result<bool> MemorySyncLoop::matchesCommittedValue(std::string_view key,
                                                   std::span<const std::byte> content) const {
    if (auto valid = validateLogicalKey(key); !valid) {
        return valid.error();
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    auto winner = committedWinner(key);
    if (!winner) {
        if (winner.error().code == ErrorCode::NotFound) {
            return false;
        }
        return winner.error();
    }
    return !winner.value().isTombstone() && winner.value().entryHash == hashContent(content);
}

Result<MemoryIndexRecord> MemorySyncLoop::committedWinner(std::string_view key) const {
    if (committedStore_) {
        auto record = committedStore_->find(key);
        if (record && writerQuarantined(record.value().origin)) {
            return Error{ErrorCode::NotFound, "writer is quarantined"};
        }
        return record;
    }
    const auto found = merged_.find(std::string(key));
    if (found == merged_.end()) {
        return Error{ErrorCode::NotFound, "no committed memory winner"};
    }
    return found->second;
}

void MemorySyncLoop::cacheWinner(std::string_view key, const MemoryIndexRecord& record,
                                 std::span<const std::byte> payload) {
    if (limits_.maxMergedKeys == 0) {
        return;
    }
    if (!merged_.contains(std::string(key)) && merged_.size() >= limits_.maxMergedKeys) {
        merged_.erase(merged_.begin());
    }
    merged_[std::string(key)] = record;
    // Value and metadata working sets are independently bounded. Keep verified blobs
    // useful across metadata eviction without a corpus-sized reference sweep per read.
    if (record.isTombstone() || cachedBlobs_.contains(record.entryHash) ||
        payload.size() > limits_.maxCacheBytes) {
        return;
    }
    while (!cachedBlobs_.empty() && (cachedBytes_ > limits_.maxCacheBytes - payload.size() ||
                                     cachedBlobs_.size() >= limits_.maxMergedKeys)) {
        const auto victim = cachedBlobs_.begin();
        cachedBytes_ -= victim->second.size();
        cachedBlobs_.erase(victim);
    }
    cachedBlobs_[record.entryHash] = std::vector<std::byte>(payload.begin(), payload.end());
    cachedBytes_ += payload.size();
}

Result<std::vector<std::byte>> MemorySyncLoop::readCommitted(std::string_view key) {
    if (auto valid = validateLogicalKey(key); !valid) {
        return valid.error();
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    auto record = committedWinner(key);
    if (!record) {
        return record.error();
    }
    if (record.value().isTombstone()) {
        return Error{ErrorCode::NotFound, "memory record was deleted"};
    }
    if (auto cached = cachedBlobs_.find(record.value().entryHash); cached != cachedBlobs_.end()) {
        auto value = cached->second;
        if (committedStore_) {
            cacheWinner(key, record.value(), value);
        }
        return value;
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    auto value = backend_->retrieve(blobKey(record.value().entryHash));
    if (!value) {
        return value.error();
    }
    if (value.value().size() > limits_.maxValueBytes ||
        value.value().size() > limits_.maxCacheBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "winning value exceeds the resident value budget"};
    }
    if (hashContent(value.value()) != record.value().entryHash) {
        return Error{ErrorCode::HashMismatch, "committed winning blob digest mismatch"};
    }
    if (committedStore_) {
        cacheWinner(key, record.value(), value.value());
    }
    return value;
}

Result<void> MemorySyncLoop::validatePinnedPayloadRead(const MemoryIndexRecord& record) const {
    if (control_.isCancelled && control_.isCancelled()) {
        return Error{ErrorCode::OperationCancelled, "memory sync pinned read cancelled"};
    }
    if (record.isTombstone()) {
        return Error{ErrorCode::NotFound, "memory record was deleted"};
    }
    if (writerQuarantined(record.origin)) {
        return Error{ErrorCode::Unauthorized, "pinned adapter writer is now quarantined"};
    }
    return {};
}

Result<std::optional<std::vector<std::byte>>>
MemorySyncLoop::preparePinnedPayload(const MemoryIndexRecord& record,
                                     const std::vector<std::byte>* trustedCached) const {
    if (auto valid = validatePinnedPayloadRead(record); !valid) {
        return valid.error();
    }
    if (trustedCached) {
        return std::optional<std::vector<std::byte>>{*trustedCached};
    }
    if (const auto found = cachedBlobs_.find(record.entryHash); found != cachedBlobs_.end()) {
        return std::optional<std::vector<std::byte>>{found->second};
    }
    return std::optional<std::vector<std::byte>>{};
}

Result<std::vector<std::byte>>
MemorySyncLoop::fetchPinnedPayload(const MemoryIndexRecord& record) const {
    // Only immutable configuration/control and the stable backend are accessed here.
    // Pressure cooperation is performed by the service outside the mutable loop lock.
    if (control_.isCancelled && control_.isCancelled()) {
        return Error{ErrorCode::OperationCancelled, "memory sync pinned read cancelled"};
    }
    if (backend_->isRemote() && control_.canAdmitRemoteWork && !control_.canAdmitRemoteWork()) {
        return Error{ErrorCode::ResourceExhausted,
                     "memory sync remote work denied by resource governor"};
    }
    auto value = backend_->retrieve(blobKey(record.entryHash));
    if (!value) {
        return value.error();
    }
    if (value.value().size() > limits_.maxValueBytes ||
        value.value().size() > limits_.maxCacheBytes) {
        return Error{ErrorCode::ResourceExhausted,
                     "pinned value exceeds the resident value budget"};
    }
    if (hashContent(value.value()) != record.entryHash) {
        return Error{ErrorCode::HashMismatch, "pinned adapter blob digest mismatch"};
    }
    // Do not regress current resident metadata when a callback reads an older generation.
    return value;
}

Result<void> MemorySyncLoop::validateFrontierCommitments(
    const VersionVector& frontier,
    const std::map<NodeId, WriterHistoryCommitment>& commitments) const {
    if (frontier.empty() || commitments.empty() ||
        commitments.size() > limits_.maxTrackedIdentities ||
        frontier.counters().size() != commitments.size()) {
        return Error{ErrorCode::InvalidData,
                     "cold bootstrap frontier and commitments are incomplete"};
    }
    for (const auto& [writer, counter] : frontier.counters()) {
        const auto commitment = commitments.find(writer);
        if (writer.empty() || counter == 0 || commitment == commitments.end() ||
            commitment->second.counter != counter || !isSha256Digest(commitment->second.digest)) {
            return Error{ErrorCode::InvalidData, "cold bootstrap writer frontier is not committed"};
        }
    }
    return {};
}

Result<void> MemorySyncLoop::validateBootstrapWinner(
    const MemoryDelta& delta, const VersionVector& frontier,
    const std::map<NodeId, WriterHistoryCommitment>& commitments) {
    if (delta.record.schemaVersion != kAuthenticatedMemoryIndexSchemaVersion) {
        return Error{ErrorCode::Unauthorized,
                     "cold bootstrap requires authenticated winner envelopes"};
    }
    auto validated = validateDirectDelta(delta);
    if (!validated) {
        return validated.error();
    }
    const auto writer = commitments.find(delta.record.origin);
    if (writer == commitments.end() ||
        delta.record.vv.get(delta.record.origin) > writer->second.counter) {
        return Error{ErrorCode::InvalidData,
                     "cold bootstrap winner exceeds its committed writer frontier"};
    }
    for (const auto& [dependency, counter] : delta.record.vv.counters()) {
        if (counter == 0 || counter > frontier.get(dependency)) {
            return Error{ErrorCode::InvalidData,
                         "cold bootstrap winner exceeds the frozen causal frontier"};
        }
    }
    return {};
}

nlohmann::json
MemorySyncLoop::commitmentsJson(const std::map<NodeId, WriterHistoryCommitment>& commitments) {
    nlohmann::json commitmentJson = nlohmann::json::array();
    for (const auto& [writer, commitment] : commitments) {
        commitmentJson.push_back({{"writer_id", writer},
                                  {"counter", commitment.counter},
                                  {"digest", commitment.digest}});
    }
    return commitmentJson;
}

std::string MemorySyncLoop::coldBootstrapRoot(const ColdBootstrapSnapshot& snapshot) const {
    auto commitmentJson = commitmentsJson(snapshot.commitments);
    nlohmann::json winnerJson = nlohmann::json::array();
    std::vector<const MemoryDelta*> ordered;
    ordered.reserve(snapshot.winners.size());
    for (const auto& winner : snapshot.winners) {
        ordered.push_back(&winner);
    }
    std::ranges::sort(ordered, [](const MemoryDelta* lhs, const MemoryDelta* rhs) {
        return lhs->logicalKey < rhs->logicalKey;
    });
    for (const auto* winner : ordered) {
        const auto recordBytes = serialize(winner->record);
        winnerJson.push_back(
            {{"logical_key", winner->logicalKey},
             {"record_hash", hashContent(recordBytes)},
             {"payload_hash",
              winner->record.isTombstone() ? std::string{} : hashContent(winner->payload)},
             {"payload_size", winner->payload.size()}});
    }
    const std::string canonical = nlohmann::json{
        {"domain", "yams-cold-bootstrap-v1"},
        {"corpus_id", corpusId_},
        {"corpus_epoch", corpusEpoch_},
        {"frontier", snapshot.frontier},
        {"commitments", std::move(commitmentJson)},
        {"winners",
         std::move(winnerJson)}}.dump();
    return hashContent(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(canonical.data()), canonical.size()});
}

std::string MemorySyncLoop::coldBootstrapPrefix() const {
    const std::string scope = corpusId_ + ":" + std::to_string(corpusEpoch_) + ":" + nodeId_;
    return "state/bootstrap/" +
           hashContent(std::span<const std::byte>{reinterpret_cast<const std::byte*>(scope.data()),
                                                  scope.size()}) +
           "/";
}

std::string MemorySyncLoop::coldBootstrapJournalKey() const {
    return coldBootstrapPrefix() + "journal.json";
}

std::string MemorySyncLoop::coldBootstrapEntryKey(std::size_t index) const {
    return coldBootstrapPrefix() + "entries/" + std::to_string(index) + ".json";
}

std::string MemorySyncLoop::coldBootstrapPayloadKey(std::size_t index) const {
    return coldBootstrapPrefix() + "payloads/" + std::to_string(index) + ".bin";
}

Result<void> MemorySyncLoop::clearColdBootstrapStaging() {
    std::optional<std::string> cursor;
    std::size_t removed = 0;
    const auto maxStaged = limits_.maxMergedKeys > (std::numeric_limits<std::size_t>::max() - 1) / 2
                               ? std::numeric_limits<std::size_t>::max()
                               : limits_.maxMergedKeys * 2 + 1;
    for (;;) {
        auto listed = backend_->listPage(
            coldBootstrapPrefix(), cursor ? std::optional<std::string_view>{*cursor} : std::nullopt,
            limits_.maxIndexObjectsPerSync);
        if (!listed) {
            return listed.error();
        }
        auto page = std::move(listed.value());
        for (const auto& key : page.keys) {
            if (++removed > maxStaged) {
                return Error{ErrorCode::ResourceExhausted,
                             "cold bootstrap staging exceeds cleanup bound"};
            }
            if (auto erased = backend_->remove(key); !erased) {
                return erased.error();
            }
        }
        cursor = std::move(page.nextCursor);
        if (!cursor) {
            return {};
        }
    }
}

Result<void> MemorySyncLoop::clearColdBootstrapAfterCommit() {
    if (auto removed = backend_->remove(coldBootstrapJournalKey()); !removed) {
        return removed.error();
    }
    return clearColdBootstrapStaging();
}

Result<void> MemorySyncLoop::persistColdBootstrapJournal(const ColdBootstrapSnapshot& snapshot,
                                                         std::string_view witness) {
    nlohmann::json commitments = nlohmann::json::array();
    for (const auto& [writer, commitment] : snapshot.commitments) {
        commitments.push_back({{"writer_id", writer},
                               {"counter", commitment.counter},
                               {"digest", commitment.digest}});
    }
    auto artifact = nlohmann::json{{"schema_version", 1},
                                   {"corpus_id", corpusId_},
                                   {"corpus_epoch", corpusEpoch_},
                                   {"witness", std::string(witness)},
                                   {"frontier", snapshot.frontier},
                                   {"commitments", std::move(commitments)},
                                   {"record_count", snapshot.winners.size()},
                                   {"root_digest", snapshot.rootDigest},
                                   {"witness_key_id", snapshot.witnessSignature.keyId},
                                   {"witness_algorithm", snapshot.witnessSignature.algorithm},
                                   {"witness_signature", snapshot.witnessSignature.signature}};
    if (auto signedArtifact = signControlArtifact(artifact, "cold-bootstrap-journal-v1");
        !signedArtifact) {
        return signedArtifact.error();
    }
    const auto encoded = artifact.dump();
    if (encoded.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::ResourceExhausted, "cold bootstrap journal exceeds envelope bound"};
    }
    return backend_->store(coldBootstrapJournalKey(),
                           std::span<const std::byte>{
                               reinterpret_cast<const std::byte*>(encoded.data()), encoded.size()});
}

Result<ColdBootstrapSnapshot> MemorySyncLoop::loadColdBootstrapJournal(std::string& witness) {
    auto encoded = backend_->retrieve(coldBootstrapJournalKey());
    if (!encoded) {
        return encoded.error();
    }
    if (encoded.value().size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidData, "cold bootstrap journal exceeds bound"};
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.value().data()),
                                    encoded.value().size());
        const auto json = nlohmann::json::parse(text);
        if (auto authenticated = verifyControlArtifact(json, "cold-bootstrap-journal-v1");
            !authenticated) {
            return authenticated.error();
        }
        if (!json.is_object() || json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.at("corpus_id").get<std::string>() != corpusId_ ||
            json.at("corpus_epoch").get<std::uint64_t>() != corpusEpoch_ ||
            !json.at("commitments").is_array()) {
            return Error{ErrorCode::InvalidData, "cold bootstrap journal identity is invalid"};
        }
        witness = json.at("witness").get<std::string>();
        ColdBootstrapSnapshot snapshot;
        snapshot.frontier = json.at("frontier").get<VersionVector>();
        snapshot.rootDigest = json.at("root_digest").get<std::string>();
        snapshot.witnessSignature =
            DetachedWriterSignature{.writerId = witness,
                                    .keyId = json.at("witness_key_id").get<std::string>(),
                                    .algorithm = json.at("witness_algorithm").get<std::string>(),
                                    .signature = json.at("witness_signature").get<std::string>()};
        const auto recordCount = json.at("record_count").get<std::size_t>();
        if (witness.empty() || !isSha256Digest(snapshot.rootDigest) ||
            recordCount > limits_.maxMergedKeys) {
            return Error{ErrorCode::InvalidData, "cold bootstrap journal violates bounds"};
        }
        for (const auto& entry : json.at("commitments")) {
            const auto writer = entry.at("writer_id").get<std::string>();
            WriterHistoryCommitment commitment{.counter = entry.at("counter").get<std::uint64_t>(),
                                               .digest = entry.at("digest").get<std::string>()};
            if (writer.empty() || commitment.counter == 0 || !isSha256Digest(commitment.digest) ||
                !snapshot.commitments.emplace(writer, std::move(commitment)).second) {
                return Error{ErrorCode::InvalidData,
                             "cold bootstrap journal commitment is invalid"};
            }
        }
        snapshot.winners.reserve(recordCount);
        for (std::size_t index = 0; index < recordCount; ++index) {
            auto recordBytes = backend_->retrieve(coldBootstrapEntryKey(index));
            if (!recordBytes || recordBytes.value().size() > limits_.maxEnvelopeBytes) {
                return Error{ErrorCode::InvalidData,
                             "cold bootstrap staged record is missing or oversized"};
            }
            auto record = deserialize(recordBytes.value());
            if (!record) {
                return record.error();
            }
            MemoryDelta delta{.logicalKey = record.value().logicalKey,
                              .record = std::move(record.value())};
            if (!delta.record.isTombstone()) {
                auto payload = backend_->retrieve(coldBootstrapPayloadKey(index));
                if (!payload) {
                    return payload.error();
                }
                delta.payload = std::move(payload.value());
            }
            snapshot.winners.push_back(std::move(delta));
        }
        return snapshot;
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid cold bootstrap journal: ") + error.what()};
    }
}

Result<DeltaApplyResult>
MemorySyncLoop::finalizeColdBootstrap(const ColdBootstrapSnapshot& snapshot,
                                      std::string_view witness) {
    if (witness.empty() || snapshot.witnessSignature.writerId != witness || !writerAuth_ ||
        snapshot.rootDigest != coldBootstrapRoot(snapshot) ||
        !writerAuth_->verifyDigest(snapshot.witnessSignature, "cold-bootstrap-v1",
                                   snapshot.rootDigest)) {
        return Error{ErrorCode::InvalidData,
                     "cold bootstrap journal root or witness signature mismatch"};
    }
    for (const auto& delta : snapshot.winners) {
        if (!delta.record.isTombstone()) {
            if (auto stored = backend_->store(blobKey(delta.record.entryHash), delta.payload);
                !stored) {
                return stored.error();
            }
        }
    }
    if (auto persisted = persistReplicationCheckpoint(snapshot.commitments, {}); !persisted) {
        return persisted.error();
    }
    for (const auto& delta : snapshot.winners) {
        const auto recordBytes = serialize(delta.record);
        const auto recordHash = hashContent(recordBytes);
        if (auto stored = backend_->store(indexKey(delta.logicalKey, recordHash), recordBytes);
            !stored) {
            return stored.error();
        }
    }
    historyCommitments_ = snapshot.commitments;
    version_ = snapshot.frontier;
    merged_.clear();
    cachedBlobs_.clear();
    cachedBytes_ = 0;
    deltaOperations_.clear();
    for (const auto& delta : snapshot.winners) {
        merged_[delta.logicalKey] = delta.record;
        auto validated = validateDirectDelta(delta);
        if (!validated) {
            return validated.error();
        }
        rememberDirectOperation(delta, validated.value());
        if (!delta.record.isTombstone()) {
            cachedBytes_ += delta.payload.size();
            cachedBlobs_[delta.record.entryHash] = delta.payload;
        }
        logicalClock_ = std::max(logicalClock_, delta.record.ts.logical);
    }
    // Cleanup is not a correctness boundary. Remove the journal first so a crash cannot
    // leave it referring to already-deleted staged entries; remaining entries are orphans.
    (void)clearColdBootstrapAfterCommit();
    return DeltaApplyResult{.received = snapshot.winners.size(),
                            .merged = snapshot.winners.size(),
                            .version = version_};
}

Result<void> MemorySyncLoop::recoverColdBootstrap() {
    if (recoveringColdBootstrap_) {
        return {};
    }
    auto exists = backend_->exists(coldBootstrapJournalKey());
    if (!exists) {
        return exists.error();
    }
    if (!exists.value()) {
        return {};
    }
    recoveringColdBootstrap_ = true;
    std::string witness;
    auto snapshot = loadColdBootstrapJournal(witness);
    if (!snapshot) {
        recoveringColdBootstrap_ = false;
        return snapshot.error();
    }
    if ((!historyCommitments_.empty() && historyCommitments_ != snapshot.value().commitments) ||
        (!version_.empty() && version_.counters() != snapshot.value().frontier.counters())) {
        recoveringColdBootstrap_ = false;
        return Error{ErrorCode::InvalidData,
                     "cold bootstrap journal conflicts with durable replication state"};
    }
    auto finalized = finalizeColdBootstrap(snapshot.value(), witness);
    recoveringColdBootstrap_ = false;
    if (!finalized) {
        return finalized.error();
    }
    return {};
}

Result<std::optional<MemoryDelta>>
MemorySyncLoop::loadLocalDelta(const std::string& key, const VersionVector& peerVersion) {
    return loadWriterDelta(key, nodeId_, peerVersion);
}

Result<std::optional<MemoryIndexRecord>>
MemorySyncLoop::loadWriterRecord(const std::string& key, std::string_view expectedOrigin,
                                 const VersionVector& peerVersion) {
    const std::string logicalKey = logicalKeyFromIndexKey(key);
    const std::string expectedRecordHash = recordHashFromIndexKey(key);
    if (logicalKey.empty() || !isSha256Digest(expectedRecordHash)) {
        return Error{ErrorCode::InvalidData, "invalid local direct-delta index key"};
    }
    auto fetched = backend_->retrieve(key);
    if (!fetched) {
        return fetched.error();
    }
    if (fetched.value().size() > limits_.maxEnvelopeBytes ||
        hashContent(fetched.value()) != expectedRecordHash) {
        return Error{ErrorCode::InvalidData,
                     "local direct-delta envelope failed integrity validation"};
    }
    auto record = deserialize(fetched.value());
    if (!record) {
        return record.error();
    }
    const NodeId originId(expectedOrigin);
    if (record.value().origin != originId ||
        record.value().vv.get(originId) <= peerVersion.get(originId)) {
        return std::optional<MemoryIndexRecord>{};
    }
    if (!record.value().hasValidIdentity(corpusId_, corpusEpoch_, logicalKey)) {
        return Error{ErrorCode::InvalidData,
                     "local direct-delta envelope has invalid causal identity"};
    }
    const bool authenticated =
        record.value().schemaVersion == kAuthenticatedMemoryIndexSchemaVersion;
    if (authenticated || (writerAuth_ && writerAuth_->required()) || runtimeTrust_) {
        const bool verified =
            (writerAuth_ && writerAuth_->verify(record.value())) ||
            (runtimeTrust_ && verifyRecordWithRuntimeTrust(*runtimeTrust_, writerAuth_, corpusId_,
                                                           corpusEpoch_, record.value()));
        if (!verified) {
            return Error{ErrorCode::Unauthorized,
                         "local direct-delta envelope failed writer authentication"};
        }
    }
    return std::optional<MemoryIndexRecord>{std::move(record.value())};
}

Result<std::optional<MemoryDelta>>
MemorySyncLoop::loadWriterDelta(const std::string& key, std::string_view expectedOrigin,
                                const VersionVector& peerVersion) {
    auto record = loadWriterRecord(key, expectedOrigin, peerVersion);
    if (!record) {
        return record.error();
    }
    if (!record.value()) {
        return std::optional<MemoryDelta>{};
    }
    const std::string logicalKey = logicalKeyFromIndexKey(key);
    std::vector<std::byte> payload;
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    if (!record.value()->isTombstone()) {
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        auto blob = backend_->retrieve(blobKey(record.value()->entryHash));
        if (!blob) {
            return blob.error();
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        if (blob.value().size() > limits_.maxValueBytes ||
            hashContent(blob.value()) != record.value()->entryHash) {
            return Error{ErrorCode::HashMismatch,
                         "local direct-delta payload failed integrity validation"};
        }
        payload = std::move(blob.value());
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
    return std::optional<MemoryDelta>{MemoryDelta{.logicalKey = logicalKey,
                                                  .record = std::move(*record.value()),
                                                  .payload = std::move(payload)}};
}

Result<MemorySyncLoop::ValidatedDelta>
MemorySyncLoop::validateDirectDelta(const MemoryDelta& delta) {
    if (auto valid = validateLogicalKey(delta.logicalKey); !valid) {
        return valid.error();
    }
    const auto& record = delta.record;
    if (!record.hasValidIdentity(corpusId_, corpusEpoch_, delta.logicalKey)) {
        return Error{ErrorCode::InvalidData, "direct delta has invalid causal identity"};
    }
    if (record.schemaVersion < kMemoryIndexSchemaVersion) {
        return Error{ErrorCode::NotSupported, "direct delta schema is unsupported"};
    }
    const bool authenticated = record.schemaVersion == kAuthenticatedMemoryIndexSchemaVersion;
    if (authenticated || (writerAuth_ && writerAuth_->required()) || runtimeTrust_) {
        const bool verified =
            (writerAuth_ && writerAuth_->verify(record)) ||
            (runtimeTrust_ && verifyRecordWithRuntimeTrust(*runtimeTrust_, writerAuth_, corpusId_,
                                                           corpusEpoch_, record));
        if (!verified) {
            recordAuthFailure();
            return Error{ErrorCode::Unauthorized, "direct delta writer authentication failed"};
        }
    }
    const bool invalidPayload = record.isTombstone()
                                    ? !delta.payload.empty()
                                    : (delta.payload.size() > limits_.maxValueBytes ||
                                       hashContent(delta.payload) != record.entryHash);
    if (invalidPayload) {
        return Error{ErrorCode::HashMismatch, "direct delta payload failed integrity validation"};
    }
    auto recordBytes = serialize(record);
    if (recordBytes.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidData, "direct delta envelope exceeds configured size limit"};
    }
    const std::string recordHash = hashContent(recordBytes);
    return ValidatedDelta{.recordBytes = std::move(recordBytes),
                          .recordHash = recordHash,
                          .fingerprint = {recordHash, delta.logicalKey}};
}

MemorySyncLoop::DirectDeltaDecision
MemorySyncLoop::classifyDirectDelta(const MemoryDelta& delta,
                                    const ValidatedDelta& validated) const {
    const auto& record = delta.record;
    const auto tracked = deltaOperations_.find(record.operationId);
    if (tracked != deltaOperations_.end() && tracked->second != validated.fingerprint) {
        return {DirectDeltaAction::Reject, "duplicate writer operation fork"};
    }
    const auto writerCounter = record.vv.get(record.origin);
    const auto currentWriterCounter = version_.get(record.origin);
    if (writerCounter <= currentWriterCounter) {
        return {DirectDeltaAction::Replay, {}};
    }
    if (writerCounter != currentWriterCounter + 1) {
        return {DirectDeltaAction::Reject, "direct delta has a causal writer gap"};
    }
    const bool missingDependency =
        std::ranges::any_of(record.vv.counters(), [&](const auto& counter) {
            return counter.first != record.origin && counter.second > version_.get(counter.first);
        });
    return missingDependency
               ? DirectDeltaDecision{DirectDeltaAction::Reject,
                                     "direct delta has an unresolved causal dependency"}
               : DirectDeltaDecision{DirectDeltaAction::Apply, {}};
}

Result<MemorySyncLoop::DirectWinnerPlan>
MemorySyncLoop::planDirectWinner(const MemoryDelta& delta) const {
    DirectWinnerPlan plan;
    if (committedStore_) {
        auto winner = committedWinner(delta.logicalKey);
        if (!winner && winner.error().code != ErrorCode::NotFound) {
            return winner.error();
        }
        plan.becomesWinner =
            !winner || resolveLww(delta.record, winner.value()) == LwwDecision::First;
        if (plan.becomesWinner && !delta.record.isTombstone() &&
            delta.payload.size() > limits_.maxCacheBytes) {
            return Error{ErrorCode::ResourceExhausted, "single direct value exceeds cache limit"};
        }
        return plan;
    }
    const auto winner = merged_.find(delta.logicalKey);
    plan.becomesWinner =
        winner == merged_.end() || resolveLww(delta.record, winner->second) == LwwDecision::First;
    std::size_t projectedCacheBytes = cachedBytes_;
    if (plan.becomesWinner && winner != merged_.end() && !winner->second.isTombstone() &&
        winner->second.entryHash != delta.record.entryHash) {
        const auto cached = cachedBlobs_.find(winner->second.entryHash);
        const bool shared = std::ranges::any_of(merged_, [&](const auto& entry) {
            return entry.first != delta.logicalKey &&
                   entry.second.entryHash == winner->second.entryHash;
        });
        if (cached != cachedBlobs_.end() && !shared) {
            projectedCacheBytes -= cached->second.size();
            plan.oldCachedHash = winner->second.entryHash;
        }
    }
    if (plan.becomesWinner && !delta.record.isTombstone() &&
        !cachedBlobs_.contains(delta.record.entryHash)) {
        projectedCacheBytes += delta.payload.size();
    }
    if (projectedCacheBytes > limits_.maxCacheBytes) {
        return Error{ErrorCode::ResourceExhausted, "direct delta exceeds configured cache limit"};
    }
    return plan;
}

Result<void> MemorySyncLoop::persistDirectDelta(const MemoryDelta& delta,
                                                const ValidatedDelta& validated) {
    if (!delta.record.isTombstone()) {
        auto exists = backend_->exists(blobKey(delta.record.entryHash));
        if (!exists) {
            return exists.error();
        }
        if (!exists.value()) {
            if (auto stored = backend_->store(blobKey(delta.record.entryHash), delta.payload);
                !stored) {
                return stored.error();
            }
        }
    }
    return backend_->store(indexKey(delta.logicalKey, validated.recordHash), validated.recordBytes);
}

void MemorySyncLoop::rememberDirectOperation(const MemoryDelta& delta,
                                             const ValidatedDelta& validated) {
    if (deltaOperations_.contains(delta.record.operationId)) {
        return;
    }
    if (deltaOperationOrder_.size() >= limits_.maxTrackedIdentities &&
        !deltaOperationOrder_.empty()) {
        deltaOperations_.erase(deltaOperationOrder_.front());
        deltaOperationOrder_.pop_front();
    }
    deltaOperations_[delta.record.operationId] = validated.fingerprint;
    deltaOperationOrder_.push_back(delta.record.operationId);
}

Result<bool> MemorySyncLoop::commitDirectDelta(const MemoryDelta& delta,
                                               const DirectWinnerPlan& plan) {
    if (committedStore_ && plan.becomesWinner) {
        if (auto selected = committedStore_->select(delta.record); !selected) {
            return selected.error();
        }
        cacheWinner(delta.logicalKey, delta.record, delta.payload);
        version_.merge(delta.record.vv);
        return true;
    }
    version_.merge(delta.record.vv);
    if (!plan.becomesWinner) {
        return false;
    }
    if (plan.oldCachedHash) {
        const auto cached = cachedBlobs_.find(*plan.oldCachedHash);
        if (cached != cachedBlobs_.end()) {
            cachedBytes_ -= cached->second.size();
            cachedBlobs_.erase(cached);
        }
    }
    if (!delta.record.isTombstone() && !cachedBlobs_.contains(delta.record.entryHash)) {
        cachedBytes_ += delta.payload.size();
        cachedBlobs_[delta.record.entryHash] = delta.payload;
    }
    merged_[delta.logicalKey] = delta.record;
    return true;
}

void MemorySyncLoop::quarantineDirectDelta(const MemoryDelta& delta, std::string reason,
                                           DeltaApplyResult& result) {
    const std::string identity = delta.logicalKey + "#" + delta.record.operationId;
    result.quarantined[identity] = reason;
    quarantined_[identity] = std::move(reason);
}

std::string_view MemorySyncLoop::readinessProbeName(EraseReadinessProbe probe) {
    switch (probe) {
        case EraseReadinessProbe::Explicit:
            return "explicit";
        case EraseReadinessProbe::MetadataAbsent:
            return "metadata_absent";
        case EraseReadinessProbe::ContentAbsent:
            return "content_absent";
    }
    return "invalid";
}

std::optional<EraseReadinessProbe> MemorySyncLoop::parseReadinessProbe(std::string_view name) {
    if (name == "explicit") {
        return EraseReadinessProbe::Explicit;
    }
    if (name == "metadata_absent") {
        return EraseReadinessProbe::MetadataAbsent;
    }
    if (name == "content_absent") {
        return EraseReadinessProbe::ContentAbsent;
    }
    return std::nullopt;
}

std::string MemorySyncLoop::eraseAuthorizationPayload(std::string_view tombstonePayload,
                                                      EraseReadinessProbe probe) const {
    return nlohmann::json::array({"yams-erase-authorization-v1", std::string(tombstonePayload),
                                  readinessProbeName(probe)})
        .dump();
}

std::size_t MemorySyncLoop::maxEraseOutboxBytes() const {
    return limits_.maxEnvelopeBytes > std::numeric_limits<std::size_t>::max() / 3U
               ? std::numeric_limits<std::size_t>::max()
               : limits_.maxEnvelopeBytes * 3U;
}

std::string MemorySyncLoop::eraseOutboxPrefix() const {
    const std::string identity =
        nlohmann::json::array({"yams-erase-outbox-v1", corpusId_, corpusEpoch_, nodeId_}).dump();
    return "outbox/erase-v1/" +
           hashContent(std::span<const std::byte>{
               reinterpret_cast<const std::byte*>(identity.data()), identity.size()}) +
           "/";
}

std::string MemorySyncLoop::eraseOutboxKey(std::string_view logicalKey) const {
    const std::string key(logicalKey);
    return eraseOutboxPrefix() + hashContent(std::span<const std::byte>{
                                     reinterpret_cast<const std::byte*>(key.data()), key.size()});
}

Result<MemorySyncLoop::EraseIntentState>
MemorySyncLoop::decodeEraseIntent(std::string_view key, std::span<const std::byte> encoded) {
    if (encoded.size() > maxEraseOutboxBytes()) {
        return Error{ErrorCode::InvalidData, "erase outbox entry exceeds configured limit"};
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.data()), encoded.size());
        const auto json = nlohmann::json::parse(text);
        if (json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.at("corpus_id").get<std::string>() != corpusId_ ||
            json.at("corpus_epoch").get<std::uint64_t>() != corpusEpoch_ ||
            json.at("node_id").get<std::string>() != nodeId_) {
            return Error{ErrorCode::InvalidData, "erase outbox identity is invalid"};
        }
        EraseIntentState intent;
        intent.logicalKey = json.at("logical_key").get<std::string>();
        intent.tombstonePayload = json.at("tombstone_payload").get<std::string>();
        const auto readiness = parseReadinessProbe(json.at("readiness_probe").get<std::string>());
        if (!readiness) {
            return Error{ErrorCode::InvalidData, "erase outbox readiness probe is invalid"};
        }
        intent.readinessProbe = *readiness;
        intent.ready = json.at("ready").get<bool>();
        if (auto valid = validateLogicalKey(intent.logicalKey);
            !valid || intent.tombstonePayload.size() > limits_.maxEnvelopeBytes ||
            eraseOutboxKey(intent.logicalKey) != key) {
            return Error{ErrorCode::InvalidData, "erase outbox key or payload is invalid"};
        }
        if (json.contains("authorization")) {
            intent.authorization = json.at("authorization").get<MemoryIndexRecord>();
            if (!intent.authorization->isTombstone() ||
                !intent.authorization->hasValidIdentity(corpusId_, corpusEpoch_,
                                                        intent.logicalKey) ||
                intent.authorization->origin != nodeId_ ||
                intent.authorization->tombstonePayload !=
                    eraseAuthorizationPayload(intent.tombstonePayload, intent.readinessProbe) ||
                !writerAuth_ || !writerAuth_->verify(*intent.authorization)) {
                return Error{ErrorCode::Unauthorized, "erase outbox authorization is invalid"};
            }
        }
        if (json.contains("record")) {
            intent.record = json.at("record").get<MemoryIndexRecord>();
            intent.recordHash = json.at("record_hash").get<std::string>();
            intent.preparedCommitment = WriterHistoryCommitment{
                .counter = json.at("prepared_commitment").at("counter").get<std::uint64_t>(),
                .digest = json.at("prepared_commitment").at("digest").get<std::string>()};
            const auto recordBytes = serialize(*intent.record);
            if (!intent.ready || !intent.record->isTombstone() ||
                intent.record->tombstonePayload != intent.tombstonePayload ||
                !intent.record->hasValidIdentity(corpusId_, corpusEpoch_, intent.logicalKey) ||
                intent.record->origin != nodeId_ ||
                intent.record->operationId !=
                    makeOperationId(nodeId_, intent.record->vv.get(nodeId_)) ||
                !isSha256Digest(intent.recordHash) ||
                intent.preparedCommitment.counter != intent.record->vv.get(nodeId_) ||
                !isSha256Digest(intent.preparedCommitment.digest) ||
                hashContent(recordBytes) != intent.recordHash ||
                recordBytes.size() > limits_.maxEnvelopeBytes) {
                return Error{ErrorCode::InvalidData, "prepared erase outbox envelope is invalid"};
            }
            const bool authenticated =
                intent.record->schemaVersion == kAuthenticatedMemoryIndexSchemaVersion;
            if ((authenticated || (writerAuth_ && writerAuth_->required())) &&
                (!writerAuth_ || !writerAuth_->verify(*intent.record))) {
                return Error{ErrorCode::Unauthorized,
                             "prepared erase outbox authentication failed"};
            }
        } else if (json.contains("record_hash") || json.contains("prepared_commitment") ||
                   intent.ready) {
            return Error{ErrorCode::InvalidData, "erase outbox preparation is incomplete"};
        }
        if (writerAuth_ && writerAuth_->required() && !intent.authorization) {
            return Error{ErrorCode::Unauthorized,
                         "erase outbox pending intent lacks writer authorization"};
        }
        return intent;
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid erase outbox entry: ") + error.what()};
    }
}

Result<void> MemorySyncLoop::storeEraseIntent(const EraseIntentState& intent) {
    nlohmann::json encoded{{"schema_version", 1},
                           {"corpus_id", corpusId_},
                           {"corpus_epoch", corpusEpoch_},
                           {"node_id", nodeId_},
                           {"logical_key", intent.logicalKey},
                           {"tombstone_payload", intent.tombstonePayload},
                           {"readiness_probe", readinessProbeName(intent.readinessProbe)},
                           {"ready", intent.ready}};
    if (intent.authorization) {
        encoded["authorization"] = *intent.authorization;
    }
    if (intent.record) {
        encoded["record"] = *intent.record;
        encoded["record_hash"] = intent.recordHash;
        encoded["prepared_commitment"] = {{"counter", intent.preparedCommitment.counter},
                                          {"digest", intent.preparedCommitment.digest}};
    }
    const std::string bytes = encoded.dump();
    if (bytes.size() > maxEraseOutboxBytes()) {
        return Error{ErrorCode::ResourceExhausted, "erase outbox entry exceeds configured limit"};
    }
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    return backend_->store(
        eraseOutboxKey(intent.logicalKey),
        std::span<const std::byte>{reinterpret_cast<const std::byte*>(bytes.data()), bytes.size()});
}

Result<std::optional<MemorySyncLoop::EraseIntentState>>
MemorySyncLoop::loadEraseIntent(std::string_view logicalKey) {
    const auto key = eraseOutboxKey(logicalKey);
    auto exists = backend_->exists(key);
    if (!exists) {
        return exists.error();
    }
    if (!exists.value()) {
        return std::optional<EraseIntentState>{};
    }
    auto encoded = backend_->retrieve(key);
    if (!encoded) {
        return encoded.error();
    }
    auto decoded = decodeEraseIntent(key, encoded.value());
    if (!decoded) {
        return decoded.error();
    }
    return std::optional<EraseIntentState>{std::move(decoded.value())};
}

Result<std::vector<MemorySyncLoop::EraseIntentState>> MemorySyncLoop::loadEraseIntents() {
    auto listed = backend_->listPage(eraseOutboxPrefix(), std::nullopt, limits_.maxMergedKeys + 1U);
    if (!listed) {
        return listed.error();
    }
    if (listed.value().nextCursor || listed.value().keys.size() > limits_.maxMergedKeys) {
        return Error{ErrorCode::ResourceExhausted,
                     "erase outbox exceeds configured retained-intent bound"};
    }
    std::vector<EraseIntentState> intents;
    intents.reserve(listed.value().keys.size());
    for (const auto& key : listed.value().keys) {
        auto encoded = backend_->retrieve(key);
        if (!encoded) {
            return encoded.error();
        }
        auto decoded = decodeEraseIntent(key, encoded.value());
        if (!decoded) {
            return decoded.error();
        }
        intents.push_back(std::move(decoded.value()));
    }
    return intents;
}

Result<MemoryIndexRecord> MemorySyncLoop::prepareEraseRecord(std::string_view logicalKey,
                                                             std::string_view tombstonePayload) {
    if (writerQuarantined(nodeId_)) {
        return Error{ErrorCode::InvalidState, "quarantined writer cannot erase"};
    }
    if (auto committed = requireLocalHistoryCommitment(); !committed) {
        return committed.error();
    }
    auto nextVersion = version_;
    if (!nextVersion.increment(nodeId_)) {
        return Error{ErrorCode::InvalidState, "memory sync writer counter exhausted"};
    }
    MemoryIndexRecord record;
    record.ts.physicalMs = nowMs();
    record.ts.logical = logicalClock_ + 1;
    record.origin = nodeId_;
    record.vv = std::move(nextVersion);
    record.corpusId = corpusId_;
    record.corpusEpoch = corpusEpoch_;
    record.operationId = makeOperationId(nodeId_, record.vv.get(nodeId_));
    record.logicalKey = logicalKey;
    record.recordKind = std::string(kMemoryTombstoneRecordKind);
    record.tombstonePayload = tombstonePayload;
    if (writerAuth_) {
        if (auto signedRecord = writerAuth_->sign(record); !signedRecord) {
            return signedRecord.error();
        }
    }
    const auto bytes = serialize(record);
    if (bytes.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidArgument,
                     "memory sync tombstone envelope exceeds configured limit"};
    }
    return record;
}

Result<WriterHistoryCommitment>
MemorySyncLoop::preparedEraseCommitment(const MemoryIndexRecord& record,
                                        std::string_view recordHash) const {
    const auto prior = historyCommitments_.find(nodeId_);
    const auto previous =
        prior == historyCommitments_.end() ? WriterHistoryCommitment{} : prior->second;
    const auto counter = record.vv.get(nodeId_);
    if (counter != previous.counter + 1U) {
        return Error{ErrorCode::InvalidState,
                     "prepared erase does not extend local writer history"};
    }
    return WriterHistoryCommitment{
        .counter = counter, .digest = advanceHistory(nodeId_, previous, recordHash, counter)};
}

Result<void> MemorySyncLoop::commitPreparedErase(const EraseIntentState& intent) {
    if (!intent.ready || !intent.record || !isSha256Digest(intent.recordHash)) {
        return Error{ErrorCode::InvalidState, "erase intent is not prepared"};
    }
    const auto retainCommittedWinner = [&]() -> Result<void> {
        if (committedStore_) {
            auto winner = committedWinner(intent.logicalKey);
            if (!winner && winner.error().code != ErrorCode::NotFound) {
                return winner.error();
            }
            if (!winner || resolveLww(*intent.record, winner.value()) == LwwDecision::First) {
                if (auto selected = committedStore_->select(*intent.record); !selected) {
                    return selected.error();
                }
                cacheWinner(intent.logicalKey, *intent.record, {});
            }
            return {};
        }
        const auto winner = merged_.find(intent.logicalKey);
        if (winner == merged_.end() ||
            resolveLww(*intent.record, winner->second) == LwwDecision::First) {
            merged_[intent.logicalKey] = *intent.record;
        }
        return {};
    };
    const auto operation = operations_.find(intent.record->operationId);
    if (operation != operations_.end()) {
        if (operation->second != std::pair{intent.recordHash, intent.logicalKey}) {
            return Error{ErrorCode::InvalidState,
                         "prepared erase operation conflicts with committed history"};
        }
        const auto commitment = historyCommitments_.find(nodeId_);
        if (commitment == historyCommitments_.end() ||
            commitment->second.counter < intent.record->vv.get(nodeId_)) {
            return Error{ErrorCode::InvalidState,
                         "prepared erase index lacks a durable history commitment"};
        }
        if (auto retained = retainCommittedWinner(); !retained) {
            return retained.error();
        }
        return backend_->remove(eraseOutboxKey(intent.logicalKey));
    }
    const auto prior = historyCommitments_.find(nodeId_);
    const auto current =
        prior == historyCommitments_.end() ? WriterHistoryCommitment{} : prior->second;
    if (current.counter == intent.preparedCommitment.counter) {
        if (current != intent.preparedCommitment) {
            return Error{ErrorCode::HashMismatch,
                         "prepared erase commitment conflicts with durable history"};
        }
    } else if (current.counter + 1U == intent.preparedCommitment.counter) {
        auto expected = preparedEraseCommitment(*intent.record, intent.recordHash);
        if (!expected || expected.value() != intent.preparedCommitment) {
            return Error{ErrorCode::HashMismatch,
                         "prepared erase commitment does not extend durable history"};
        }
        auto next = historyCommitments_;
        next[nodeId_] = intent.preparedCommitment;
        if (auto indexed =
                storeHistoryEntry(*intent.record, intent.recordHash, intent.preparedCommitment);
            !indexed) {
            return indexed.error();
        }
        if (auto persisted = persistReplicationCheckpoint(next, durableQuarantinedWriters_);
            !persisted) {
            return persisted.error();
        }
        historyCommitments_ = std::move(next);
    } else {
        return Error{ErrorCode::InvalidState,
                     "prepared erase no longer extends local writer history"};
    }
    const auto recordBytes = serialize(*intent.record);
    if (auto ready = beforeRemoteWork(); !ready) {
        return ready.error();
    }
    if (auto stored = backend_->store(indexKey(intent.logicalKey, intent.recordHash), recordBytes);
        !stored) {
        return stored.error();
    }
    operations_[intent.record->operationId] = {intent.recordHash, intent.logicalKey};
    version_.merge(intent.record->vv);
    logicalClock_ = std::max(logicalClock_, intent.record->ts.logical);
    if (auto retained = retainCommittedWinner(); !retained) {
        return retained.error();
    }
    return backend_->remove(eraseOutboxKey(intent.logicalKey));
}

Result<void> MemorySyncLoop::replayReadyErasesAfterReconcile() {
    auto intents = loadEraseIntents();
    if (!intents) {
        return intents.error();
    }
    std::ranges::sort(
        intents.value(), [&](const EraseIntentState& lhs, const EraseIntentState& rhs) {
            const auto lhsCounter = lhs.record ? lhs.record->vv.get(nodeId_)
                                               : std::numeric_limits<std::uint64_t>::max();
            const auto rhsCounter = rhs.record ? rhs.record->vv.get(nodeId_)
                                               : std::numeric_limits<std::uint64_t>::max();
            return std::tuple{lhsCounter, lhs.logicalKey} < std::tuple{rhsCounter, rhs.logicalKey};
        });
    for (auto& intent : intents.value()) {
        if (!intent.ready || intent.readinessProbe != EraseReadinessProbe::Explicit) {
            continue;
        }
        if (auto committed = commitPreparedErase(intent); !committed) {
            return committed.error();
        }
    }
    return {};
}

Result<void> MemorySyncLoop::reconcileBeforeWrite(bool allowDeferredPreparedErase) {
    YAMS_ZONE_SCOPED_N("memory_sync.reconcile");
    Result<std::map<std::string, MemoryIndexRecord>> reconciled =
        backend_->isRemote() ? sync() : syncFully();
    if (!reconciled) {
        return reconciled.error();
    }
    if (auto replayed = replayReadyErasesAfterReconcile(); !replayed) {
        return replayed.error();
    }
    if (allowDeferredPreparedErase) {
        return {};
    }
    auto intents = loadEraseIntents();
    if (!intents) {
        return intents.error();
    }
    const bool deferredPrepared =
        std::ranges::any_of(intents.value(), [](const EraseIntentState& intent) {
            return intent.ready && intent.record &&
                   intent.readinessProbe != EraseReadinessProbe::Explicit;
        });
    return deferredPrepared
               ? Result<void>{Error{ErrorCode::InvalidState,
                                    "prepared document deletion requires local revalidation"}}
               : Result<void>{};
}

Result<void> MemorySyncLoop::checkWorkAdmission() const {
    if (control_.isCancelled && control_.isCancelled()) {
        return Error{ErrorCode::OperationCancelled, "memory sync reconciliation cancelled"};
    }
    if (backend_->isRemote() && control_.canAdmitRemoteWork && !control_.canAdmitRemoteWork()) {
        return Error{ErrorCode::ResourceExhausted,
                     "memory sync remote work denied by resource governor"};
    }
    return {};
}

Result<void> MemorySyncLoop::beforeRemoteWork() const {
    if (control_.isCancelled && control_.isCancelled()) {
        return Error{ErrorCode::OperationCancelled, "memory sync reconciliation cancelled"};
    }
    if (control_.cooperate) {
        if (auto ready = control_.cooperate(); !ready) {
            return ready.error();
        }
    }
    if (backend_->isRemote() && control_.canAdmitRemoteWork && !control_.canAdmitRemoteWork()) {
        return Error{ErrorCode::ResourceExhausted,
                     "memory sync remote work denied by resource governor"};
    }
    return {};
}

Result<void> MemorySyncLoop::beforeDirectIngress() const {
    if (control_.isCancelled && control_.isCancelled()) {
        return Error{ErrorCode::OperationCancelled, "memory sync direct ingress cancelled"};
    }
    if (control_.canAdmitRemoteWork && !control_.canAdmitRemoteWork()) {
        return Error{ErrorCode::ResourceExhausted,
                     "memory sync direct ingress denied by resource governor"};
    }
    return {};
}

std::string MemorySyncLoop::acknowledgementKey(std::string_view operationId,
                                               std::string_view peerId) {
    return "ack/" + escapeKeySegment(operationId) + "/" + escapeKeySegment(peerId);
}

std::string MemorySyncLoop::blobKey(std::string_view hash) {
    return std::string("blob/") + std::string(hash);
}

std::string MemorySyncLoop::indexKey(std::string_view logicalKey, std::string_view hash) {
    return std::string("index/") + std::string(logicalKey) + "/" + std::string(hash);
}

std::string MemorySyncLoop::logicalKeyFromIndexKey(std::string_view key) {
    constexpr std::string_view prefix = "index/";
    if (!key.starts_with(prefix)) {
        return {};
    }
    const auto rest = key.substr(prefix.size());
    const auto slash = rest.rfind('/');
    return slash == std::string_view::npos ? std::string(rest) : std::string(rest.substr(0, slash));
}

std::string MemorySyncLoop::recordHashFromIndexKey(std::string_view key) {
    const auto slash = key.rfind('/');
    if (slash == std::string_view::npos || slash + 1 >= key.size()) {
        return {};
    }
    return std::string(key.substr(slash + 1));
}

std::string MemorySyncLoop::historyScopeHash(std::string_view writerId) const {
    const std::string scope = nlohmann::json::array({"yams-history-counter-index-v1", corpusId_,
                                                     corpusEpoch_, std::string(writerId)})
                                  .dump();
    return hashContent(
        std::span<const std::byte>{reinterpret_cast<const std::byte*>(scope.data()), scope.size()});
}

std::string MemorySyncLoop::paddedCounter(std::uint64_t counter) {
    auto text = std::to_string(counter);
    text.insert(0, 20 - text.size(), '0');
    return text;
}

Result<void> MemorySyncLoop::signControlArtifact(nlohmann::json& artifact,
                                                 std::string_view domain) const {
    const bool required = writerAuth_ && writerAuth_->required();
    artifact["authenticated_writers"] = required;
    artifact["control_scope"] = controlScope_;
    artifact.erase("control_signature");
    if (!required) {
        return {};
    }
    const auto canonical = artifact.dump();
    const auto digest = hashContent(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(canonical.data()), canonical.size()});
    auto signature = writerAuth_->signDigest(domain, digest);
    if (!signature) {
        return signature.error();
    }
    artifact["control_signature"] = {{"writer_id", signature.value().writerId},
                                     {"key_id", signature.value().keyId},
                                     {"algorithm", signature.value().algorithm},
                                     {"signature", signature.value().signature}};
    return {};
}

Result<void> MemorySyncLoop::verifyControlArtifact(const nlohmann::json& artifact,
                                                   std::string_view domain,
                                                   bool requireLocalSigner) const {
    const bool required = writerAuth_ && writerAuth_->required();
    if (artifact.value("authenticated_writers", false) != required) {
        return Error{ErrorCode::InvalidData,
                     "control artifact writer-authentication mode mismatch"};
    }
    if (!required) {
        return {};
    }
    if (controlScope_.empty() || artifact.value("control_scope", std::string{}) != controlScope_) {
        return Error{ErrorCode::InvalidData,
                     "control artifact writer-authentication scope mismatch"};
    }
    try {
        const auto& encoded = artifact.at("control_signature");
        DetachedWriterSignature signature{.writerId = encoded.at("writer_id").get<std::string>(),
                                          .keyId = encoded.at("key_id").get<std::string>(),
                                          .algorithm = encoded.at("algorithm").get<std::string>(),
                                          .signature = encoded.at("signature").get<std::string>()};
        if (requireLocalSigner && signature.writerId != nodeId_) {
            return Error{ErrorCode::Unauthorized,
                         "control artifact was not signed by the local writer"};
        }
        auto unsignedArtifact = artifact;
        unsignedArtifact.erase("control_signature");
        const auto canonical = unsignedArtifact.dump();
        const auto digest = hashContent(std::span<const std::byte>{
            reinterpret_cast<const std::byte*>(canonical.data()), canonical.size()});
        if (!writerAuth_->verifyDigest(signature, domain, digest)) {
            return Error{ErrorCode::Unauthorized, "control artifact writer signature is invalid"};
        }
        return {};
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("control artifact signature is malformed: ") + error.what()};
    }
}

std::string MemorySyncLoop::historyEntryKey(std::string_view writerId,
                                            std::uint64_t counter) const {
    return "history/counter-v1/" + historyScopeHash(writerId) + "/" + paddedCounter(counter);
}

std::string MemorySyncLoop::historyMigrationStateKey(std::string_view writerId) const {
    return "history/migration-v1/" + historyScopeHash(writerId) + "/state";
}

std::string MemorySyncLoop::historyMigrationCandidateKey(std::string_view writerId,
                                                         std::uint64_t counter) const {
    return "history/migration-v1/" + historyScopeHash(writerId) + "/candidate/" +
           paddedCounter(counter);
}

Result<MemorySyncLoop::HistoryEntry> MemorySyncLoop::loadHistoryEntry(std::string_view writerId,
                                                                      std::uint64_t counter) const {
    auto encoded = backend_->retrieve(historyEntryKey(writerId, counter));
    if (!encoded) {
        return encoded.error();
    }
    if (encoded.value().size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidData, "writer counter entry exceeds envelope limit"};
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.value().data()),
                                    encoded.value().size());
        const auto json = nlohmann::json::parse(text);
        if (auto authenticated = verifyControlArtifact(json, "history-entry-v1", false);
            !authenticated) {
            return authenticated.error();
        }
        HistoryEntry entry{.writerId = json.at("writer_id").get<std::string>(),
                           .counter = json.at("counter").get<std::uint64_t>(),
                           .logicalKey = json.at("logical_key").get<std::string>(),
                           .recordHash = json.at("record_hash").get<std::string>(),
                           .prefixDigest = json.at("prefix_digest").get<std::string>()};
        if (json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.value("authenticated_writers", false) !=
                (writerAuth_ && writerAuth_->required()) ||
            entry.writerId != writerId || entry.counter != counter ||
            !isSha256Digest(entry.recordHash) || !isSha256Digest(entry.prefixDigest) ||
            !validateLogicalKey(entry.logicalKey).has_value()) {
            return Error{ErrorCode::InvalidData, "writer counter entry is inconsistent"};
        }
        return entry;
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid writer counter entry: ") + error.what()};
    }
}

Result<void> MemorySyncLoop::storeHistoryEntry(const MemoryIndexRecord& record,
                                               std::string_view recordHash,
                                               const WriterHistoryCommitment& commitment) {
    const auto counter = record.vv.get(record.origin);
    if (record.origin.empty() || counter == 0 || !isSha256Digest(recordHash) ||
        commitment.counter != counter || !isSha256Digest(commitment.digest) ||
        !validateLogicalKey(record.logicalKey).has_value()) {
        return Error{ErrorCode::InvalidData, "writer counter entry source is invalid"};
    }
    HistoryEntry expected{.writerId = record.origin,
                          .counter = counter,
                          .logicalKey = record.logicalKey,
                          .recordHash = std::string(recordHash),
                          .prefixDigest = commitment.digest};
    const auto key = historyEntryKey(record.origin, counter);
    auto exists = backend_->exists(key);
    if (!exists) {
        return exists.error();
    }
    if (exists.value()) {
        auto existing = loadHistoryEntry(record.origin, counter);
        if (!existing) {
            return existing.error();
        }
        if (existing.value().writerId != expected.writerId ||
            existing.value().counter != expected.counter ||
            existing.value().logicalKey != expected.logicalKey ||
            existing.value().recordHash != expected.recordHash ||
            existing.value().prefixDigest != expected.prefixDigest) {
            return Error{ErrorCode::InvalidData,
                         "writer counter entry conflicts with committed history"};
        }
        return {};
    }
    auto json = nlohmann::json{{"schema_version", 1},
                               {"writer_id", expected.writerId},
                               {"counter", expected.counter},
                               {"logical_key", expected.logicalKey},
                               {"record_hash", expected.recordHash},
                               {"prefix_digest", expected.prefixDigest}};
    if (auto signedArtifact = signControlArtifact(json, "history-entry-v1"); !signedArtifact) {
        return signedArtifact.error();
    }
    const auto text = json.dump();
    if (text.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::ResourceExhausted, "writer counter entry exceeds envelope limit"};
    }
    return backend_->store(key, std::span<const std::byte>{
                                    reinterpret_cast<const std::byte*>(text.data()), text.size()});
}

Result<void> MemorySyncLoop::storeHistoryMigrationState(std::string_view writerId,
                                                        const HistoryMigrationState& state) {
    auto json = nlohmann::json{{"schema_version", 1},
                               {"writer_id", writerId},
                               {"phase", state.phase},
                               {"cursor", state.cursor},
                               {"target_counter", state.targetCounter},
                               {"next_counter", state.nextCounter},
                               {"prefix_digest", state.prefixDigest}};
    if (auto signedArtifact = signControlArtifact(json, "history-migration-state-v1");
        !signedArtifact) {
        return signedArtifact.error();
    }
    const auto encoded = json.dump();
    return backend_->store(historyMigrationStateKey(writerId),
                           std::span<const std::byte>{
                               reinterpret_cast<const std::byte*>(encoded.data()), encoded.size()});
}

Result<std::optional<MemorySyncLoop::HistoryMigrationState>>
MemorySyncLoop::loadHistoryMigrationState(std::string_view writerId) const {
    auto exists = backend_->exists(historyMigrationStateKey(writerId));
    if (!exists) {
        return exists.error();
    }
    if (!exists.value()) {
        return std::optional<HistoryMigrationState>{};
    }
    auto encoded = backend_->retrieve(historyMigrationStateKey(writerId));
    if (!encoded) {
        return encoded.error();
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.value().data()),
                                    encoded.value().size());
        const auto json = nlohmann::json::parse(text);
        if (auto authenticated = verifyControlArtifact(json, "history-migration-state-v1", false);
            !authenticated) {
            return authenticated.error();
        }
        HistoryMigrationState state{.phase = json.at("phase").get<std::string>(),
                                    .cursor = json.at("cursor").get<std::string>(),
                                    .targetCounter = json.at("target_counter").get<std::uint64_t>(),
                                    .nextCounter = json.at("next_counter").get<std::uint64_t>(),
                                    .prefixDigest = json.at("prefix_digest").get<std::string>()};
        if (json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.at("writer_id").get<std::string>() != writerId ||
            json.value("authenticated_writers", false) !=
                (writerAuth_ && writerAuth_->required()) ||
            (state.phase != "scan" && state.phase != "finalize") || state.targetCounter == 0 ||
            state.nextCounter == 0 ||
            (state.nextCounter > 1 && !isSha256Digest(state.prefixDigest))) {
            return Error{ErrorCode::InvalidData, "history migration state is invalid"};
        }
        return std::optional<HistoryMigrationState>{std::move(state)};
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid history migration state: ") + error.what()};
    }
}

Result<void> MemorySyncLoop::storeHistoryMigrationCandidate(const HistoryEntry& candidate) {
    const auto key = historyMigrationCandidateKey(candidate.writerId, candidate.counter);
    auto exists = backend_->exists(key);
    if (!exists) {
        return exists.error();
    }
    auto json = nlohmann::json{{"schema_version", 1},
                               {"writer_id", candidate.writerId},
                               {"counter", candidate.counter},
                               {"logical_key", candidate.logicalKey},
                               {"record_hash", candidate.recordHash}};
    if (auto signedArtifact = signControlArtifact(json, "history-migration-candidate-v1");
        !signedArtifact) {
        return signedArtifact.error();
    }
    const auto encoded = json.dump();
    if (exists.value()) {
        auto prior = backend_->retrieve(key);
        if (!prior) {
            return prior.error();
        }
        try {
            const std::string_view priorText(reinterpret_cast<const char*>(prior.value().data()),
                                             prior.value().size());
            if (nlohmann::json::parse(priorText) != json) {
                return Error{ErrorCode::InvalidData,
                             "history migration found a writer counter fork"};
            }
            return {};
        } catch (const std::exception& error) {
            return Error{ErrorCode::InvalidData,
                         std::string("invalid history migration candidate: ") + error.what()};
        }
    }
    return backend_->store(
        key, std::span<const std::byte>{reinterpret_cast<const std::byte*>(encoded.data()),
                                        encoded.size()});
}

Result<MemorySyncLoop::HistoryEntry>
MemorySyncLoop::loadHistoryMigrationCandidate(std::string_view writerId,
                                              std::uint64_t counter) const {
    auto encoded = backend_->retrieve(historyMigrationCandidateKey(writerId, counter));
    if (!encoded) {
        return encoded.error();
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.value().data()),
                                    encoded.value().size());
        const auto json = nlohmann::json::parse(text);
        if (auto authenticated =
                verifyControlArtifact(json, "history-migration-candidate-v1", false);
            !authenticated) {
            return authenticated.error();
        }
        HistoryEntry candidate{.writerId = json.at("writer_id").get<std::string>(),
                               .counter = json.at("counter").get<std::uint64_t>(),
                               .logicalKey = json.at("logical_key").get<std::string>(),
                               .recordHash = json.at("record_hash").get<std::string>()};
        if (json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.value("authenticated_writers", false) !=
                (writerAuth_ && writerAuth_->required()) ||
            candidate.writerId != writerId || candidate.counter != counter ||
            !isSha256Digest(candidate.recordHash) ||
            !validateLogicalKey(candidate.logicalKey).has_value()) {
            return Error{ErrorCode::InvalidData, "history migration candidate is inconsistent"};
        }
        return candidate;
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid history migration candidate: ") + error.what()};
    }
}

Result<void> MemorySyncLoop::ensureHistoryEntries(std::string_view writerId,
                                                  std::uint64_t targetCounter, bool forceRebuild) {
    if (targetCounter == 0) {
        return {};
    }
    auto firstExists = backend_->exists(historyEntryKey(writerId, 1));
    if (!firstExists) {
        return firstExists.error();
    }
    auto lastExists = backend_->exists(historyEntryKey(writerId, targetCounter));
    if (!lastExists) {
        return lastExists.error();
    }
    if (!forceRebuild && firstExists.value() && lastExists.value()) {
        return {};
    }

    auto loadedState = loadHistoryMigrationState(writerId);
    if (!loadedState) {
        return loadedState.error();
    }
    HistoryMigrationState state =
        loadedState.value().value_or(HistoryMigrationState{.targetCounter = targetCounter});
    if (state.phase == "scan") {
        std::size_t observed = 0;
        std::size_t scannedBytes = 0;
        if (limits_.maxHistoryMigrationObjects == 0 || limits_.maxHistoryMigrationBytes == 0 ||
            limits_.maxEnvelopeBytes == 0) {
            return Error{ErrorCode::InvalidArgument,
                         "writer history migration bounds must be positive"};
        }
        while (observed < limits_.maxHistoryMigrationObjects) {
            const auto remaining = limits_.maxHistoryMigrationObjects - observed;
            const auto remainingBytes = limits_.maxHistoryMigrationBytes - scannedBytes;
            if (observed != 0 && remainingBytes < limits_.maxEnvelopeBytes) {
                if (auto saved = storeHistoryMigrationState(writerId, state); !saved) {
                    return saved.error();
                }
                return Error{ErrorCode::OperationInProgress,
                             "writer history migration scan is continuing"};
            }
            const auto recordsByBytes =
                std::max<std::size_t>(1, remainingBytes / limits_.maxEnvelopeBytes);
            const auto pageLimit =
                std::min({limits_.maxIndexObjectsPerSync, remaining, recordsByBytes});
            auto listed = backend_->listPage(
                "index/",
                state.cursor.empty() ? std::nullopt : std::optional<std::string_view>{state.cursor},
                pageLimit);
            if (!listed) {
                return listed.error();
            }
            auto page = std::move(listed.value());
            for (const auto& key : page.keys) {
                ++observed;
                const auto logicalKey = logicalKeyFromIndexKey(key);
                const auto recordHash = recordHashFromIndexKey(key);
                if (!logicalKey.empty() && isSha256Digest(recordHash)) {
                    auto encoded = backend_->retrieve(key);
                    if (encoded && encoded.value().size() <= limits_.maxEnvelopeBytes &&
                        hashContent(encoded.value()) == recordHash) {
                        if (encoded.value().size() > limits_.maxHistoryMigrationBytes) {
                            return Error{ErrorCode::ResourceExhausted,
                                         "one history envelope exceeds migration byte bound"};
                        }
                        scannedBytes += encoded.value().size();
                        auto record = deserialize(encoded.value());
                        if (record && record.value().origin == writerId &&
                            record.value().hasValidIdentity(corpusId_, corpusEpoch_, logicalKey)) {
                            const bool authenticated = record.value().schemaVersion ==
                                                       kAuthenticatedMemoryIndexSchemaVersion;
                            const bool requiresAuth = authenticated ||
                                                      (writerAuth_ && writerAuth_->required()) ||
                                                      runtimeTrust_ != nullptr;
                            const bool verified =
                                !requiresAuth ||
                                (writerAuth_ && writerAuth_->verify(record.value())) ||
                                (runtimeTrust_ && verifyRecordWithRuntimeTrust(
                                                      *runtimeTrust_, writerAuth_, corpusId_,
                                                      corpusEpoch_, record.value()));
                            if (verified) {
                                const auto counter = record.value().vv.get(std::string(writerId));
                                if (counter != 0 && counter <= state.targetCounter) {
                                    if (auto stored = storeHistoryMigrationCandidate(
                                            HistoryEntry{.writerId = std::string(writerId),
                                                         .counter = counter,
                                                         .logicalKey = logicalKey,
                                                         .recordHash = recordHash});
                                        !stored) {
                                        return stored.error();
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if (!page.nextCursor) {
                state.phase = "finalize";
                state.cursor.clear();
                state.nextCounter = 1;
                state.prefixDigest.clear();
                break;
            }
            state.cursor = *page.nextCursor;
        }
        if (auto saved = storeHistoryMigrationState(writerId, state); !saved) {
            return saved.error();
        }
        if (state.phase == "scan") {
            return Error{ErrorCode::OperationInProgress,
                         "writer history migration scan is continuing"};
        }
    }

    if (state.nextCounter > 1) {
        if (auto cleaned =
                backend_->remove(historyMigrationCandidateKey(writerId, state.nextCounter - 1));
            !cleaned) {
            return cleaned.error();
        }
    }
    std::size_t finalized = 0;
    WriterHistoryCommitment previous{.counter = state.nextCounter - 1,
                                     .digest = state.prefixDigest};
    while (state.nextCounter <= state.targetCounter &&
           finalized < limits_.maxHistoryMigrationObjects) {
        auto candidate = loadHistoryMigrationCandidate(writerId, state.nextCounter);
        if (!candidate) {
            return Error{ErrorCode::InvalidState,
                         "writer history migration found an incomplete prefix"};
        }
        const WriterHistoryCommitment commitment{
            .counter = state.nextCounter,
            .digest = advanceHistory(writerId, previous, candidate.value().recordHash,
                                     state.nextCounter)};
        const auto durable = historyCommitments_.find(std::string(writerId));
        if (state.nextCounter == state.targetCounter && durable != historyCommitments_.end() &&
            durable->second.counter == state.targetCounter && durable->second != commitment) {
            return Error{ErrorCode::HashMismatch,
                         "writer history migration differs from durable commitment"};
        }
        MemoryIndexRecord record;
        record.origin = writerId;
        record.logicalKey = candidate.value().logicalKey;
        record.vv.observe(std::string(writerId), state.nextCounter);
        if (auto stored = storeHistoryEntry(record, candidate.value().recordHash, commitment);
            !stored) {
            return stored.error();
        }
        const auto completedCounter = state.nextCounter;
        previous = commitment;
        ++state.nextCounter;
        state.prefixDigest = commitment.digest;
        if (auto saved = storeHistoryMigrationState(writerId, state); !saved) {
            return saved.error();
        }
        if (auto removed =
                backend_->remove(historyMigrationCandidateKey(writerId, completedCounter));
            !removed) {
            return removed.error();
        }
        ++finalized;
    }
    if (state.nextCounter <= state.targetCounter) {
        if (auto saved = storeHistoryMigrationState(writerId, state); !saved) {
            return saved.error();
        }
        return Error{ErrorCode::OperationInProgress,
                     "writer history migration finalization is continuing"};
    }
    if (auto removed = backend_->remove(historyMigrationStateKey(writerId)); !removed) {
        return removed.error();
    }
    return targetCounter == state.targetCounter
               ? Result<void>{}
               : Result<void>{Error{ErrorCode::OperationInProgress,
                                    "writer history migration target advanced"}};
}

std::string MemorySyncLoop::replicationCheckpointKey() const {
    const std::string identity =
        nlohmann::json::array({"yams-replication-state-v1", corpusId_, corpusEpoch_, nodeId_})
            .dump();
    const auto digest = hashContent(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(identity.data()), identity.size()});
    return "checkpoint/replication-state-v1/" + digest;
}

Result<void> MemorySyncLoop::ensureDurableQuarantineLoaded() {
    if (durableQuarantineLoaded_) {
        return recoverColdBootstrap();
    }
    const auto checkpointKey = replicationCheckpointKey();
    auto exists = backend_->exists(checkpointKey);
    if (!exists) {
        return exists.error();
    }
    if (!exists.value()) {
        durableQuarantineLoaded_ = true;
        return recoverColdBootstrap();
    }
    auto encoded = backend_->retrieve(checkpointKey);
    if (!encoded) {
        return encoded.error();
    }
    if (encoded.value().size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::InvalidData, "replication checkpoint exceeds limit"};
    }
    try {
        const std::string_view text(reinterpret_cast<const char*>(encoded.value().data()),
                                    encoded.value().size());
        const auto json = nlohmann::json::parse(text);
        if (auto authenticated = verifyControlArtifact(json, "replication-checkpoint-v1");
            !authenticated) {
            return authenticated.error();
        }
        if (json.at("schema_version").get<std::uint32_t>() != 1 ||
            json.at("corpus_id").get<std::string>() != corpusId_ ||
            json.at("corpus_epoch").get<std::uint64_t>() != corpusEpoch_ ||
            !json.at("quarantined_writers").is_array() || !json.at("commitments").is_array()) {
            return Error{ErrorCode::InvalidData, "replication checkpoint is invalid"};
        }
        std::map<std::string, std::string> quarantined;
        for (const auto& entry : json.at("quarantined_writers")) {
            const auto writer = entry.at("writer_id").get<std::string>();
            const auto source = entry.at("source_node_id").get<std::string>();
            if (writer.empty() || source.empty() || quarantined.contains(writer) ||
                quarantined.size() >= limits_.maxTrackedIdentities) {
                return Error{ErrorCode::InvalidData,
                             "replication checkpoint violates quarantine bounds"};
            }
            quarantined.emplace(writer, source);
        }
        std::map<NodeId, WriterHistoryCommitment> commitments;
        for (const auto& entry : json.at("commitments")) {
            const auto writer = entry.at("writer_id").get<std::string>();
            WriterHistoryCommitment commitment{.counter = entry.at("counter").get<std::uint64_t>(),
                                               .digest = entry.at("digest").get<std::string>()};
            if (writer.empty() || commitment.counter == 0 || !isSha256Digest(commitment.digest) ||
                commitments.contains(writer) ||
                commitments.size() >= limits_.maxTrackedIdentities) {
                return Error{ErrorCode::InvalidData,
                             "replication checkpoint violates commitment bounds"};
            }
            commitments.emplace(writer, std::move(commitment));
        }
        durableQuarantinedWriters_ = std::move(quarantined);
        historyCommitments_ = std::move(commitments);
        for (const auto& [writer, commitment] : historyCommitments_) {
            version_.observe(writer, commitment.counter);
        }
        durableQuarantineLoaded_ = true;
        removeQuarantinedWinners();
        return recoverColdBootstrap();
    } catch (const std::exception& error) {
        return Error{ErrorCode::InvalidData,
                     std::string("invalid replication checkpoint: ") + error.what()};
    }
}

Result<void> MemorySyncLoop::persistReplicationCheckpoint(
    const std::map<NodeId, WriterHistoryCommitment>& commitments,
    const std::map<std::string, std::string>& quarantinedWriters) {
    nlohmann::json quarantineJson = nlohmann::json::array();
    for (const auto& [writer, source] : quarantinedWriters) {
        quarantineJson.push_back({{"writer_id", writer}, {"source_node_id", source}});
    }
    auto commitmentJson = commitmentsJson(commitments);
    auto artifact = nlohmann::json{{"schema_version", 1},
                                   {"corpus_id", corpusId_},
                                   {"corpus_epoch", corpusEpoch_},
                                   {"quarantined_writers", std::move(quarantineJson)},
                                   {"commitments", std::move(commitmentJson)}};
    if (auto signedArtifact = signControlArtifact(artifact, "replication-checkpoint-v1");
        !signedArtifact) {
        return signedArtifact.error();
    }
    const std::string encoded = artifact.dump();
    if (encoded.size() > limits_.maxEnvelopeBytes) {
        return Error{ErrorCode::ResourceExhausted, "replication checkpoint exceeds envelope limit"};
    }
    return backend_->store(replicationCheckpointKey(),
                           std::span<const std::byte>{
                               reinterpret_cast<const std::byte*>(encoded.data()), encoded.size()});
}

std::string MemorySyncLoop::historySeed(std::string_view writerId) const {
    const std::string material = nlohmann::json::array({"yams-writer-history-v1", corpusId_,
                                                        corpusEpoch_, std::string(writerId)})
                                     .dump();
    return hashContent(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(material.data()), material.size()});
}

std::string MemorySyncLoop::advanceHistory(std::string_view writerId,
                                           const WriterHistoryCommitment& previous,
                                           std::string_view recordHash,
                                           std::uint64_t counter) const {
    const std::string prior = previous.counter == 0 ? historySeed(writerId) : previous.digest;
    const std::string material =
        nlohmann::json::array({"yams-writer-history-link-v1", std::string(writerId), counter, prior,
                               std::string(recordHash)})
            .dump();
    return hashContent(std::span<const std::byte>{
        reinterpret_cast<const std::byte*>(material.data()), material.size()});
}

Result<void> MemorySyncLoop::commitScannedHistory(const std::vector<ScanCandidate>& candidates) {
    auto next = historyCommitments_;
    std::vector<const ScanCandidate*> ordered;
    ordered.reserve(candidates.size());
    for (const auto& candidate : candidates) {
        ordered.push_back(&candidate);
    }
    std::ranges::sort(ordered, [](const ScanCandidate* lhs, const ScanCandidate* rhs) {
        return std::tuple{lhs->record.origin, lhs->record.vv.get(lhs->record.origin),
                          lhs->recordHash} < std::tuple{rhs->record.origin,
                                                        rhs->record.vv.get(rhs->record.origin),
                                                        rhs->recordHash};
    });
    for (const auto* candidate : ordered) {
        const auto& writer = candidate->record.origin;
        if (writerQuarantined(writer)) {
            continue;
        }
        if (forkedOperations_.contains(candidate->record.operationId)) {
            auto quarantined = quarantineWriter(writer, nodeId_,
                                                "duplicate writer operation fork in shared store");
            if (!quarantined) {
                return quarantined.error();
            }
            continue;
        }
        const auto counter = candidate->record.vv.get(writer);
        auto previous = next.contains(writer) ? next.at(writer) : WriterHistoryCommitment{};
        if (counter <= previous.counter) {
            continue;
        }
        if (counter != previous.counter + 1) {
            // Shared/legacy stores may retain only a later winner. Never manufacture a
            // full-history commitment from that frontier; leave it uncommitted so direct
            // equal-counter handshakes fail closed until bounded history/bootstrap repairs it.
            continue;
        }
        const WriterHistoryCommitment commitment{
            .counter = counter,
            .digest = advanceHistory(writer, previous, candidate->recordHash, counter)};
        if (auto indexed = storeHistoryEntry(candidate->record, candidate->recordHash, commitment);
            !indexed) {
            return indexed.error();
        }
        next[writer] = commitment;
    }
    for (const auto& [writer, _] : durableQuarantinedWriters_) {
        next.erase(writer);
    }
    if (next == historyCommitments_) {
        return {};
    }
    if (auto persisted = persistReplicationCheckpoint(next, durableQuarantinedWriters_);
        !persisted) {
        return persisted.error();
    }
    historyCommitments_ = std::move(next);
    return {};
}

Result<WriterHistoryCommitment>
MemorySyncLoop::computeHistoryCommitmentAt(std::string_view writerId, std::uint64_t targetCounter) {
    const auto current = historyCommitments_.find(std::string(writerId));
    if (current == historyCommitments_.end() || targetCounter == 0 ||
        targetCounter > current->second.counter) {
        return Error{ErrorCode::InvalidState, "requested writer history prefix is unavailable"};
    }
    if (targetCounter == current->second.counter) {
        return current->second;
    }
    if (auto indexed = ensureHistoryEntries(writerId, targetCounter); !indexed) {
        return indexed.error();
    }
    auto entry = loadHistoryEntry(writerId, targetCounter);
    if (!entry) {
        return entry.error();
    }
    WriterHistoryCommitment previous;
    if (targetCounter > 1) {
        auto prior = loadHistoryEntry(writerId, targetCounter - 1);
        if (!prior && prior.error().code == ErrorCode::NotFound) {
            if (auto rebuilt = ensureHistoryEntries(writerId, targetCounter, true); !rebuilt) {
                return rebuilt.error();
            }
            prior = loadHistoryEntry(writerId, targetCounter - 1);
        }
        if (!prior) {
            return prior.error();
        }
        previous = WriterHistoryCommitment{.counter = targetCounter - 1,
                                           .digest = prior.value().prefixDigest};
    }
    const auto expected =
        advanceHistory(writerId, previous, entry.value().recordHash, targetCounter);
    if (expected != entry.value().prefixDigest) {
        return Error{ErrorCode::HashMismatch,
                     "writer counter entry does not extend its durable prefix"};
    }
    return WriterHistoryCommitment{.counter = targetCounter, .digest = entry.value().prefixDigest};
}

Result<std::string> MemorySyncLoop::durableRecordHashAt(std::string_view writerId,
                                                        std::uint64_t counter) {
    if (auto indexed = ensureHistoryEntries(writerId, counter); !indexed) {
        return indexed.error();
    }
    auto entry = loadHistoryEntry(writerId, counter);
    if (!entry && entry.error().code == ErrorCode::NotFound) {
        if (auto rebuilt = ensureHistoryEntries(writerId, counter, true); !rebuilt) {
            return rebuilt.error();
        }
        entry = loadHistoryEntry(writerId, counter);
    }
    if (!entry) {
        return entry.error();
    }
    return entry.value().recordHash;
}

Result<void> MemorySyncLoop::requireLocalHistoryCommitment() const {
    const auto counter = version_.get(nodeId_);
    const auto commitment = historyCommitments_.find(nodeId_);
    if (counter == 0) {
        return commitment == historyCommitments_.end()
                   ? Result<void>{}
                   : Result<void>{Error{ErrorCode::InvalidState,
                                        "zero-counter writer has a history commitment"}};
    }
    if (commitment == historyCommitments_.end() || commitment->second.counter != counter ||
        !isSha256Digest(commitment->second.digest)) {
        return Error{ErrorCode::InvalidState,
                     "local writer history is incomplete; bootstrap is required"};
    }
    return {};
}

Result<void> MemorySyncLoop::commitRecordHistory(const MemoryIndexRecord& record,
                                                 std::string_view recordHash) {
    const auto& writer = record.origin;
    auto next = historyCommitments_;
    const auto previous = next.contains(writer) ? next.at(writer) : WriterHistoryCommitment{};
    const auto counter = record.vv.get(writer);
    if (counter != previous.counter + 1) {
        return Error{ErrorCode::InvalidState,
                     "record commitment does not extend contiguous history"};
    }
    next[writer] = WriterHistoryCommitment{
        .counter = counter, .digest = advanceHistory(writer, previous, recordHash, counter)};
    if (auto indexed = storeHistoryEntry(record, recordHash, next.at(writer)); !indexed) {
        return indexed.error();
    }
    if (auto persisted = persistReplicationCheckpoint(next, durableQuarantinedWriters_);
        !persisted) {
        return persisted.error();
    }
    historyCommitments_ = std::move(next);
    return {};
}

Result<void> MemorySyncLoop::commitDirectHistory(const MemoryDelta& delta,
                                                 const ValidatedDelta& validated) {
    return commitRecordHistory(delta.record, validated.recordHash);
}

Result<MemoryIndexRecord>
MemorySyncLoop::makeQuarantineInvalidation(std::string_view logicalKey,
                                           const MemoryIndexRecord& record) {
    if (record.isTombstone()) {
        return record;
    }
    std::vector<std::byte> payload;
    const auto cached = cachedBlobs_.find(record.entryHash);
    if (cached != cachedBlobs_.end()) {
        payload = cached->second;
    } else {
        auto loaded = backend_->retrieve(blobKey(record.entryHash));
        if (!loaded) {
            return loaded.error();
        }
        if (loaded.value().size() > limits_.maxValueBytes ||
            hashContent(loaded.value()) != record.entryHash) {
            return Error{ErrorCode::HashMismatch,
                         "quarantined winner payload failed integrity validation"};
        }
        payload = std::move(loaded.value());
    }

    const auto parsePayload = [&]<typename T>() -> Result<T> {
        try {
            const std::string_view text(reinterpret_cast<const char*>(payload.data()),
                                        payload.size());
            return nlohmann::json::parse(text).get<T>();
        } catch (const std::exception& error) {
            return Error{ErrorCode::InvalidData, error.what()};
        }
    };
    std::string tombstonePayload;
    const std::string documentPrefix = std::string(memoryStoreName(MemoryStore::Document)) + "/";
    const std::string embeddingPrefix = std::string(memoryStoreName(MemoryStore::Embedding)) + "/";
    const std::string nodePrefix = std::string(memoryStoreName(MemoryStore::TopologyNode)) + "/";
    const std::string edgePrefix = std::string(memoryStoreName(MemoryStore::TopologyEdge)) + "/";
    const std::string blobPrefix = std::string(memoryStoreName(MemoryStore::ContentBlob)) + "/";
    if (logicalKey.starts_with(documentPrefix)) {
        auto decoded = parsePayload.template operator()<MetadataDocumentRecord>();
        if (!decoded) {
            return decoded.error();
        }
        tombstonePayload = decoded.value().contentHash.empty() ? decoded.value().documentId
                                                               : decoded.value().contentHash;
    } else if (logicalKey.starts_with(embeddingPrefix)) {
        auto decoded = parsePayload.template operator()<EmbeddingRecord>();
        if (!decoded) {
            return decoded.error();
        }
        tombstonePayload = decoded.value().chunkId;
    } else if (logicalKey.starts_with(nodePrefix)) {
        auto decoded = parsePayload.template operator()<TopologyNodeRecord>();
        if (!decoded) {
            return decoded.error();
        }
        tombstonePayload = decoded.value().nodeKey;
    } else if (logicalKey.starts_with(edgePrefix)) {
        auto decoded = parsePayload.template operator()<TopologyEdgeRecord>();
        if (!decoded) {
            return decoded.error();
        }
        tombstonePayload = nlohmann::json(decoded.value()).dump();
    } else if (logicalKey.starts_with(blobPrefix)) {
        tombstonePayload = std::string(logicalKey.substr(blobPrefix.size()));
        if (!isSha256Digest(tombstonePayload)) {
            return Error{ErrorCode::InvalidData, "quarantined content-blob key is invalid"};
        }
    } else {
        tombstonePayload = std::string(logicalKey);
    }

    auto tombstone = record;
    tombstone.entryHash.clear();
    tombstone.recordKind = std::string(kMemoryTombstoneRecordKind);
    tombstone.tombstonePayload = std::move(tombstonePayload);
    return tombstone;
}

Result<void> MemorySyncLoop::captureQuarantineInvalidation(std::string_view logicalKey,
                                                           const MemoryIndexRecord& record) {
    const auto source = quarantineInvalidationSources_.find(std::string(logicalKey));
    if (source != quarantineInvalidationSources_.end() &&
        resolveLww(record, source->second) != LwwDecision::First) {
        return {};
    }
    auto tombstone = makeQuarantineInvalidation(logicalKey, record);
    if (!tombstone) {
        // The durable writer quarantine remains authoritative. A malformed payload could not
        // have passed the corresponding adapter's identity validation, so omit only that
        // downstream invalidation and continue reconstructing the remaining valid keys.
        return {};
    }
    quarantineInvalidationSources_[std::string(logicalKey)] = record;
    quarantineInvalidations_[std::string(logicalKey)] = std::move(tombstone.value());
    ++durableQuarantineGeneration_;
    return {};
}

void MemorySyncLoop::removeVisibleWinnersFrom(std::string_view writerId) {
    if (committedStore_) {
        (void)committedStore_->ban(writerId);
    }
    for (auto it = merged_.begin(); it != merged_.end();) {
        if (it->second.origin == writerId) {
            it = merged_.erase(it);
        } else {
            ++it;
        }
    }
    pruneUnreferencedCachedBlobs();
}

void MemorySyncLoop::removeQuarantinedWinners() {
    if (committedStore_) {
        for (const auto& [writer, reason] : durableQuarantinedWriters_) {
            (void)reason;
            (void)committedStore_->ban(writer);
        }
    }
    for (auto it = merged_.begin(); it != merged_.end();) {
        if (writerQuarantined(it->second.origin)) {
            it = merged_.erase(it);
        } else {
            ++it;
        }
    }
    pruneUnreferencedCachedBlobs();
}

void MemorySyncLoop::pruneUnreferencedCachedBlobs() {
    std::set<std::string> winningHashes;
    for (const auto& [_, record] : merged_) {
        if (!record.isTombstone()) {
            winningHashes.insert(record.entryHash);
        }
    }
    for (auto it = cachedBlobs_.begin(); it != cachedBlobs_.end();) {
        if (!winningHashes.contains(it->first)) {
            cachedBytes_ -= it->second.size();
            it = cachedBlobs_.erase(it);
        } else {
            ++it;
        }
    }
}

std::string MemorySyncLoop::hashContent(std::span<const std::byte> content) {
    crypto::SHA256Hasher hasher;
    hasher.init();
    hasher.update(content);
    return hasher.finalize();
}

std::vector<std::byte> MemorySyncLoop::serialize(const MemoryIndexRecord& record) {
    const std::string dump = nlohmann::json(record).dump();
    std::vector<std::byte> bytes(dump.size());
    std::memcpy(bytes.data(), dump.data(), dump.size());
    return bytes;
}

Result<MemoryIndexRecord> MemorySyncLoop::deserialize(std::span<const std::byte> bytes) {
    try {
        const std::string_view text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        return nlohmann::json::parse(text).get<MemoryIndexRecord>();
    } catch (const std::exception& e) {
        return Error{ErrorCode::InvalidData, e.what()};
    }
}

void MemorySyncLoop::quarantine(std::string_view key, std::string_view reason) {
    quarantined_[std::string(key)] = std::string(reason);
}

void MemorySyncLoop::recordAuthFailure() noexcept {
    if (authFailures_ < limits_.maxTrackedIdentities) {
        ++authFailures_;
    }
}

} // namespace yams::memory_sync
