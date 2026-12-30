// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Grep trigram index (migration v45): per-document trigram sets of the bytes grep scans.

#include <spdlog/spdlog.h>

#include <yams/common/utf8_utils.h>
#include <yams/metadata/metadata_repository.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "result_helpers.hpp"
#include "transaction_helpers.hpp"

namespace yams::metadata {

using repository::beginTransactionWithRetry;
using repository::commitOrRollback;
using repository::rollbackIgnoringErrors;
using repository::scope_exit;

namespace {

// Length in bytes of the UTF-8 sequence starting with `lead`; 1 for anything malformed, which
// the caller has already replaced with valid text.
std::size_t utf8SequenceLength(unsigned char lead) {
    if (lead < 0x80)
        return 1;
    if ((lead >> 5) == 0x6)
        return 2;
    if ((lead >> 4) == 0xE)
        return 3;
    if ((lead >> 3) == 0x1E)
        return 4;
    return 1;
}

// Text as the trigram tokenizer must see it, for documents and literals alike. The tokenizer needs
// UTF-8, so invalid bytes are replaced; a valid literal cannot span one. The bundled SQLite
// trigram tokenizer also stops at a NUL code point, which would drop everything after the first
// NUL in an executable or archive, so NUL becomes a space. Literals get the same mapping, so the
// index still returns every document that contains them.
std::string_view trigramText(std::string_view bytes, std::string& storage) {
    auto text = common::ensureValidUtf8(bytes, storage);
    if (text.find('\0') == std::string_view::npos)
        return text;
    if (text.data() != storage.data())
        storage.assign(text);
    std::ranges::replace(storage, '\0', ' ');
    return storage;
}

// The FTS5 trigram tokenizer works on characters, so split the literal the same way.
void appendCharacterTrigrams(std::string_view text, std::set<std::string>& out) {
    std::vector<std::string_view> chars;
    for (std::size_t i = 0; i < text.size();) {
        const auto len =
            std::min(utf8SequenceLength(static_cast<unsigned char>(text[i])), text.size() - i);
        chars.push_back(text.substr(i, len));
        i += len;
    }
    for (std::size_t i = 0; i + 3 <= chars.size(); ++i) {
        std::string gram;
        gram.reserve(12);
        gram.append(chars[i]).append(chars[i + 1]).append(chars[i + 2]);
        out.insert(std::move(gram));
    }
}

std::string quoteFts5Term(std::string_view term) {
    std::string quoted = "\"";
    for (const char c : term) {
        if (c == '"')
            quoted += '"';
        quoted += c;
    }
    quoted += '"';
    return quoted;
}

} // namespace

bool MetadataRepository::grepTrigramIndexAvailable() {
    const int known = grepTrigramAvailable_.load(std::memory_order_acquire);
    if (known >= 0)
        return known == 1;
    auto present = executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        YAMS_TRY_UNWRAP(stmt, db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND "
                                         "name = 'grep_trigram_fts'"));
        YAMS_TRY_UNWRAP(row, stmt.step());
        return row;
    });
    const bool available = present && present.value();
    grepTrigramAvailable_.store(available ? 1 : 0, std::memory_order_release);
    return available;
}

bool MetadataRepository::grepTrigramHasCoverage() {
    const int known = grepTrigramHasCoverage_.load(std::memory_order_acquire);
    if (known >= 0) {
        return known == 1;
    }
    if (!grepTrigramIndexAvailable()) {
        grepTrigramHasCoverage_.store(0, std::memory_order_release);
        return false;
    }
    auto hasAny = executeReadQuery<bool>([&](Database& db) -> Result<bool> {
        YAMS_TRY_UNWRAP(stmt, db.prepare("SELECT 1 FROM grep_trigram_coverage LIMIT 1"));
        YAMS_TRY_UNWRAP(row, stmt.step());
        return row;
    });
    const bool covered = hasAny && hasAny.value();
    grepTrigramHasCoverage_.store(covered ? 1 : 0, std::memory_order_release);
    return covered;
}

Result<void> MetadataRepository::indexGrepTrigrams(int64_t documentId, std::string_view sha256Hash,
                                                   std::string_view bytes) {
    const GrepTrigramBatchEntry entry{documentId, sha256Hash, bytes};
    auto res = indexGrepTrigramsBatch(std::span<const GrepTrigramBatchEntry>(&entry, 1));
    if (!res)
        return res.error();
    return Result<void>();
}

Result<std::size_t>
MetadataRepository::indexGrepTrigramsBatch(std::span<const GrepTrigramBatchEntry> entries) {
    if (!grepTrigramIndexAvailable())
        return Error{ErrorCode::NotSupported, "grep trigram index unavailable"};
    if (entries.empty())
        return std::size_t{0};

    const auto now = std::chrono::duration_cast<std::chrono::seconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    return executeQuery<std::size_t>([&](Database& db) -> Result<std::size_t> {
        YAMS_TRY(beginTransactionWithRetry(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
        YAMS_TRY_UNWRAP(del, db.prepareCached("DELETE FROM grep_trigram_fts WHERE rowid = ?"));
        YAMS_TRY_UNWRAP(
            ins, db.prepareCached("INSERT INTO grep_trigram_fts(rowid, body) VALUES (?, ?)"));
        YAMS_TRY_UNWRAP(
            cov, db.prepareCached("INSERT OR REPLACE INTO grep_trigram_coverage "
                                  "(document_id, sha256_hash, indexed_time) VALUES (?, ?, ?)"));
        std::string storage;
        for (std::size_t i = 0; i < entries.size(); ++i) {
            const auto& entry = entries[i];
            if (i > 0) {
                YAMS_TRY(del->reset());
                YAMS_TRY(ins->reset());
                YAMS_TRY(cov->reset());
            }
            const auto text = trigramText(entry.bytes, storage);
            YAMS_TRY(del->bind(1, entry.documentId));
            YAMS_TRY(del->execute());
            YAMS_TRY(ins->bind(1, entry.documentId));
            YAMS_TRY(ins->bind(2, text));
            YAMS_TRY(ins->execute());
            YAMS_TRY(cov->bind(1, entry.documentId));
            YAMS_TRY(cov->bind(2, entry.sha256Hash));
            YAMS_TRY(cov->bind(3, static_cast<int64_t>(now)));
            YAMS_TRY(cov->execute());
        }
        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        grepTrigramHasCoverage_.store(1, std::memory_order_release);
        grepTrigramVersion_.fetch_add(1, std::memory_order_acq_rel);
        return entries.size();
    });
}

Result<void> MetadataRepository::removeGrepTrigrams(int64_t documentId) {
    if (!grepTrigramIndexAvailable())
        return Result<void>();
    return executeQuery<void>([&](Database& db) -> Result<void> {
        YAMS_TRY(beginTransactionWithRetry(db));
        auto rollback = scope_exit([&] { rollbackIgnoringErrors(db); });
        YAMS_TRY_UNWRAP(del, db.prepareCached("DELETE FROM grep_trigram_fts WHERE rowid = ?"));
        YAMS_TRY(del->bind(1, documentId));
        YAMS_TRY(del->execute());
        YAMS_TRY_UNWRAP(
            cov, db.prepareCached("DELETE FROM grep_trigram_coverage WHERE document_id = ?"));
        YAMS_TRY(cov->bind(1, documentId));
        YAMS_TRY(cov->execute());
        YAMS_TRY(commitOrRollback(db));
        rollback.dismiss();
        grepTrigramHasCoverage_.store(-1, std::memory_order_release);
        grepTrigramVersion_.fetch_add(1, std::memory_order_acq_rel);
        return Result<void>();
    });
}

Result<std::vector<IMetadataRepository::GrepTrigramPending>>
MetadataRepository::grepTrigramPending(std::size_t limit, int64_t maxBytes) {
    if (!grepTrigramIndexAvailable() || limit == 0)
        return std::vector<GrepTrigramPending>{};
    // Media and binary types are skipped by grep; anything else it may scan is worth indexing.
    // Indexing a document grep later skips costs only time; leaving out one it scans only
    // means that document keeps being scanned.
    return executeReadQuery<std::vector<GrepTrigramPending>>(
        [&](Database& db) -> Result<std::vector<GrepTrigramPending>> {
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(R"(
                SELECT d.id, d.sha256_hash, d.file_size FROM documents d
                LEFT JOIN grep_trigram_coverage c ON c.document_id = d.id
                WHERE (c.document_id IS NULL OR c.sha256_hash != d.sha256_hash)
                  AND d.file_size <= ?
                  AND d.mime_type NOT LIKE 'image/%' AND d.mime_type NOT LIKE 'video/%'
                  AND d.mime_type NOT LIKE 'audio/%'
                  AND d.mime_type NOT IN ('application/pdf', 'application/zip',
                                          'application/x-tar', 'application/x-gzip',
                                          'application/x-bzip2', 'application/octet-stream')
                ORDER BY d.file_size ASC, d.id ASC
                LIMIT ?
            )"));
            YAMS_TRY(stmt->bind(1, maxBytes));
            YAMS_TRY(stmt->bind(2, static_cast<int64_t>(limit)));
            std::vector<GrepTrigramPending> pending;
            while (true) {
                YAMS_TRY_UNWRAP(row, stmt->step());
                if (!row)
                    break;
                pending.push_back({stmt->getInt64(0), stmt->getString(1), stmt->getInt64(2)});
            }
            return pending;
        });
}

Result<std::unordered_map<int64_t, std::string>> MetadataRepository::grepTrigramCoverage() {
    if (!grepTrigramIndexAvailable())
        return std::unordered_map<int64_t, std::string>{};
    return executeReadQuery<std::unordered_map<int64_t, std::string>>(
        [&](Database& db) -> Result<std::unordered_map<int64_t, std::string>> {
            YAMS_TRY_UNWRAP(stmt, db.prepare("SELECT document_id, sha256_hash FROM "
                                             "grep_trigram_coverage"));
            std::unordered_map<int64_t, std::string> coverage;
            while (true) {
                YAMS_TRY_UNWRAP(row, stmt.step());
                if (!row)
                    break;
                coverage.emplace(stmt.getInt64(0), stmt.getString(1));
            }
            return coverage;
        });
}

Result<std::optional<std::vector<int64_t>>>
MetadataRepository::grepTrigramMatches(std::span<const std::string> literals) {
    std::set<std::string> grams;
    for (const auto& literal : literals) {
        std::string storage;
        appendCharacterTrigrams(trigramText(literal, storage), grams);
    }
    if (grams.empty() || !grepTrigramIndexAvailable())
        return std::optional<std::vector<int64_t>>{};
    std::string expression;
    for (const auto& gram : grams) {
        if (!expression.empty())
            expression += " AND ";
        expression += quoteFts5Term(gram);
    }
    return executeReadQuery<std::optional<std::vector<int64_t>>>(
        [&](Database& db) -> Result<std::optional<std::vector<int64_t>>> {
            YAMS_TRY_UNWRAP(stmt, db.prepareCached("SELECT rowid FROM grep_trigram_fts WHERE "
                                                   "grep_trigram_fts MATCH ?"));
            YAMS_TRY(stmt->reset());
            YAMS_TRY(stmt->clearBindings());
            YAMS_TRY(stmt->bind(1, expression));
            std::vector<int64_t> ids;
            while (true) {
                YAMS_TRY_UNWRAP(row, stmt->step());
                if (!row)
                    break;
                ids.push_back(stmt->getInt64(0));
            }
            return std::optional<std::vector<int64_t>>{std::move(ids)};
        });
}

Result<std::vector<int64_t>> MetadataRepository::grepTrigramUncoveredIds(std::size_t limit) {
    if (!grepTrigramIndexAvailable() || limit == 0)
        return std::vector<int64_t>{};

    const bool canCache = (!hasExpiresAt_ || getNextExpiryEpoch() == 0);
    auto tryCacheHit = [&](uint64_t seq, uint64_t ver) -> std::optional<std::vector<int64_t>> {
        std::lock_guard<std::mutex> lk(grepTrigramUncoveredCache_.mutex);
        if (grepTrigramUncoveredCache_.valid && grepTrigramUncoveredCache_.changeSeq == seq &&
            grepTrigramUncoveredCache_.trigramVersion == ver &&
            grepTrigramUncoveredCache_.limit == limit) {
            return grepTrigramUncoveredCache_.ids;
        }
        return std::nullopt;
    };

    if (canCache) {
        const uint64_t seqNow = metadataChangeCounter_.load(std::memory_order_seq_cst);
        const uint64_t verNow = grepTrigramVersion_.load(std::memory_order_acquire);
        if (auto hit = tryCacheHit(seqNow, verNow)) {
            return std::move(*hit);
        }
    }

    // Single-flight refresh coalescing: under concurrent grep + add, only one reader queries
    // SQLite after a changeSeq bump while peers reuse the freshly populated uncovered-ID vector.
    std::unique_lock<std::mutex> refreshLock(grepTrigramUncoveredCache_.refreshMutex,
                                             std::defer_lock);
    if (canCache) {
        refreshLock.lock();
    }
    const uint64_t seqBefore =
        canCache ? metadataChangeCounter_.load(std::memory_order_seq_cst) : 0;
    const uint64_t verBefore = canCache ? grepTrigramVersion_.load(std::memory_order_acquire) : 0;
    if (canCache) {
        if (auto hit = tryCacheHit(seqBefore, verBefore)) {
            return std::move(*hit);
        }
    }

    auto res =
        executeReadQuery<std::vector<int64_t>>([&](Database& db) -> Result<std::vector<int64_t>> {
            static constexpr const char* kSqlNoExpiry =
                "SELECT d.id FROM documents d "
                "LEFT JOIN grep_trigram_coverage c ON c.document_id = d.id "
                "WHERE (c.document_id IS NULL OR c.sha256_hash != d.sha256_hash) "
                "AND d.mime_type NOT LIKE 'image/%' AND d.mime_type NOT LIKE 'video/%' "
                "AND d.mime_type NOT LIKE 'audio/%' "
                "AND d.mime_type NOT IN ('application/pdf', 'application/zip', "
                "'application/x-tar', 'application/x-gzip', "
                "'application/x-bzip2', 'application/octet-stream') "
                "LIMIT ?";
            static constexpr const char* kSqlWithExpiry =
                "SELECT d.id FROM documents d "
                "LEFT JOIN grep_trigram_coverage c ON c.document_id = d.id "
                "WHERE (c.document_id IS NULL OR c.sha256_hash != d.sha256_hash) "
                "AND d.mime_type NOT LIKE 'image/%' AND d.mime_type NOT LIKE 'video/%' "
                "AND d.mime_type NOT LIKE 'audio/%' "
                "AND d.mime_type NOT IN ('application/pdf', 'application/zip', "
                "'application/x-tar', 'application/x-gzip', "
                "'application/x-bzip2', 'application/octet-stream') "
                "AND (d.expires_at IS NULL OR d.expires_at > ?) "
                "LIMIT ?";
            YAMS_TRY_UNWRAP(stmt, db.prepareCached(hasExpiresAt_ ? kSqlWithExpiry : kSqlNoExpiry));
            YAMS_TRY(stmt->reset());
            YAMS_TRY(stmt->clearBindings());
            int paramIdx = 1;
            if (hasExpiresAt_) {
                const auto nowEpoch = std::chrono::duration_cast<std::chrono::seconds>(
                                          std::chrono::system_clock::now().time_since_epoch())
                                          .count();
                YAMS_TRY(stmt->bind(paramIdx++, static_cast<int64_t>(nowEpoch)));
            }
            YAMS_TRY(stmt->bind(paramIdx, static_cast<int64_t>(limit)));
            std::vector<int64_t> ids;
            while (true) {
                YAMS_TRY_UNWRAP(row, stmt->step());
                if (!row)
                    break;
                ids.push_back(stmt->getInt64(0));
            }
            return ids;
        });

    constexpr std::size_t kMaxCachedUncoveredIds = 50000;
    if (canCache && res && res.value().size() <= kMaxCachedUncoveredIds &&
        metadataChangeCounter_.load(std::memory_order_seq_cst) == seqBefore &&
        grepTrigramVersion_.load(std::memory_order_acquire) == verBefore) {
        std::lock_guard<std::mutex> lk(grepTrigramUncoveredCache_.mutex);
        grepTrigramUncoveredCache_.changeSeq = seqBefore;
        grepTrigramUncoveredCache_.trigramVersion = verBefore;
        grepTrigramUncoveredCache_.limit = limit;
        grepTrigramUncoveredCache_.ids = res.value();
        grepTrigramUncoveredCache_.valid = true;
    }
    return res;
}

} // namespace yams::metadata
