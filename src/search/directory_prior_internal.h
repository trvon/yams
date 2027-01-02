// Copyright 2026 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::search::detail {

/// Immutable snapshot of directory structure and explicit path-tree tags used to compute
/// a zero-inference IDF lexical prior over directories during unscoped search.
struct DirectoryPriorIndex {
    struct DirEntry {
        std::string fullPath;
        int64_t docCount{0};
        std::unordered_set<std::string> tokens;
    };

    struct StringViewHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view sv) const noexcept {
            return std::hash<std::string_view>{}(sv);
        }
    };

    std::uint64_t changeSequence{0};
    std::vector<DirEntry> dirs;
    std::unordered_map<std::string, std::size_t, StringViewHash, std::equal_to<>> dirByPath;
    std::unordered_map<std::string, std::vector<std::size_t>> tokenToDirs;
    std::unordered_map<std::string, double> tokenIdf;
    bool hasExplicitTags{false};

    [[nodiscard]] bool isActive(std::size_t minDirs) const noexcept {
        if (dirs.empty()) {
            return false;
        }
        return hasExplicitTags || dirs.size() >= minDirs;
    }

    [[nodiscard]] static std::string normalizePath(std::string_view raw) {
        if (raw.empty()) {
            return {};
        }
        std::string out;
        out.reserve(raw.size());
        for (char c : raw) {
            out.push_back(c == '\\' ? '/' : c);
        }
        while (out.size() > 1 && out.back() == '/') {
            out.pop_back();
        }
        return out;
    }

    [[nodiscard]] static std::vector<std::string> tokenize(std::string_view text) {
        std::vector<std::string> out;
        std::unordered_set<std::string> seen;
        std::string cur;
        auto flush = [&]() {
            if (cur.size() >= 2 && seen.insert(cur).second) {
                out.push_back(cur);
            }
            cur.clear();
        };

        for (std::size_t i = 0; i < text.size(); ++i) {
            const unsigned char ch = static_cast<unsigned char>(text[i]);
            if (std::isalnum(ch) == 0) {
                flush();
                continue;
            }
            // Split camelCase boundaries (e.g. RepairService -> repair, service).
            if (!cur.empty() && std::isupper(ch) != 0) {
                const unsigned char prev = static_cast<unsigned char>(text[i - 1]);
                const bool prevLower = std::islower(prev) != 0;
                const bool nextLower = (i + 1 < text.size()) &&
                                       std::islower(static_cast<unsigned char>(text[i + 1])) != 0;
                if (prevLower || (std::isupper(prev) != 0 && nextLower)) {
                    flush();
                }
            }
            cur.push_back(static_cast<char>(std::tolower(ch)));
        }
        flush();
        return out;
    }

    /// Score all matching directories for a tokenized query via the inverted tokenToDirs index.
    /// Returns per-directory normalized scores in (0, 1] (max-normalized across all matching
    /// directories in the corpus so multi-word queries preserve full directory-prior leverage).
    [[nodiscard]] std::unordered_map<std::size_t, double>
    scoreMatchingDirs(const std::vector<std::string>& queryTokens) const {
        YAMS_ZONE_SCOPED_N("search::directory_prior::score_dirs");
        std::unordered_map<std::size_t, double> rawByDir;
        if (queryTokens.empty() || tokenToDirs.empty()) {
            return rawByDir;
        }
        double maxRaw = 0.0;
        for (const auto& qt : queryTokens) {
            auto postingIt = tokenToDirs.find(qt);
            if (postingIt == tokenToDirs.end()) {
                continue;
            }
            auto idfIt = tokenIdf.find(qt);
            const double idf = (idfIt != tokenIdf.end()) ? idfIt->second : 1.0;
            for (std::size_t dirIdx : postingIt->second) {
                double& acc = rawByDir[dirIdx];
                acc += idf;
                maxRaw = std::max(maxRaw, acc);
            }
        }
        if (maxRaw <= 0.0) {
            rawByDir.clear();
            return rawByDir;
        }
        for (auto& [_, score] : rawByDir) {
            score = std::clamp(score / maxRaw, 0.0, 1.0);
        }
        return rawByDir;
    }

    /// Best normalized directory prior score for a document across its directory and ancestors.
    [[nodiscard]] double scoreDocument(const std::unordered_map<std::size_t, double>& dirScores,
                                       std::string_view filePath) const {
        if (dirScores.empty() || dirByPath.empty() || filePath.empty()) {
            return 0.0;
        }
        std::string normBuf;
        std::string_view norm = filePath;
        if (filePath.find('\\') != std::string_view::npos ||
            (filePath.size() > 1 && filePath.back() == '/')) {
            normBuf = normalizePath(filePath);
            norm = normBuf;
        }
        double best = 0.0;
        std::size_t slash = norm.rfind('/');
        while (slash != std::string_view::npos) {
            std::string_view candidate =
                (slash == 0) ? std::string_view("/") : norm.substr(0, slash);
            if (auto it = dirByPath.find(candidate); it != dirByPath.end()) {
                if (auto sit = dirScores.find(it->second); sit != dirScores.end()) {
                    best = std::max(best, sit->second);
                }
            }
            if (slash == 0) {
                break;
            }
            slash = norm.rfind('/', slash - 1);
        }
        return best;
    }
};

[[nodiscard]] inline std::shared_ptr<const DirectoryPriorIndex>
buildDirectoryPriorIndex(metadata::MetadataRepository& repo, std::size_t maxDirs = 2048) {
    YAMS_ZONE_SCOPED_N("search::directory_prior::build");
    auto index = std::make_shared<DirectoryPriorIndex>();
    index->changeSequence = repo.getChangeSequence();

    auto dirsRes = repo.listPathTreeDirectoriesWithTags(maxDirs);
    if (!dirsRes || dirsRes.value().empty()) {
        return index;
    }

    auto rawEntries = std::move(dirsRes.value());
    int64_t maxDocCount = 0;
    for (auto& e : rawEntries) {
        e.fullPath = DirectoryPriorIndex::normalizePath(e.fullPath);
        maxDocCount = std::max(maxDocCount, e.docCount);
    }

    // Sort shorter paths first so ancestor explicit tags propagate cleanly to descendants.
    std::sort(rawEntries.begin(), rawEntries.end(),
              [](const metadata::DirectoryTagEntry& a, const metadata::DirectoryTagEntry& b) {
                  if (a.fullPath.size() != b.fullPath.size()) {
                      return a.fullPath.size() < b.fullPath.size();
                  }
                  return a.fullPath < b.fullPath;
              });

    std::unordered_map<std::string, std::vector<std::string>> explicitTagsByPath;
    for (const auto& e : rawEntries) {
        if (!e.tags.empty()) {
            explicitTagsByPath[e.fullPath] = e.tags;
            index->hasExplicitTags = true;
        }
    }

    struct RawDirTokens {
        std::string fullPath;
        int64_t docCount{0};
        std::unordered_set<std::string> structuralTokens;
        std::unordered_set<std::string> explicitTokens;
    };

    std::vector<RawDirTokens> kept;
    kept.reserve(rawEntries.size());
    std::unordered_map<std::string, std::size_t> structuralDf;

    for (const auto& e : rawEntries) {
        if (e.fullPath.empty() || e.fullPath == "/") {
            continue;
        }

        // Collect own + inherited explicit directory tags from ancestor nodes.
        std::unordered_set<std::string> inheritedExplicit;
        if (!explicitTagsByPath.empty()) {
            if (auto it = explicitTagsByPath.find(e.fullPath); it != explicitTagsByPath.end()) {
                for (const auto& tag : it->second) {
                    for (auto& tok : DirectoryPriorIndex::tokenize(tag)) {
                        inheritedExplicit.insert(std::move(tok));
                    }
                }
            }
            std::size_t slash = e.fullPath.rfind('/');
            while (slash != std::string::npos && slash > 0) {
                std::string ancestor = e.fullPath.substr(0, slash);
                if (auto it = explicitTagsByPath.find(ancestor); it != explicitTagsByPath.end()) {
                    for (const auto& tag : it->second) {
                        for (auto& tok : DirectoryPriorIndex::tokenize(tag)) {
                            inheritedExplicit.insert(std::move(tok));
                        }
                    }
                }
                slash = e.fullPath.rfind('/', slash - 1);
            }
        }

        // Skip root / near-root directories covering >40% of the corpus unless explicitly tagged.
        const bool tooBroadRoot = (maxDocCount > 0) && (e.docCount * 10 > maxDocCount * 4);
        if (tooBroadRoot && inheritedExplicit.empty()) {
            continue;
        }

        RawDirTokens entry;
        entry.fullPath = e.fullPath;
        entry.docCount = e.docCount;
        entry.explicitTokens = std::move(inheritedExplicit);
        for (auto& tok : DirectoryPriorIndex::tokenize(e.fullPath)) {
            if (entry.structuralTokens.insert(std::move(tok)).second) {
                // count df below after dedup
            }
        }
        for (const auto& tok : entry.structuralTokens) {
            structuralDf[tok]++;
        }
        kept.push_back(std::move(entry));
    }

    const std::size_t numDirs = kept.size();
    if (numDirs == 0) {
        return index;
    }

    // Drop ubiquitous structural prefix tokens (e.g. /Users/alice/repo/) appearing in >40% of dirs
    // while always keeping explicit user-supplied directory tags.
    std::unordered_map<std::string, std::size_t> finalDf;
    index->dirs.reserve(numDirs);
    index->dirByPath.reserve(numDirs);

    for (auto& raw : kept) {
        DirectoryPriorIndex::DirEntry dir;
        dir.fullPath = std::move(raw.fullPath);
        dir.docCount = raw.docCount;
        for (const auto& tok : raw.structuralTokens) {
            if (numDirs >= 4 && structuralDf[tok] * 10 > numDirs * 4) {
                continue;
            }
            dir.tokens.insert(tok);
        }
        for (const auto& tok : raw.explicitTokens) {
            dir.tokens.insert(tok);
        }
        for (const auto& tok : dir.tokens) {
            finalDf[tok]++;
        }
        const std::size_t idx = index->dirs.size();
        for (const auto& tok : dir.tokens) {
            index->tokenToDirs[tok].push_back(idx);
        }
        index->dirByPath.emplace(dir.fullPath, idx);
        index->dirs.push_back(std::move(dir));
    }

    const double denomN = static_cast<double>(std::max<std::size_t>(numDirs, 2));
    index->tokenIdf.reserve(finalDf.size());
    for (const auto& [tok, df] : finalDf) {
        index->tokenIdf.emplace(tok,
                                std::log((denomN + 1.0) / (static_cast<double>(df) + 1.0)) + 1.0);
    }

    return index;
}

} // namespace yams::search::detail
