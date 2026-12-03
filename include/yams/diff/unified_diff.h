// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>
#include <yams/core/types.h>

namespace yams::diff {

struct UnifiedDiffOptions {
    std::size_t contextLines = 3;
    std::size_t maxLines = 50000;
    std::size_t maxEditDistance = 8192;
    std::string labelA = "a";
    std::string labelB = "b";
};

struct DiffLine {
    enum class Kind { Context, Added, Removed };

    Kind kind = Kind::Context;
    std::string text;
    std::size_t oldLine = 0;
    std::size_t newLine = 0;
    bool hasNewline = true;
};

struct DiffHunk {
    std::size_t oldStart = 0;
    std::size_t oldCount = 0;
    std::size_t newStart = 0;
    std::size_t newCount = 0;
    std::vector<DiffLine> lines;
};

struct UnifiedDiffResult {
    bool identical = false;
    bool binary = false;
    bool truncated = false;
    std::size_t additions = 0;
    std::size_t deletions = 0;
    std::vector<DiffHunk> hunks;
    std::string unifiedText;
};

/// Returns true if the first 8 KiB of @p data contains a NUL byte.
bool isBinaryContent(std::string_view data);

/// Computes a bounded-memory Myers O(ND) unified diff between @p textA and @p textB.
UnifiedDiffResult computeUnifiedDiff(std::string_view textA, std::string_view textB,
                                     const UnifiedDiffOptions& opts = {});

/// Applies the structured hunks in @p diff to @p baseText and returns the reconstructed text.
Result<std::string> applyUnifiedDiffHunks(std::string_view baseText, const UnifiedDiffResult& diff);

} // namespace yams::diff
