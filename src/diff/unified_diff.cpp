// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/diff/unified_diff.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace yams::diff {

namespace {

constexpr std::size_t kBinaryProbeBytes = 8192;

struct RawLine {
    std::string_view text;
    bool hasNewline = true;

    bool operator==(const RawLine& other) const noexcept {
        return hasNewline == other.hasNewline && text == other.text;
    }
};

struct RawLineHash {
    std::size_t operator()(const RawLine& line) const noexcept {
        const std::size_t h = std::hash<std::string_view>{}(line.text);
        return h ^ (line.hasNewline ? static_cast<std::size_t>(0x9e3779b9U) : 0U);
    }
};

struct RawLineEq {
    bool operator()(const RawLine& lhs, const RawLine& rhs) const noexcept { return lhs == rhs; }
};

std::vector<RawLine> splitLines(std::string_view input, std::size_t maxLines = 0) {
    std::vector<RawLine> lines;
    if (input.empty()) {
        return lines;
    }

    const std::size_t stopAt =
        (maxLines > 0 && maxLines < std::numeric_limits<std::size_t>::max()) ? (maxLines + 1) : 0;

    std::size_t pos = 0;
    while (pos < input.size()) {
        if (stopAt > 0 && lines.size() >= stopAt) {
            break;
        }
        const std::size_t nl = input.find('\n', pos);
        if (nl == std::string_view::npos) {
            lines.push_back(RawLine{input.substr(pos), false});
            break;
        }
        lines.push_back(RawLine{input.substr(pos, nl - pos), true});
        pos = nl + 1;
    }
    return lines;
}

enum class EditOp : std::uint8_t { Equal, Delete, Insert };

struct MiddleSnake {
    std::size_t x0 = 0;
    std::size_t y0 = 0;
    std::size_t x1 = 0;
    std::size_t y1 = 0;
    std::size_t editDistance = 0;
};

class MyersLinearDiff {
public:
    MyersLinearDiff(std::span<const std::uint32_t> a, std::span<const std::uint32_t> b,
                    std::size_t maxEditDistance)
        : a_(a), b_(b), maxEditDistance_(maxEditDistance) {}

    bool runAppend(std::vector<EditOp>& ops) {
        truncated_ = false;
        diffRange(0, a_.size(), 0, b_.size(), maxEditDistance_, ops);
        return !truncated_;
    }

    bool truncated() const noexcept { return truncated_; }

private:
    std::span<const std::uint32_t> a_;
    std::span<const std::uint32_t> b_;
    std::size_t maxEditDistance_ = 0;
    bool truncated_ = false;
    std::vector<std::int64_t> vf_;
    std::vector<std::int64_t> vb_;

    std::optional<MiddleSnake> findMiddleSnake(std::size_t aOff, std::size_t aLen, std::size_t bOff,
                                               std::size_t bLen, std::size_t budget) {
        const std::int64_t n = static_cast<std::int64_t>(aLen);
        const std::int64_t m = static_cast<std::int64_t>(bLen);
        const std::int64_t delta = n - m;
        const bool odd = (delta & 1) != 0;

        const std::size_t clampedBudget = std::min<std::size_t>(budget, aLen + bLen);
        const std::size_t maxHalf = (clampedBudget / 2) + (clampedBudget & 1U);
        const std::size_t vSize = 2 * maxHalf + 3;
        if (vf_.size() < vSize) {
            vf_.resize(vSize);
            vb_.resize(vSize);
        }
        const std::int64_t off = static_cast<std::int64_t>(maxHalf + 1);

        for (std::int64_t d = 0; d <= static_cast<std::int64_t>(maxHalf); ++d) {
            // Forward step: diagonals k in [-d, d]
            for (std::int64_t k = -d; k <= d; k += 2) {
                std::int64_t x = 0;
                if (d == 0) {
                    x = 0;
                } else if (k == -d || (k != d && vf_[static_cast<std::size_t>(off + k - 1)] <
                                                     vf_[static_cast<std::size_t>(off + k + 1)])) {
                    x = vf_[static_cast<std::size_t>(off + k + 1)];
                } else {
                    x = vf_[static_cast<std::size_t>(off + k - 1)] + 1;
                }
                std::int64_t y = x - k;
                const std::int64_t x0 = x;
                const std::int64_t y0 = y;

                while (x < n && y < m &&
                       a_[aOff + static_cast<std::size_t>(x)] ==
                           b_[bOff + static_cast<std::size_t>(y)]) {
                    ++x;
                    ++y;
                }
                vf_[static_cast<std::size_t>(off + k)] = x;

                if (odd && d > 0) {
                    const std::int64_t c = k - delta;
                    if (c >= -(d - 1) && c <= (d - 1)) {
                        const std::int64_t rx = vb_[static_cast<std::size_t>(off + c)];
                        if (x >= rx) {
                            const std::size_t totalEdit = static_cast<std::size_t>(2 * d - 1);
                            if (totalEdit > budget) {
                                return std::nullopt;
                            }
                            return MiddleSnake{
                                static_cast<std::size_t>(x0),
                                static_cast<std::size_t>(y0),
                                static_cast<std::size_t>(x),
                                static_cast<std::size_t>(y),
                                totalEdit,
                            };
                        }
                    }
                }
            }

            // Reverse step: reverse diagonals c in [-d, d], where k = c + delta
            for (std::int64_t c = -d; c <= d; c += 2) {
                std::int64_t x = n;
                if (d == 0) {
                    x = n;
                } else if (c == -d) {
                    x = vb_[static_cast<std::size_t>(off + c + 1)] - 1;
                } else if (c == d) {
                    x = vb_[static_cast<std::size_t>(off + c - 1)];
                } else if (vb_[static_cast<std::size_t>(off + c + 1)] <=
                           vb_[static_cast<std::size_t>(off + c - 1)]) {
                    x = vb_[static_cast<std::size_t>(off + c + 1)] - 1;
                } else {
                    x = vb_[static_cast<std::size_t>(off + c - 1)];
                }
                const std::int64_t k = c + delta;
                std::int64_t y = x - k;
                const std::int64_t x1 = x;
                const std::int64_t y1 = y;

                while (x > 0 && y > 0 &&
                       a_[aOff + static_cast<std::size_t>(x - 1)] ==
                           b_[bOff + static_cast<std::size_t>(y - 1)]) {
                    --x;
                    --y;
                }
                vb_[static_cast<std::size_t>(off + c)] = x;

                if (!odd) {
                    if (k >= -d && k <= d) {
                        const std::int64_t fx = vf_[static_cast<std::size_t>(off + k)];
                        if (fx >= x) {
                            const std::size_t totalEdit = static_cast<std::size_t>(2 * d);
                            if (totalEdit > budget) {
                                return std::nullopt;
                            }
                            return MiddleSnake{
                                static_cast<std::size_t>(x),
                                static_cast<std::size_t>(y),
                                static_cast<std::size_t>(x1),
                                static_cast<std::size_t>(y1),
                                totalEdit,
                            };
                        }
                    }
                }
            }
        }

        return std::nullopt;
    }

    void diffRange(std::size_t aOff, std::size_t aLen, std::size_t bOff, std::size_t bLen,
                   std::size_t budget, std::vector<EditOp>& ops) {
        // Trim common prefix
        std::size_t prefix = 0;
        while (prefix < aLen && prefix < bLen && a_[aOff + prefix] == b_[bOff + prefix]) {
            ++prefix;
        }
        ops.insert(ops.end(), prefix, EditOp::Equal);
        aOff += prefix;
        aLen -= prefix;
        bOff += prefix;
        bLen -= prefix;

        // Trim common suffix
        std::size_t suffix = 0;
        while (suffix < aLen && suffix < bLen &&
               a_[aOff + aLen - 1 - suffix] == b_[bOff + bLen - 1 - suffix]) {
            ++suffix;
        }
        aLen -= suffix;
        bLen -= suffix;

        if (aLen == 0) {
            ops.insert(ops.end(), bLen, EditOp::Insert);
        } else if (bLen == 0) {
            ops.insert(ops.end(), aLen, EditOp::Delete);
        } else if (aLen == 1 && bLen == 1) {
            // Prefix/suffix trimming guarantees a_[aOff] != b_[bOff].
            ops.push_back(EditOp::Delete);
            ops.push_back(EditOp::Insert);
        } else {
            auto snake = findMiddleSnake(aOff, aLen, bOff, bLen, budget);
            if (!snake.has_value()) {
                truncated_ = true;
                ops.insert(ops.end(), aLen, EditOp::Delete);
                ops.insert(ops.end(), bLen, EditOp::Insert);
            } else {
                const auto& s = *snake;
                const bool degenerateLeft = (s.x0 == 0 && s.y0 == 0 && s.x1 == 0 && s.y1 == 0);
                const bool degenerateRight =
                    (s.x0 == aLen && s.y0 == bLen && s.x1 == aLen && s.y1 == bLen);
                if (degenerateLeft || degenerateRight) {
                    ops.insert(ops.end(), aLen, EditOp::Delete);
                    ops.insert(ops.end(), bLen, EditOp::Insert);
                } else {
                    const std::size_t leftBudget = (s.editDistance + 1) / 2;
                    const std::size_t rightBudget = s.editDistance / 2;
                    diffRange(aOff, s.x0, bOff, s.y0, leftBudget, ops);
                    const std::size_t snakeLen = s.x1 - s.x0;
                    ops.insert(ops.end(), snakeLen, EditOp::Equal);
                    diffRange(aOff + s.x1, aLen - s.x1, bOff + s.y1, bLen - s.y1, rightBudget, ops);
                }
            }
        }

        ops.insert(ops.end(), suffix, EditOp::Equal);
    }
};

struct IndexedOp {
    EditOp op = EditOp::Equal;
    std::size_t aIdx = 0; // 0-based index into a when op != Insert
    std::size_t bIdx = 0; // 0-based index into b when op != Delete
};

std::string formatUnifiedText(const std::vector<DiffHunk>& hunks, const UnifiedDiffOptions& opts) {
    if (hunks.empty()) {
        return {};
    }

    std::string out;
    out += "--- ";
    out += opts.labelA;
    out += '\n';
    out += "+++ ";
    out += opts.labelB;
    out += '\n';

    for (const auto& hunk : hunks) {
        out += "@@ -";
        out += std::to_string(hunk.oldStart);
        out += ',';
        out += std::to_string(hunk.oldCount);
        out += " +";
        out += std::to_string(hunk.newStart);
        out += ',';
        out += std::to_string(hunk.newCount);
        out += " @@\n";

        for (const auto& line : hunk.lines) {
            switch (line.kind) {
                case DiffLine::Kind::Context:
                    out += ' ';
                    break;
                case DiffLine::Kind::Added:
                    out += '+';
                    break;
                case DiffLine::Kind::Removed:
                    out += '-';
                    break;
            }
            out += line.text;
            out += '\n';
            if (!line.hasNewline) {
                out += "\\ No newline at end of file\n";
            }
        }
    }

    return out;
}

} // namespace

bool isBinaryContent(std::string_view data) {
    const std::size_t probeLen = std::min(data.size(), kBinaryProbeBytes);
    return data.substr(0, probeLen).find('\0') != std::string_view::npos;
}

UnifiedDiffResult computeUnifiedDiff(std::string_view textA, std::string_view textB,
                                     const UnifiedDiffOptions& opts) {
    UnifiedDiffResult result;

    if (isBinaryContent(textA) || isBinaryContent(textB)) {
        result.binary = true;
        result.identical = (textA == textB);
        if (!result.identical) {
            result.unifiedText =
                "Binary files " + opts.labelA + " and " + opts.labelB + " differ\n";
        }
        return result;
    }

    if (textA == textB) {
        result.identical = true;
        return result;
    }

    std::vector<RawLine> linesA = splitLines(textA, opts.maxLines);
    std::vector<RawLine> linesB = splitLines(textB, opts.maxLines);

    bool lineCapTruncated = false;
    if (opts.maxLines > 0 && (linesA.size() > opts.maxLines || linesB.size() > opts.maxLines)) {
        lineCapTruncated = true;
        if (linesA.size() > opts.maxLines) {
            linesA.resize(opts.maxLines);
        }
        if (linesB.size() > opts.maxLines) {
            linesB.resize(opts.maxLines);
        }
    }

    // Trim common prefix and suffix on RawLine views first so only the differing middle slices
    // need line interning and Myers O(ND) search.
    std::size_t prefix = 0;
    while (prefix < linesA.size() && prefix < linesB.size() && linesA[prefix] == linesB[prefix]) {
        ++prefix;
    }

    const std::size_t remA = linesA.size() - prefix;
    const std::size_t remB = linesB.size() - prefix;
    std::size_t suffix = 0;
    while (suffix < remA && suffix < remB &&
           linesA[linesA.size() - 1 - suffix] == linesB[linesB.size() - 1 - suffix]) {
        ++suffix;
    }

    const std::size_t midA = remA - suffix;
    const std::size_t midB = remB - suffix;

    std::vector<EditOp> rawOps;
    rawOps.reserve(linesA.size() + linesB.size());
    rawOps.insert(rawOps.end(), prefix, EditOp::Equal);

    bool myersTruncated = false;
    if (midA == 0) {
        rawOps.insert(rawOps.end(), midB, EditOp::Insert);
    } else if (midB == 0) {
        rawOps.insert(rawOps.end(), midA, EditOp::Delete);
    } else if (midA == 1 && midB == 1) {
        // Outer prefix/suffix trimming guarantees linesA[prefix] != linesB[prefix].
        rawOps.push_back(EditOp::Delete);
        rawOps.push_back(EditOp::Insert);
    } else {
        // Intern middle-slice lines into compact uint32_t IDs so Myers inner snake loops compare
        // integers instead of scanning strings byte-by-byte.
        std::unordered_map<RawLine, std::uint32_t, RawLineHash, RawLineEq> internTable;
        internTable.reserve(midA + midB);
        std::uint32_t nextId = 0;
        auto intern = [&](const RawLine& line) -> std::uint32_t {
            auto [it, inserted] = internTable.try_emplace(line, nextId);
            if (inserted) {
                ++nextId;
            }
            return it->second;
        };

        std::vector<std::uint32_t> idsA;
        idsA.reserve(midA);
        for (std::size_t i = 0; i < midA; ++i) {
            idsA.push_back(intern(linesA[prefix + i]));
        }

        std::vector<std::uint32_t> idsB;
        idsB.reserve(midB);
        for (std::size_t i = 0; i < midB; ++i) {
            idsB.push_back(intern(linesB[prefix + i]));
        }

        MyersLinearDiff differ(idsA, idsB, opts.maxEditDistance);
        differ.runAppend(rawOps);
        myersTruncated = differ.truncated();
    }

    rawOps.insert(rawOps.end(), suffix, EditOp::Equal);
    result.truncated = lineCapTruncated || myersTruncated;

    // Normalize every contiguous non-Equal run so all deletions ('-') precede additions ('+'),
    // matching git diff readability while preserving minimal edit distance and exact line order.
    for (std::size_t i = 0; i < rawOps.size();) {
        if (rawOps[i] == EditOp::Equal) {
            ++i;
            continue;
        }
        std::size_t runEnd = i;
        while (runEnd < rawOps.size() && rawOps[runEnd] != EditOp::Equal) {
            ++runEnd;
        }
        std::stable_partition(rawOps.begin() + static_cast<std::ptrdiff_t>(i),
                              rawOps.begin() + static_cast<std::ptrdiff_t>(runEnd),
                              [](EditOp op) { return op == EditOp::Delete; });
        i = runEnd;
    }

    // Build indexed edit script
    std::vector<IndexedOp> ops;
    ops.reserve(rawOps.size());
    std::size_t aCursor = 0;
    std::size_t bCursor = 0;
    for (EditOp op : rawOps) {
        if (op == EditOp::Equal) {
            ops.push_back(IndexedOp{op, aCursor, bCursor});
            ++aCursor;
            ++bCursor;
        } else if (op == EditOp::Delete) {
            ops.push_back(IndexedOp{op, aCursor, bCursor});
            ++aCursor;
            ++result.deletions;
        } else {
            ops.push_back(IndexedOp{op, aCursor, bCursor});
            ++bCursor;
            ++result.additions;
        }
    }

    // Group non-Equal runs into hunks with contextLines surrounding context
    const std::size_t ctx = opts.contextLines;
    const std::size_t totalOps = ops.size();
    std::size_t idx = 0;

    while (idx < totalOps) {
        while (idx < totalOps && ops[idx].op == EditOp::Equal) {
            ++idx;
        }
        if (idx >= totalOps) {
            break;
        }

        const std::size_t hunkStart = (idx > ctx) ? (idx - ctx) : 0;
        std::size_t hunkEnd = idx;

        while (idx < totalOps) {
            // Advance through changed ops
            while (idx < totalOps && ops[idx].op != EditOp::Equal) {
                ++idx;
            }
            hunkEnd = std::min(totalOps, idx + ctx);

            // Check if the next change is close enough to merge into this hunk
            std::size_t nextChange = idx;
            while (nextChange < totalOps && ops[nextChange].op == EditOp::Equal) {
                ++nextChange;
            }
            if (nextChange < totalOps && nextChange - idx <= 2 * ctx) {
                idx = nextChange;
                continue;
            }
            idx = hunkEnd;
            break;
        }

        DiffHunk hunk;
        hunk.lines.reserve(hunkEnd - hunkStart);
        std::size_t firstOldLine = 0;
        std::size_t firstNewLine = 0;

        for (std::size_t k = hunkStart; k < hunkEnd; ++k) {
            const auto& entry = ops[k];
            DiffLine line;
            if (entry.op == EditOp::Equal) {
                line.kind = DiffLine::Kind::Context;
                line.text = std::string(linesA[entry.aIdx].text);
                line.hasNewline = linesA[entry.aIdx].hasNewline;
                line.oldLine = entry.aIdx + 1;
                line.newLine = entry.bIdx + 1;
                if (firstOldLine == 0) {
                    firstOldLine = line.oldLine;
                }
                if (firstNewLine == 0) {
                    firstNewLine = line.newLine;
                }
                ++hunk.oldCount;
                ++hunk.newCount;
            } else if (entry.op == EditOp::Delete) {
                line.kind = DiffLine::Kind::Removed;
                line.text = std::string(linesA[entry.aIdx].text);
                line.hasNewline = linesA[entry.aIdx].hasNewline;
                line.oldLine = entry.aIdx + 1;
                line.newLine = 0;
                if (firstOldLine == 0) {
                    firstOldLine = line.oldLine;
                }
                ++hunk.oldCount;
            } else {
                line.kind = DiffLine::Kind::Added;
                line.text = std::string(linesB[entry.bIdx].text);
                line.hasNewline = linesB[entry.bIdx].hasNewline;
                line.oldLine = 0;
                line.newLine = entry.bIdx + 1;
                if (firstNewLine == 0) {
                    firstNewLine = line.newLine;
                }
                ++hunk.newCount;
            }
            hunk.lines.push_back(std::move(line));
        }

        if (hunk.oldCount == 0) {
            // Pure insertion: 0-based cursor before insertion matches GNU unified diff convention
            hunk.oldStart = ops[hunkStart].aIdx;
        } else {
            hunk.oldStart = firstOldLine;
        }

        if (hunk.newCount == 0) {
            hunk.newStart = ops[hunkStart].bIdx;
        } else {
            hunk.newStart = firstNewLine;
        }

        result.hunks.push_back(std::move(hunk));
    }

    result.unifiedText = formatUnifiedText(result.hunks, opts);
    return result;
}

Result<std::string> applyUnifiedDiffHunks(std::string_view baseText,
                                          const UnifiedDiffResult& diff) {
    if (diff.binary) {
        return Error{ErrorCode::InvalidArgument, "Cannot apply hunks from a binary diff"};
    }
    if (diff.identical || diff.hunks.empty()) {
        return std::string(baseText);
    }

    const std::vector<RawLine> baseLines = splitLines(baseText);
    std::string output;
    output.reserve(baseText.size());

    std::size_t oldIdx = 0;
    for (const auto& hunk : diff.hunks) {
        std::size_t targetIdx = 0;
        if (hunk.oldCount == 0) {
            targetIdx = hunk.oldStart;
        } else {
            if (hunk.oldStart == 0) {
                return Error{ErrorCode::InvalidArgument,
                             "Invalid hunk: oldStart is 0 with non-zero oldCount"};
            }
            targetIdx = hunk.oldStart - 1;
        }

        if (targetIdx < oldIdx || targetIdx > baseLines.size()) {
            return Error{ErrorCode::InvalidArgument, "Hunk position out of range"};
        }

        while (oldIdx < targetIdx) {
            output += baseLines[oldIdx].text;
            if (baseLines[oldIdx].hasNewline) {
                output += '\n';
            }
            ++oldIdx;
        }

        for (const auto& line : hunk.lines) {
            switch (line.kind) {
                case DiffLine::Kind::Context:
                    if (oldIdx >= baseLines.size() || baseLines[oldIdx].text != line.text ||
                        baseLines[oldIdx].hasNewline != line.hasNewline) {
                        return Error{ErrorCode::ValidationError,
                                     "Context line mismatch while applying diff hunk"};
                    }
                    output += line.text;
                    if (line.hasNewline) {
                        output += '\n';
                    }
                    ++oldIdx;
                    break;
                case DiffLine::Kind::Removed:
                    if (oldIdx >= baseLines.size() || baseLines[oldIdx].text != line.text ||
                        baseLines[oldIdx].hasNewline != line.hasNewline) {
                        return Error{ErrorCode::ValidationError,
                                     "Removed line mismatch while applying diff hunk"};
                    }
                    ++oldIdx;
                    break;
                case DiffLine::Kind::Added:
                    output += line.text;
                    if (line.hasNewline) {
                        output += '\n';
                    }
                    break;
            }
        }
    }

    while (oldIdx < baseLines.size()) {
        output += baseLines[oldIdx].text;
        if (baseLines[oldIdx].hasNewline) {
            output += '\n';
        }
        ++oldIdx;
    }

    return output;
}

} // namespace yams::diff
