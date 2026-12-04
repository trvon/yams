// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// Myers O(ND) unified diff fuzzer. Oracles:
// 1. Never crashes, aborts, or OOMs on arbitrary binary/UTF-8/CRLF/empty input.
// 2. When neither binary nor truncated, applyUnifiedDiffHunks(textA, diff) == textB byte-for-byte.
// 3. Symmetry: additions(A, B) == deletions(B, A) and deletions(A, B) == additions(B, A)
//    when neither direction is truncated.

#include <yams/diff/unified_diff.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace {

void fuzzRequire(bool condition) {
    if (!condition) {
        __builtin_trap();
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (data == nullptr || size == 0 || size > std::size_t{64} * 1024) {
        return 0;
    }

    // First byte selects contextLines in [0, 7] and split ratio
    const std::size_t contextLines = static_cast<std::size_t>(data[0] & 0x07U);
    const std::size_t payloadSize = size - 1;
    const std::size_t split =
        (payloadSize > 0) ? ((static_cast<std::size_t>(data[0] >> 3U) * payloadSize) / 32U) : 0;

    const char* payload = reinterpret_cast<const char*>(data + 1);
    const std::string_view textA(payload, split);
    const std::string_view textB(payload + split, payloadSize - split);

    yams::diff::UnifiedDiffOptions opts;
    opts.contextLines = contextLines;
    opts.maxLines = 4096;
    opts.maxEditDistance = 1024;
    opts.labelA = "a/fuzz";
    opts.labelB = "b/fuzz";

    const auto ab = yams::diff::computeUnifiedDiff(textA, textB, opts);
    const auto ba = yams::diff::computeUnifiedDiff(textB, textA, opts);

    fuzzRequire(ab.identical == (textA == textB));
    fuzzRequire(ba.identical == ab.identical);
    fuzzRequire(ab.binary == ba.binary);

    if (!ab.binary && !ab.truncated) {
        const auto patched = yams::diff::applyUnifiedDiffHunks(textA, ab);
        fuzzRequire(patched.has_value());
        fuzzRequire(patched.value() == textB);
    }

    if (!ba.binary && !ba.truncated) {
        const auto patchedRev = yams::diff::applyUnifiedDiffHunks(textB, ba);
        fuzzRequire(patchedRev.has_value());
        fuzzRequire(patchedRev.value() == textA);
    }

    if (!ab.binary && !ab.truncated && !ba.truncated) {
        fuzzRequire(ab.additions == ba.deletions);
        fuzzRequire(ab.deletions == ba.additions);
    }

    return 0;
}
