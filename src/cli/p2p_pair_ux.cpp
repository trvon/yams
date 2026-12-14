// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/cli/p2p_pair_ux.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

#include <yams/common/fs_utils.h>
#include <yams/common/string_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/memory_sync/memory_sync_config.h>
#include <yams/memory_sync/pairing_uri.h>

#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#endif

namespace yams::cli {

namespace {

// ============================================================================
// Pure C++ ISO/IEC 18004 Byte-Mode QR Encoder (ECC Level L, Versions 1..22)
// ============================================================================

struct QrVersionSpec {
    int version;
    int totalCodewords;
    int ecPerBlock;
    int group1Blocks;
    int group1DataCodewords;
    int group2Blocks;
    int group2DataCodewords;

    [[nodiscard]] constexpr int totalDataCodewords() const noexcept {
        return group1Blocks * group1DataCodewords + group2Blocks * group2DataCodewords;
    }

    [[nodiscard]] constexpr int charCountBits() const noexcept { return version <= 9 ? 8 : 16; }

    [[nodiscard]] constexpr int maxByteCapacity() const noexcept {
        // 4-bit mode indicator + charCountBits + 8 * payloadBytes <= totalDataCodewords * 8
        const int headerBits = 4 + charCountBits();
        return (totalDataCodewords() * 8 - headerBits) / 8;
    }
};

constexpr std::array<QrVersionSpec, 22> kQrVersionsL = {{
    {1, 26, 7, 1, 19, 0, 0},        {2, 44, 10, 1, 34, 0, 0},       {3, 70, 15, 1, 55, 0, 0},
    {4, 100, 20, 1, 80, 0, 0},      {5, 134, 26, 1, 108, 0, 0},     {6, 172, 18, 2, 68, 0, 0},
    {7, 196, 20, 2, 78, 0, 0},      {8, 242, 24, 2, 97, 0, 0},      {9, 292, 30, 2, 116, 0, 0},
    {10, 346, 18, 2, 68, 2, 69},    {11, 404, 20, 4, 81, 0, 0},     {12, 466, 24, 2, 92, 2, 93},
    {13, 532, 26, 4, 107, 0, 0},    {14, 581, 30, 3, 115, 1, 116},  {15, 655, 22, 5, 87, 1, 88},
    {16, 733, 24, 5, 98, 1, 99},    {17, 815, 28, 1, 107, 5, 108},  {18, 901, 30, 5, 120, 1, 121},
    {19, 991, 28, 3, 113, 4, 114},  {20, 1085, 28, 3, 107, 5, 108}, {21, 1156, 28, 4, 116, 4, 117},
    {22, 1258, 28, 2, 111, 7, 112},
}};

std::vector<int> alignmentCenters(int version) {
    switch (version) {
        case 1:
            return {};
        case 2:
            return {6, 18};
        case 3:
            return {6, 22};
        case 4:
            return {6, 26};
        case 5:
            return {6, 30};
        case 6:
            return {6, 34};
        case 7:
            return {6, 22, 38};
        case 8:
            return {6, 24, 42};
        case 9:
            return {6, 26, 46};
        case 10:
            return {6, 28, 50};
        case 11:
            return {6, 30, 54};
        case 12:
            return {6, 32, 58};
        case 13:
            return {6, 34, 62};
        case 14:
            return {6, 26, 46, 66};
        case 15:
            return {6, 26, 48, 70};
        case 16:
            return {6, 26, 50, 74};
        case 17:
            return {6, 30, 54, 78};
        case 18:
            return {6, 30, 56, 82};
        case 19:
            return {6, 30, 58, 86};
        case 20:
            return {6, 34, 62, 90};
        case 21:
            return {6, 28, 50, 72, 94};
        case 22:
            return {6, 26, 50, 74, 98};
        default:
            return {};
    }
}

std::uint8_t gfMul(std::uint8_t a, std::uint8_t b) noexcept {
    std::uint8_t result = 0;
    for (int i = 0; i < 8; ++i) {
        if ((b & 1U) != 0U) {
            result ^= a;
        }
        const bool hi = (a & 0x80U) != 0U;
        a = static_cast<std::uint8_t>(a << 1U);
        if (hi) {
            a ^= 0x1DU; // x^8 + x^4 + x^3 + x^2 + 1 (0x11D)
        }
        b = static_cast<std::uint8_t>(b >> 1U);
    }
    return result;
}

std::vector<std::uint8_t> rsGeneratorPoly(int degree) {
    std::vector<std::uint8_t> poly(static_cast<std::size_t>(degree), 0);
    poly.back() = 1;
    std::uint8_t root = 1;
    for (int i = 0; i < degree; ++i) {
        for (std::size_t j = 0; j < poly.size(); ++j) {
            poly[j] = gfMul(poly[j], root);
            if (j + 1 < poly.size()) {
                poly[j] ^= poly[j + 1];
            }
        }
        root = gfMul(root, 0x02);
    }
    return poly;
}

std::vector<std::uint8_t> rsComputeRemainder(const std::vector<std::uint8_t>& data,
                                             const std::vector<std::uint8_t>& gen) {
    std::vector<std::uint8_t> rem(gen.size(), 0);
    for (std::uint8_t byte : data) {
        const std::uint8_t factor = static_cast<std::uint8_t>(byte ^ rem[0]);
        for (std::size_t i = 0; i + 1 < rem.size(); ++i) {
            rem[i] = rem[i + 1];
        }
        rem.back() = 0;
        for (std::size_t i = 0; i < gen.size(); ++i) {
            rem[i] ^= gfMul(gen[i], factor);
        }
    }
    return rem;
}

void appendBits(std::vector<bool>& bits, std::uint32_t value, int count) {
    for (int i = count - 1; i >= 0; --i) {
        bits.push_back(((value >> static_cast<unsigned>(i)) & 1U) != 0U);
    }
}

std::vector<std::uint8_t> encodeQrCodewords(std::string_view payload, const QrVersionSpec& spec) {
    std::vector<bool> bits;
    const int dataBitsCap = spec.totalDataCodewords() * 8;
    bits.reserve(static_cast<std::size_t>(dataBitsCap));

    // Byte mode indicator: 0100
    appendBits(bits, 0x4U, 4);
    appendBits(bits, static_cast<std::uint32_t>(payload.size()), spec.charCountBits());
    for (unsigned char ch : payload) {
        appendBits(bits, ch, 8);
    }

    // Terminator (up to 4 zero bits)
    const int terminatorBits = std::min(4, dataBitsCap - static_cast<int>(bits.size()));
    appendBits(bits, 0U, terminatorBits);

    // Pad to byte boundary
    while ((bits.size() % 8U) != 0U) {
        bits.push_back(false);
    }

    std::vector<std::uint8_t> dataCodewords;
    dataCodewords.reserve(static_cast<std::size_t>(spec.totalDataCodewords()));
    for (std::size_t i = 0; i < bits.size(); i += 8) {
        std::uint8_t byte = 0;
        for (std::size_t b = 0; b < 8; ++b) {
            byte = static_cast<std::uint8_t>((byte << 1U) | (bits[i + b] ? 1U : 0U));
        }
        dataCodewords.push_back(byte);
    }

    // Pad codewords alternating 0xEC, 0x11
    bool padToggle = true;
    while (static_cast<int>(dataCodewords.size()) < spec.totalDataCodewords()) {
        dataCodewords.push_back(padToggle ? 0xEC : 0x11);
        padToggle = !padToggle;
    }

    // Split into blocks and compute Reed-Solomon EC codewords
    const auto gen = rsGeneratorPoly(spec.ecPerBlock);
    std::vector<std::vector<std::uint8_t>> dataBlocks;
    std::vector<std::vector<std::uint8_t>> ecBlocks;
    std::size_t offset = 0;
    auto pushBlocks = [&](int count, int blockLen) {
        for (int b = 0; b < count; ++b) {
            std::vector<std::uint8_t> block(
                dataCodewords.begin() + static_cast<std::ptrdiff_t>(offset),
                dataCodewords.begin() + static_cast<std::ptrdiff_t>(offset + blockLen));
            offset += static_cast<std::size_t>(blockLen);
            ecBlocks.push_back(rsComputeRemainder(block, gen));
            dataBlocks.push_back(std::move(block));
        }
    };
    pushBlocks(spec.group1Blocks, spec.group1DataCodewords);
    pushBlocks(spec.group2Blocks, spec.group2DataCodewords);

    // Interleave data codewords, then EC codewords
    std::vector<std::uint8_t> finalCodewords;
    finalCodewords.reserve(static_cast<std::size_t>(spec.totalCodewords));
    const std::size_t maxDataLen =
        static_cast<std::size_t>(std::max(spec.group1DataCodewords, spec.group2DataCodewords));
    for (std::size_t i = 0; i < maxDataLen; ++i) {
        for (const auto& block : dataBlocks) {
            if (i < block.size()) {
                finalCodewords.push_back(block[i]);
            }
        }
    }
    for (std::size_t i = 0; i < static_cast<std::size_t>(spec.ecPerBlock); ++i) {
        for (const auto& ec : ecBlocks) {
            finalCodewords.push_back(ec[i]);
        }
    }
    return finalCodewords;
}

struct QrMatrix {
    int size{0};
    std::vector<std::uint8_t> modules;  // 0 = light, 1 = dark
    std::vector<std::uint8_t> function; // 1 = function/reserved module

    explicit QrMatrix(int sz)
        : size(sz), modules(static_cast<std::size_t>(sz * sz), 0),
          function(static_cast<std::size_t>(sz * sz), 0) {}

    [[nodiscard]] bool get(int x, int y) const noexcept {
        return modules[static_cast<std::size_t>(y * size + x)] != 0;
    }

    [[nodiscard]] bool isFunction(int x, int y) const noexcept {
        return function[static_cast<std::size_t>(y * size + x)] != 0;
    }

    void setFunction(int x, int y, bool dark) noexcept {
        if (x < 0 || y < 0 || x >= size || y >= size) {
            return;
        }
        const auto idx = static_cast<std::size_t>(y * size + x);
        modules[idx] = dark ? 1U : 0U;
        function[idx] = 1U;
    }

    void setData(int x, int y, bool dark) noexcept {
        modules[static_cast<std::size_t>(y * size + x)] = dark ? 1U : 0U;
    }
};

void drawFinder(QrMatrix& m, int cx, int cy) {
    for (int dy = -4; dy <= 4; ++dy) {
        for (int dx = -4; dx <= 4; ++dx) {
            const int x = cx + dx;
            const int y = cy + dy;
            if (x < 0 || y < 0 || x >= m.size || y >= m.size) {
                continue;
            }
            const int dist = std::max(std::abs(dx), std::abs(dy));
            const bool dark = (dist != 2 && dist != 4);
            m.setFunction(x, y, dark);
        }
    }
}

void drawAlignment(QrMatrix& m, int cx, int cy) {
    for (int dy = -2; dy <= 2; ++dy) {
        for (int dx = -2; dx <= 2; ++dx) {
            const int dist = std::max(std::abs(dx), std::abs(dy));
            m.setFunction(cx + dx, cy + dy, dist != 1);
        }
    }
}

void drawFormatBits(QrMatrix& m, int mask) {
    // ECC Level L = 01
    const int data = (0x01 << 3) | (mask & 0x07);
    int rem = data;
    for (int i = 0; i < 10; ++i) {
        rem = (rem << 1) ^ ((rem >> 9) * 0x537);
    }
    const int bits = ((data << 10) | rem) ^ 0x5412;

    for (int i = 0; i <= 5; ++i) {
        m.setFunction(8, i, ((bits >> i) & 1) != 0);
    }
    m.setFunction(8, 7, ((bits >> 6) & 1) != 0);
    m.setFunction(8, 8, ((bits >> 7) & 1) != 0);
    m.setFunction(7, 8, ((bits >> 8) & 1) != 0);
    for (int i = 9; i < 15; ++i) {
        m.setFunction(14 - i, 8, ((bits >> i) & 1) != 0);
    }

    for (int i = 0; i < 8; ++i) {
        m.setFunction(m.size - 1 - i, 8, ((bits >> i) & 1) != 0);
    }
    for (int i = 8; i < 15; ++i) {
        m.setFunction(8, m.size - 15 + i, ((bits >> i) & 1) != 0);
    }
    // Dark module
    m.setFunction(8, m.size - 8, true);
}

void drawVersionBits(QrMatrix& m, int version) {
    if (version < 7) {
        return;
    }
    int rem = version;
    for (int i = 0; i < 12; ++i) {
        rem = (rem << 1) ^ ((rem >> 11) * 0x1F25);
    }
    const int bits = (version << 12) | rem;
    for (int i = 0; i < 18; ++i) {
        const bool dark = ((bits >> i) & 1) != 0;
        const int a = m.size - 11 + (i % 3);
        const int b = i / 3;
        m.setFunction(a, b, dark);
        m.setFunction(b, a, dark);
    }
}

bool maskBit(int mask, int x, int y) noexcept {
    switch (mask) {
        case 0:
            return ((x + y) % 2) == 0;
        case 1:
            return (y % 2) == 0;
        case 2:
            return (x % 3) == 0;
        case 3:
            return ((x + y) % 3) == 0;
        case 4:
            return (((y / 2) + (x / 3)) % 2) == 0;
        case 5:
            return (((x * y) % 2) + ((x * y) % 3)) == 0;
        case 6:
            return ((((x * y) % 2) + ((x * y) % 3)) % 2) == 0;
        case 7:
            return ((((x + y) % 2) + ((x * y) % 3)) % 2) == 0;
        default:
            return false;
    }
}

void applyMask(QrMatrix& m, int mask) {
    for (int y = 0; y < m.size; ++y) {
        for (int x = 0; x < m.size; ++x) {
            if (!m.isFunction(x, y) && maskBit(mask, x, y)) {
                m.setData(x, y, !m.get(x, y));
            }
        }
    }
}

int evaluatePenalty(const QrMatrix& m) {
    int penalty = 0;

    // Rule 1: Adjacent modules in row/column of same color
    for (int y = 0; y < m.size; ++y) {
        bool runColor = m.get(0, y);
        int runLen = 1;
        for (int x = 1; x < m.size; ++x) {
            if (m.get(x, y) == runColor) {
                ++runLen;
                if (runLen == 5) {
                    penalty += 3;
                } else if (runLen > 5) {
                    ++penalty;
                }
            } else {
                runColor = m.get(x, y);
                runLen = 1;
            }
        }
    }
    for (int x = 0; x < m.size; ++x) {
        bool runColor = m.get(x, 0);
        int runLen = 1;
        for (int y = 1; y < m.size; ++y) {
            if (m.get(x, y) == runColor) {
                ++runLen;
                if (runLen == 5) {
                    penalty += 3;
                } else if (runLen > 5) {
                    ++penalty;
                }
            } else {
                runColor = m.get(x, y);
                runLen = 1;
            }
        }
    }

    // Rule 2: 2x2 blocks of same color
    for (int y = 0; y + 1 < m.size; ++y) {
        for (int x = 0; x + 1 < m.size; ++x) {
            const bool c = m.get(x, y);
            if (c == m.get(x + 1, y) && c == m.get(x, y + 1) && c == m.get(x + 1, y + 1)) {
                penalty += 3;
            }
        }
    }

    // Rule 3: Finder-like 1:1:3:1:1 patterns
    auto matchesFinderLike = [&](bool horiz, int fixed, int start) {
        static constexpr std::array<bool, 11> kPatA = {true, false, true,  true,  true, false,
                                                       true, false, false, false, false};
        static constexpr std::array<bool, 11> kPatB = {false, false, false, false, true, false,
                                                       true,  true,  true,  false, true};
        bool okA = true;
        bool okB = true;
        for (int k = 0; k < 11; ++k) {
            const bool v = horiz ? m.get(start + k, fixed) : m.get(fixed, start + k);
            if (v != kPatA[static_cast<std::size_t>(k)]) {
                okA = false;
            }
            if (v != kPatB[static_cast<std::size_t>(k)]) {
                okB = false;
            }
            if (!okA && !okB) {
                return false;
            }
        }
        return okA || okB;
    };
    for (int y = 0; y < m.size; ++y) {
        for (int x = 0; x + 10 < m.size; ++x) {
            if (matchesFinderLike(true, y, x)) {
                penalty += 40;
            }
        }
    }
    for (int x = 0; x < m.size; ++x) {
        for (int y = 0; y + 10 < m.size; ++y) {
            if (matchesFinderLike(false, x, y)) {
                penalty += 40;
            }
        }
    }

    // Rule 4: Balance of dark/light modules
    int darkCount = 0;
    for (int y = 0; y < m.size; ++y) {
        for (int x = 0; x < m.size; ++x) {
            if (m.get(x, y)) {
                ++darkCount;
            }
        }
    }
    const int total = m.size * m.size;
    const int k = std::abs(darkCount * 20 - total * 10) / total;
    penalty += k * 10;
    return penalty;
}

Result<QrMatrix> buildQrMatrix(std::string_view payload) {
    if (payload.empty()) {
        return Error{ErrorCode::InvalidArgument, "QR payload must not be empty"};
    }

    const QrVersionSpec* selected = nullptr;
    for (const auto& spec : kQrVersionsL) {
        if (payload.size() <= static_cast<std::size_t>(spec.maxByteCapacity())) {
            selected = &spec;
            break;
        }
    }
    if (selected == nullptr) {
        return Error{ErrorCode::InvalidArgument,
                     "QR payload exceeds Version 22 ECC-L byte capacity (1003 bytes)"};
    }

    const int version = selected->version;
    const int size = 17 + 4 * version;
    QrMatrix matrix(size);

    // Timing patterns
    for (int i = 0; i < size; ++i) {
        matrix.setFunction(6, i, (i % 2) == 0);
        matrix.setFunction(i, 6, (i % 2) == 0);
    }

    // Finder patterns + separators
    drawFinder(matrix, 3, 3);
    drawFinder(matrix, size - 4, 3);
    drawFinder(matrix, 3, size - 4);

    // Alignment patterns
    const auto centers = alignmentCenters(version);
    for (std::size_t i = 0; i < centers.size(); ++i) {
        for (std::size_t j = 0; j < centers.size(); ++j) {
            if ((i == 0 && j == 0) || (i == 0 && j + 1 == centers.size()) ||
                (i + 1 == centers.size() && j == 0)) {
                continue;
            }
            drawAlignment(matrix, centers[i], centers[j]);
        }
    }

    // Reserve format + version info areas before placing data bits
    drawFormatBits(matrix, 0);
    drawVersionBits(matrix, version);

    // Place data + EC bits in standard 2-column zigzag order
    const auto codewords = encodeQrCodewords(payload, *selected);
    std::size_t bitIndex = 0;
    const std::size_t totalBits = codewords.size() * 8U;
    for (int right = size - 1; right >= 1; right -= 2) {
        if (right == 6) {
            right = 5;
        }
        const bool upward = (((right + 1) & 2) == 0);
        for (int vert = 0; vert < size; ++vert) {
            const int y = upward ? (size - 1 - vert) : vert;
            for (int j = 0; j < 2; ++j) {
                const int x = right - j;
                if (!matrix.isFunction(x, y)) {
                    bool dark = false;
                    if (bitIndex < totalBits) {
                        const std::uint8_t byte = codewords[bitIndex / 8U];
                        dark = ((byte >> (7U - (bitIndex % 8U))) & 1U) != 0U;
                        ++bitIndex;
                    }
                    matrix.setData(x, y, dark);
                }
            }
        }
    }

    // Choose lowest-penalty mask
    int bestMask = 0;
    int bestPenalty = std::numeric_limits<int>::max();
    for (int mask = 0; mask < 8; ++mask) {
        QrMatrix candidate = matrix;
        applyMask(candidate, mask);
        drawFormatBits(candidate, mask);
        const int penalty = evaluatePenalty(candidate);
        if (penalty < bestPenalty) {
            bestPenalty = penalty;
            bestMask = mask;
        }
    }

    applyMask(matrix, bestMask);
    drawFormatBits(matrix, bestMask);
    return matrix;
}

// ============================================================================
// URI & Config Helpers
// ============================================================================

template <typename UnsignedT>
Result<UnsignedT> parsePositiveUnsigned(std::string_view text, std::string_view fieldName) {
    if (text.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(fieldName) + " must be a positive integer"};
    }
    for (char ch : text) {
        if (!std::isdigit(static_cast<unsigned char>(ch))) {
            return Error{ErrorCode::InvalidArgument,
                         std::string(fieldName) + " must be a positive integer"};
        }
    }
    UnsignedT value = 0;
    const auto [ptr, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || ptr != text.data() + text.size() || value == 0) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(fieldName) + " must be a positive integer"};
    }
    return value;
}

bool isValidHostChars(std::string_view host) noexcept {
    if (host.empty()) {
        return false;
    }
    for (unsigned char ch : host) {
        if (std::isalnum(ch) || ch == '.' || ch == '-' || ch == ':' || ch == '_') {
            continue;
        }
        return false;
    }
    return true;
}

std::string normalizePin(std::string_view raw) {
    if (raw.starts_with("sha256:")) {
        raw.remove_prefix(7);
    }
    std::string out;
    out.reserve(raw.size());
    for (unsigned char ch : raw) {
        out.push_back(static_cast<char>(std::tolower(ch)));
    }
    return out;
}

std::string trimCopy(std::string_view sv) {
    std::string s(sv);
    yams::config::trim(s);
    return s;
}

std::string stripInlineComment(std::string_view line) {
    bool inSingle = false;
    bool inDouble = false;
    bool escaped = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        const char c = line[i];
        if (escaped) {
            escaped = false;
            continue;
        }
        if (inDouble && c == '\\') {
            escaped = true;
            continue;
        }
        if (!inDouble && c == '\'') {
            inSingle = !inSingle;
            continue;
        }
        if (!inSingle && c == '"') {
            inDouble = !inDouble;
            continue;
        }
        if (!inSingle && !inDouble && c == '#') {
            return std::string(line.substr(0, i));
        }
    }
    return std::string(line);
}

std::optional<std::string> parseSectionHeader(std::string_view line) {
    const std::string clean = trimCopy(stripInlineComment(line));
    if (clean.size() >= 2 && clean.front() == '[' && clean.back() == ']') {
        return trimCopy(std::string_view(clean).substr(1, clean.size() - 2));
    }
    return std::nullopt;
}

std::optional<std::pair<std::string, std::string>> parseKeyValueLine(std::string_view line) {
    const std::string clean = trimCopy(stripInlineComment(line));
    if (clean.empty() || clean.front() == '[') {
        return std::nullopt;
    }
    const auto eq = clean.find('=');
    if (eq == std::string::npos || eq == 0) {
        return std::nullopt;
    }
    std::string key = trimCopy(std::string_view(clean).substr(0, eq));
    std::string val = trimCopy(std::string_view(clean).substr(eq + 1));
    return std::make_pair(std::move(key), std::move(val));
}

void pushUnique(std::vector<std::string>& items, std::string item) {
    if (std::find(items.begin(), items.end(), item) == items.end()) {
        items.push_back(std::move(item));
    }
}

std::string_view healthLevelToString(SyncHealthLevel level) noexcept {
    switch (level) {
        case SyncHealthLevel::Disabled:
            return "disabled";
        case SyncHealthLevel::Healthy:
            return "healthy";
        case SyncHealthLevel::Warning:
            return "warning";
        case SyncHealthLevel::Error:
            return "error";
    }
    return "disabled";
}

constexpr std::size_t kMaxSigningKeyBytes = std::size_t{64} * 1024;
constexpr std::size_t kMaxManifestBytes = std::size_t{1024} * 1024;

int rejectEncryptedPem(char* buffer, int size, int readWrite, void* userData) {
    (void)buffer;
    (void)size;
    (void)readWrite;
    (void)userData;
    return 0;
}

Result<std::string> readBoundedFile(const std::filesystem::path& path, std::size_t maxBytes,
                                    std::string_view label, bool ownerOnlyRead) {
    if (path.empty()) {
        return Error{ErrorCode::NotFound, std::string(label) + " path is empty"};
    }
#ifndef _WIN32
    int flags = O_RDONLY;
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    const std::string pathStr = path.string();
    const int fd = ::open(pathStr.c_str(), flags);
    if (fd < 0) {
        const int openErr = errno;
        if (openErr == ENOENT) {
            return Error{ErrorCode::NotFound, std::string(label) + " not found: " + pathStr};
        }
        if (openErr == ELOOP) {
            return Error{ErrorCode::Unauthorized,
                         std::string(label) + " must not be a symbolic link: " + pathStr};
        }
        return Error{ErrorCode::IOError, "cannot open " + std::string(label) + ": " + pathStr +
                                             " (" + std::strerror(openErr) + ")"};
    }
    struct FdGuard {
        int fd{-1};
        ~FdGuard() {
            if (fd >= 0) {
                (void)::close(fd);
            }
        }
    } guard{fd};

    struct stat info{};
    if (::fstat(fd, &info) != 0) {
        return Error{ErrorCode::IOError, "cannot inspect " + std::string(label) + ": " + pathStr};
    }
    const mode_t unsafeMask = ownerOnlyRead ? mode_t{0077} : mode_t{0022};
    if (!S_ISREG(info.st_mode) || info.st_uid != ::geteuid() || (info.st_mode & unsafeMask) != 0) {
        return Error{ErrorCode::Unauthorized,
                     std::string(label) +
                         " must be an owner-owned regular file with safe permissions: " + pathStr};
    }
    if (info.st_size <= 0 || static_cast<std::uintmax_t>(info.st_size) > maxBytes) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(label) + " is empty or exceeds size limit: " + pathStr};
    }
    std::string content(static_cast<std::size_t>(info.st_size), '\0');
    std::size_t totalRead = 0;
    while (totalRead < content.size()) {
        const ssize_t n = ::read(fd, content.data() + totalRead, content.size() - totalRead);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Error{ErrorCode::IOError,
                         "cannot read complete " + std::string(label) + ": " + pathStr};
        }
        if (n == 0) {
            break;
        }
        totalRead += static_cast<std::size_t>(n);
    }
    if (totalRead != content.size()) {
        return Error{ErrorCode::IOError,
                     "cannot read complete " + std::string(label) + ": " + pathStr};
    }
    return content;
#else
    (void)ownerOnlyRead;
    std::error_code ec;
    const auto status = std::filesystem::symlink_status(path, ec);
    if (ec || status.type() == std::filesystem::file_type::not_found) {
        return Error{ErrorCode::NotFound, std::string(label) + " not found: " + path.string()};
    }
    if (status.type() == std::filesystem::file_type::symlink ||
        status.type() != std::filesystem::file_type::regular) {
        return Error{ErrorCode::Unauthorized,
                     std::string(label) + " must be a regular non-symlink file: " + path.string()};
    }
    const auto fileSize = std::filesystem::file_size(path, ec);
    if (ec || fileSize == 0 || fileSize > maxBytes) {
        return Error{ErrorCode::InvalidArgument,
                     std::string(label) + " is empty or exceeds size limit: " + path.string()};
    }
    std::ifstream in(path, std::ios::binary);
    if (!in.is_open()) {
        return Error{ErrorCode::IOError,
                     "cannot open " + std::string(label) + ": " + path.string()};
    }
    std::string content(static_cast<std::size_t>(fileSize), '\0');
    in.read(content.data(), static_cast<std::streamsize>(content.size()));
    if (!in) {
        return Error{ErrorCode::IOError,
                     "cannot read complete " + std::string(label) + ": " + path.string()};
    }
    return content;
#endif
}

Result<std::filesystem::path>
resolvePrivateKeyPathFromManifest(const std::filesystem::path& manifestPath,
                                  const SignedInviteRequest& request) {
    auto bytes = readBoundedFile(manifestPath, kMaxManifestBytes, "writer_auth_manifest", false);
    if (!bytes) {
        return bytes.error();
    }
    try {
        const auto manifest = nlohmann::json::parse(bytes.value());
        if (manifest.at("schema_version").get<std::uint32_t>() != 1 ||
            manifest.at("corpus_id").get<std::string>() != request.corpusId ||
            manifest.at("corpus_epoch").get<std::uint64_t>() != request.epoch) {
            return Error{ErrorCode::InvalidArgument,
                         "writer_auth_manifest binding does not match active corpus/epoch"};
        }
        const auto& local = manifest.at("local_key");
        if (local.at("writer_id").get<std::string>() != request.inviterNodeId) {
            return Error{ErrorCode::InvalidArgument,
                         "writer_auth_manifest local_key.writer_id does not match inviter node ID"};
        }
        std::filesystem::path keyPath(local.at("private_key_path").get<std::string>());
        if (keyPath.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "writer_auth_manifest local_key.private_key_path is empty"};
        }
        if (!keyPath.is_absolute() && manifestPath.has_parent_path()) {
            keyPath = manifestPath.parent_path() / keyPath;
        }
        return keyPath;
    } catch (const std::exception& ex) {
        return Error{ErrorCode::InvalidArgument,
                     std::string("malformed writer_auth_manifest: ") + ex.what()};
    }
}

Result<yams::crypto::PkeyPtr> loadEd25519PrivateKey(std::string_view pem) {
    if (pem.empty() || pem.size() > kMaxSigningKeyBytes) {
        return Error{ErrorCode::InvalidArgument, "Ed25519 private key PEM is empty or oversized"};
    }
    yams::crypto::BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        return Error{ErrorCode::InternalError, "failed to allocate OpenSSL BIO for private key"};
    }
    yams::crypto::PkeyPtr key(
        PEM_read_bio_PrivateKey(bio.get(), nullptr, rejectEncryptedPem, nullptr));
    if (!key) {
        return Error{ErrorCode::InvalidArgument,
                     "failed to parse unencrypted Ed25519 private key PEM"};
    }
    if (EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return Error{ErrorCode::InvalidArgument, "local signing key is not an Ed25519 key"};
    }
    return key;
}

Result<std::string> exportPublicKeyPem(EVP_PKEY* key) {
    yams::crypto::BioPtr bio(BIO_new(BIO_s_mem()));
    if (!bio || PEM_write_bio_PUBKEY(bio.get(), key) != 1) {
        return Error{ErrorCode::InternalError, "failed to export Ed25519 public key PEM"};
    }
    char* rawData = nullptr;
    const long len = BIO_get_mem_data(bio.get(), &rawData);
    if (rawData == nullptr || len <= 0) {
        return Error{ErrorCode::InternalError, "exported Ed25519 public key PEM is empty"};
    }
    return std::string(rawData, static_cast<std::size_t>(len));
}

Result<std::string> signEd25519PayloadHex(EVP_PKEY* privateKey, std::string_view payload) {
    yams::crypto::MdCtxPtr ctx(EVP_MD_CTX_new());
    if (!ctx || EVP_DigestSignInit(ctx.get(), nullptr, nullptr, nullptr, privateKey) != 1) {
        return Error{ErrorCode::InternalError, "failed to initialize Ed25519 signing"};
    }
    std::size_t sigLen = 0;
    if (EVP_DigestSign(ctx.get(), nullptr, &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != 64) {
        return Error{ErrorCode::InternalError, "failed to size Ed25519 signature"};
    }
    std::array<std::uint8_t, 64> sig{};
    if (EVP_DigestSign(ctx.get(), sig.data(), &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != 64) {
        return Error{ErrorCode::InternalError, "failed to sign Ed25519 invite payload"};
    }
    return yams::crypto::hexEncode(sig);
}

} // namespace

Result<std::string> renderTerminalQrUtf8(std::string_view payload) {
    auto matrixRes = buildQrMatrix(payload);
    if (!matrixRes) {
        return matrixRes.error();
    }
    const auto& m = matrixRes.value();
    constexpr int kQuietZone = 4;
    const int totalSize = m.size + 2 * kQuietZone;

    auto moduleDark = [&](int x, int y) -> bool {
        const int mx = x - kQuietZone;
        const int my = y - kQuietZone;
        if (mx < 0 || my < 0 || mx >= m.size || my >= m.size) {
            return false;
        }
        return m.get(mx, my);
    };

    // UTF-8 half-block characters:
    //   top dark, bottom dark   -> █ (\xE2\x96\x88)
    //   top dark, bottom light  -> ▀ (\xE2\x96\x80)
    //   top light, bottom dark  -> ▄ (\xE2\x96\x84)
    //   top light, bottom light -> ' '
    std::string out;
    out.reserve(static_cast<std::size_t>((totalSize / 2 + 1) * (totalSize * 3 + 1)));
    for (int y = 0; y < totalSize; y += 2) {
        for (int x = 0; x < totalSize; ++x) {
            const bool top = moduleDark(x, y);
            const bool bottom = (y + 1 < totalSize) ? moduleDark(x, y + 1) : false;
            if (top && bottom) {
                out.append("\xE2\x96\x88");
            } else if (top && !bottom) {
                out.append("\xE2\x96\x80");
            } else if (!top && bottom) {
                out.append("\xE2\x96\x84");
            } else {
                out.push_back(' ');
            }
        }
        if (y + 2 < totalSize) {
            out.push_back('\n');
        }
    }
    return out;
}

Result<SignedInviteResult> mintSignedInviteToken(const SignedInviteRequest& request) {
    if (!memory_sync::isCanonicalCorpusId(request.corpusId)) {
        return Error{ErrorCode::InvalidArgument,
                     "signed invite requires a canonical corpus/ring ID"};
    }
    if (request.epoch == 0) {
        return Error{ErrorCode::InvalidArgument, "signed invite requires a positive epoch"};
    }
    if (request.inviterNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "signed invite requires inviter node ID"};
    }
    if (request.ttlSeconds < SignedInviteRequest::kMinTtlSeconds ||
        request.ttlSeconds > SignedInviteRequest::kMaxTtlSeconds) {
        return Error{ErrorCode::InvalidArgument,
                     "signed invite TTL must be between 60 and 86400 seconds"};
    }

    std::filesystem::path keyPath;
    if (!request.writerAuthManifestPath.empty()) {
        auto resolved = resolvePrivateKeyPathFromManifest(request.writerAuthManifestPath, request);
        if (resolved) {
            keyPath = std::move(resolved.value());
        } else if (request.identityKeyPath.empty()) {
            return resolved.error();
        }
    }
    if (keyPath.empty()) {
        if (request.identityKeyPath.empty()) {
            return Error{ErrorCode::NotFound,
                         "no local Ed25519 signing key configured (writer_auth_manifest or "
                         "identity_key)"};
        }
        keyPath = request.identityKeyPath;
    }

    auto pemRes = readBoundedFile(keyPath, kMaxSigningKeyBytes, "Ed25519 private key",
                                  /*ownerOnlyRead=*/true);
    if (!pemRes) {
        return pemRes.error();
    }
    std::string privateKeyPem = std::move(pemRes.value());
    yams::crypto::ScopedCleanse cleansePrivateKey(privateKeyPem);

    auto pkeyRes = loadEd25519PrivateKey(privateKeyPem);
    if (!pkeyRes) {
        return pkeyRes.error();
    }
    auto pubPemRes = exportPublicKeyPem(pkeyRes.value().get());
    if (!pubPemRes) {
        return pubPemRes.error();
    }

    memory_sync::SyncInviteToken token;
    token.version = memory_sync::SyncInviteToken::kCurrentVersion;
    token.corpusId = request.corpusId;
    token.epoch = request.epoch;
    token.role = request.role;
    token.inviterNodeId = request.inviterNodeId;
    token.inviterPubKey = pubPemRes.value();

    const auto nowUnixSec = std::chrono::duration_cast<std::chrono::seconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
    token.expiresAtUnixSec = nowUnixSec + static_cast<std::int64_t>(request.ttlSeconds);

    if (auto rngRes = yams::crypto::randomBytes(token.nonce); !rngRes) {
        return rngRes.error();
    }

    auto sigHexRes = signEd25519PayloadHex(pkeyRes.value().get(), token.canonicalPayload());
    if (!sigHexRes) {
        return sigHexRes.error();
    }
    token.signatureHex = std::move(sigHexRes.value());

    auto tokenStrRes = token.toTokenString();
    if (!tokenStrRes) {
        return tokenStrRes.error();
    }

    SignedInviteResult result;
    result.tokenString = std::move(tokenStrRes.value());
    result.inviterPubKeyPem = std::move(pubPemRes.value());
    result.expiresAtUnixSec = token.expiresAtUnixSec;
    return result;
}

Result<std::string> buildPairingUri(const PairingUri& uri) {
    if (!isValidHostChars(uri.host)) {
        return Error{ErrorCode::InvalidArgument, "pairing URI host is missing or invalid"};
    }
    const std::string pin = normalizePin(uri.spkiPin);
    if (pin.empty()) {
        return Error{ErrorCode::InvalidArgument, "pairing URI SPKI pin is required"};
    }

    memory_sync::PairingUri canonical;
    canonical.host = uri.host;
    canonical.port = uri.port;
    canonical.ring = uri.ring;
    canonical.epoch = uri.epoch;
    canonical.nodeId = uri.nodeId;
    canonical.pin = pin;
    canonical.writerPubKey = uri.writerPubKey;
    canonical.token = uri.inviteToken;
    canonical.role = uri.role;
    canonical.mailboxUrl = uri.mailboxUrl;
    return memory_sync::formatPairingUri(canonical);
}

Result<PairingUri> parsePairingUri(std::string_view uri) {
    // Reject unknown query keys and trailing '&' before delegating to canonical parser.
    const auto queryAt = uri.find('?');
    if (queryAt == std::string_view::npos || queryAt + 1 >= uri.size()) {
        return Error{ErrorCode::InvalidArgument, "pairing URI requires query parameters"};
    }
    const std::string_view query = uri.substr(queryAt + 1);
    std::size_t offset = 0;
    while (offset < query.size()) {
        const auto sep = query.find('&', offset);
        const auto pair = query.substr(offset, sep == std::string_view::npos ? query.size() - offset
                                                                             : sep - offset);
        const auto eq = pair.find('=');
        if (eq == std::string_view::npos || eq == 0 || eq + 1 >= pair.size()) {
            return Error{ErrorCode::InvalidArgument, "invalid query parameter in pairing URI"};
        }
        const std::string_view key = pair.substr(0, eq);
        if (key != "ring" && key != "corpus" && key != "epoch" && key != "node" && key != "pin" &&
            key != "wk" && key != "tok" && key != "token" && key != "role" && key != "mbox" &&
            key != "mailbox") {
            return Error{ErrorCode::InvalidArgument,
                         "unknown pairing URI parameter: " + std::string(key)};
        }
        if (sep == std::string_view::npos) {
            break;
        }
        offset = sep + 1;
        if (offset >= query.size()) {
            return Error{ErrorCode::InvalidArgument, "trailing '&' in pairing URI"};
        }
    }

    auto parsedRes = memory_sync::parsePairingUri(uri);
    if (!parsedRes) {
        return parsedRes.error();
    }
    const auto& canonical = parsedRes.value();
    if (!isValidHostChars(canonical.host)) {
        return Error{ErrorCode::InvalidArgument, "invalid host in pairing URI"};
    }
    const std::string normalizedPin = normalizePin(canonical.pin);
    if (normalizedPin.empty()) {
        return Error{ErrorCode::InvalidArgument, "pairing URI missing required parameter: pin"};
    }

    PairingUri parsed;
    parsed.host = canonical.host;
    parsed.port = canonical.port;
    parsed.ring = canonical.ring;
    parsed.epoch = canonical.epoch;
    parsed.nodeId = canonical.nodeId;
    parsed.spkiPin = normalizedPin;
    parsed.writerPubKey = canonical.writerPubKey;
    parsed.inviteToken = canonical.token;
    parsed.role = canonical.role;
    parsed.mailboxUrl = canonical.mailboxUrl;
    return parsed;
}

Result<std::string> toDaemonConnectUri(const PairingUri& uri) {
    if (!isValidHostChars(uri.host) || uri.port == 0 ||
        !memory_sync::isCanonicalCorpusId(uri.ring) || uri.epoch == 0 || uri.spkiPin.empty()) {
        return Error{ErrorCode::InvalidArgument, "incomplete pairing URI for daemon connect"};
    }
    std::ostringstream out;
    out << "yams://";
    if (uri.host.find(':') != std::string::npos) {
        out << '[' << uri.host << ']';
    } else {
        out << uri.host;
    }
    out << ':' << uri.port << "?corpus=" << uri.ring << "&epoch=" << uri.epoch
        << "&pin=" << normalizePin(uri.spkiPin) << "&remember=true";
    return out.str();
}

std::string derivePairingSas(const PairingUri& uri, std::string_view localIdentity) {
    if (!uri.inviteToken.empty() && !localIdentity.empty()) {
        if (auto parsedToken = memory_sync::SyncInviteToken::fromTokenString(uri.inviteToken);
            parsedToken) {
            if (auto code = memory_sync::deriveConfirmationCode(parsedToken.value(), localIdentity);
                code) {
                return code.value();
            }
        }
    }

    std::ostringstream transcript;
    transcript << "yams-pair-sas-v1\n"
               << uri.ring << '\n'
               << uri.epoch << '\n'
               << uri.nodeId << '\n'
               << normalizePin(uri.spkiPin) << '\n'
               << uri.writerPubKey << '\n'
               << uri.inviteToken << '\n'
               << memory_sync::syncRoleToString(uri.role) << '\n'
               << localIdentity;
    const std::string payload = transcript.str();

    auto digestRes = yams::crypto::sha256Raw(payload);
    if (!digestRes) {
        return "000000";
    }
    const auto& digest = digestRes.value();
    const std::uint32_t value = (static_cast<std::uint32_t>(digest[0]) << 24U) |
                                (static_cast<std::uint32_t>(digest[1]) << 16U) |
                                (static_cast<std::uint32_t>(digest[2]) << 8U) |
                                static_cast<std::uint32_t>(digest[3]);
    std::ostringstream formatted;
    formatted << std::setw(6) << std::setfill('0') << (value % 1'000'000U);
    return formatted.str();
}

MemorySyncConfigSummary readMemorySyncConfigSummary(const std::filesystem::path& configPath) {
    MemorySyncConfigSummary summary;
    std::error_code ec;
    if (configPath.empty() || !std::filesystem::exists(configPath, ec)) {
        return summary;
    }
    summary.configExists = true;

    std::ifstream in(configPath);
    if (!in.is_open()) {
        return summary;
    }

    std::string currentSection;
    std::string line;
    while (std::getline(in, line)) {
        if (auto section = parseSectionHeader(line); section) {
            currentSection = *section;
            if (currentSection == "memory_sync") {
                summary.sectionPresent = true;
            }
            continue;
        }
        if (currentSection != "memory_sync") {
            continue;
        }
        auto kv = parseKeyValueLine(line);
        if (!kv) {
            continue;
        }
        const auto& [key, rawVal] = *kv;
        const std::string val = yams::config::unquote_toml_value(rawVal);
        if (key == "enabled") {
            summary.enabled = yams::config::parse_bool(val, false);
        } else if (key == "corpus_id") {
            summary.corpusId = val;
        } else if (key == "corpus_epoch") {
            if (auto parsed = parsePositiveUnsigned<std::uint64_t>(val, "corpus_epoch"); parsed) {
                summary.corpusEpoch = parsed.value();
            }
        } else if (key == "node_id") {
            summary.nodeId = val;
        } else if (key == "listen") {
            summary.listen = val;
        } else if (key == "transport") {
            summary.transport = val;
        } else if (key == "mode") {
            summary.mode = val;
        } else if (key == "writer_auth_manifest") {
            summary.writerAuthManifestPath = val;
        } else if (key == "identity_key") {
            summary.identityKeyPath = val;
        }
    }
    return summary;
}

Result<MemorySyncToggleResult> setMemorySyncEnabledInConfig(const std::filesystem::path& configPath,
                                                            bool enabled) {
    if (configPath.empty()) {
        return Error{ErrorCode::InvalidArgument, "config path must not be empty"};
    }

    if (enabled) {
        const auto current = readMemorySyncConfigSummary(configPath);
        if (!current.sectionPresent) {
            return Error{ErrorCode::InvalidState,
                         "cannot resume memory sync: [memory_sync] section is absent in " +
                             configPath.string() +
                             " (initialize node_id, corpus_id, and positive corpus_epoch first)"};
        }
        std::vector<std::string> missing;
        if (current.nodeId.empty()) {
            missing.emplace_back("node_id");
        }
        if (!memory_sync::isCanonicalCorpusId(current.corpusId)) {
            missing.emplace_back("corpus_id");
        }
        if (current.corpusEpoch == 0) {
            missing.emplace_back("corpus_epoch");
        }
        if (!missing.empty()) {
            std::ostringstream msg;
            msg << "cannot resume memory sync: [memory_sync] in " << configPath.string()
                << " is missing required keys: ";
            for (std::size_t i = 0; i < missing.size(); ++i) {
                if (i > 0) {
                    msg << ", ";
                }
                msg << missing[i];
            }
            msg << " (configure them before resuming)";
            return Error{ErrorCode::InvalidState, msg.str()};
        }
    }

    std::vector<std::string> lines;
    bool fileExisted = false;
    std::error_code ec;
    if (std::filesystem::exists(configPath, ec)) {
        fileExisted = true;
        std::ifstream in(configPath);
        if (!in.is_open()) {
            return Error{ErrorCode::IOError, "cannot open config file: " + configPath.string()};
        }
        std::string line;
        while (std::getline(in, line)) {
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            lines.push_back(std::move(line));
        }
    }

    const std::string newValueLine = std::string("enabled = ") + (enabled ? "true" : "false");
    MemorySyncToggleResult result;
    result.newEnabled = enabled;

    bool inMemorySync = false;
    bool foundSection = false;
    bool replacedKey = false;
    std::size_t sectionHeaderIndex = 0;

    for (std::size_t i = 0; i < lines.size(); ++i) {
        if (auto section = parseSectionHeader(lines[i]); section) {
            inMemorySync = (*section == "memory_sync");
            if (inMemorySync && !foundSection) {
                foundSection = true;
                sectionHeaderIndex = i;
            }
            continue;
        }
        if (!inMemorySync) {
            continue;
        }
        if (auto kv = parseKeyValueLine(lines[i]); kv && kv->first == "enabled") {
            result.previousEnabled =
                yams::config::parse_bool(yams::config::unquote_toml_value(kv->second), false);
            lines[i] = newValueLine;
            replacedKey = true;
            break;
        }
    }

    if (!foundSection) {
        result.sectionCreated = true;
        result.previousEnabled = false;
        if (!lines.empty() && !lines.back().empty()) {
            lines.emplace_back();
        }
        lines.emplace_back("[memory_sync]");
        lines.push_back(newValueLine);
    } else if (!replacedKey) {
        result.previousEnabled = false;
        lines.insert(lines.begin() + static_cast<std::ptrdiff_t>(sectionHeaderIndex + 1),
                     newValueLine);
    }

    if (!fileExisted && configPath.has_parent_path()) {
        if (!yams::common::ensureDirectories(configPath.parent_path())) {
            return Error{ErrorCode::IOError,
                         "failed to create config directory: " + configPath.parent_path().string()};
        }
    }

    std::string serialized;
    for (const auto& line : lines) {
        serialized.append(line);
        serialized.push_back('\n');
    }

    if (auto writeRes = yams::common::atomicWriteFile(
            configPath, serialized,
            {.restrictiveMode = true, .preservePermissions = true, .fsyncFile = true});
        !writeRes) {
        return writeRes.error();
    }

    return result;
}

SyncDoctorReport evaluateSyncDoctorHealth(const SyncDoctorInput& input) {
    SyncDoctorReport report;

    if (!input.config.sectionPresent || !input.config.enabled) {
        report.level = SyncHealthLevel::Disabled;
        if (!input.config.sectionPresent) {
            report.summary = "Sync is not configured (on-device only)";
            report.findings.push_back("No [memory_sync] section found in config.toml");
            pushUnique(report.hints, "yams p2p pair");
        } else {
            report.summary = "Sync is paused (memory_sync.enabled = false)";
            report.findings.push_back("memory_sync.enabled is set to false in config.toml");
            pushUnique(report.hints, "yams p2p resume");
        }
        return report;
    }

    if (!input.daemonReachable) {
        report.level = SyncHealthLevel::Error;
        report.summary = "Sync is enabled in config, but daemon is not running";
        if (!input.socketPath.empty()) {
            report.findings.push_back("Daemon socket unreachable: " + input.socketPath);
        } else {
            report.findings.push_back("Daemon socket is not reachable");
        }
        pushUnique(report.hints, "yams daemon start");
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
        return report;
    }

    if (!input.syncStatus.has_value() || !input.syncStatus->started) {
        report.level = SyncHealthLevel::Error;
        report.summary = "Sync is enabled in config, but memory sync service is not started";
        if (!input.rpcError.empty()) {
            report.findings.push_back("Daemon sync RPC error: " + input.rpcError);
        } else {
            report.findings.push_back("Daemon reported memory sync service stopped");
        }
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
        pushUnique(report.hints, "yams daemon start");
        return report;
    }

    const auto& st = input.syncStatus.value();
    bool hasError = false;
    bool hasWarning = false;

    if (st.quarantinedWriters > 0) {
        hasError = true;
        report.findings.push_back("Durably quarantined writers: " +
                                  std::to_string(st.quarantinedWriters));
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
    }
    if (st.quarantinedRecords > 0) {
        hasWarning = true;
        report.findings.push_back("Quarantined records: " + std::to_string(st.quarantinedRecords));
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
    }
    if (st.applyFailures() > 0) {
        hasError = true;
        std::string msg = "Apply failures: " + std::to_string(st.applyFailures());
        if (!st.lastApplyFailureStage.empty()) {
            msg += " (last at " + st.lastApplyFailureStage;
            if (!st.lastApplyFailure.empty()) {
                msg += ": " + st.lastApplyFailure;
            }
            msg += ")";
        }
        report.findings.push_back(std::move(msg));
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
    }
    if (st.authFailures > 0) {
        hasWarning = true;
        report.findings.push_back("Authentication failures: " + std::to_string(st.authFailures));
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
    }
    if (st.inboundFailures > 0 || st.outboundFailures > 0) {
        hasWarning = true;
        report.findings.push_back(
            "Session failures: inbound=" + std::to_string(st.inboundFailures) +
            ", outbound=" + std::to_string(st.outboundFailures));
        pushUnique(report.hints, "yams daemon log -n 50 --level warn");
    }
    if (st.peerCount == 0) {
        hasWarning = true;
        report.findings.push_back("No peers enrolled or connected");
        pushUnique(report.hints, "yams p2p pair");
    }

    if (hasError) {
        report.level = SyncHealthLevel::Error;
        report.summary = "Sync is degraded (quarantine or apply failures detected)";
    } else if (hasWarning) {
        report.level = SyncHealthLevel::Warning;
        report.summary = "Sync is running with warnings (ring=" + st.corpusId +
                         ", peers=" + std::to_string(st.peerCount) + ")";
    } else {
        report.level = SyncHealthLevel::Healthy;
        report.summary = "Sync is healthy (ring=" + st.corpusId +
                         ", epoch=" + std::to_string(st.corpusEpoch) +
                         ", peers=" + std::to_string(st.peerCount) +
                         ", records=" + std::to_string(st.records) + ")";
    }

    return report;
}

std::string formatSyncDoctorReportText(const SyncDoctorReport& report) {
    std::ostringstream out;
    const char* badge = "[INFO]";
    switch (report.level) {
        case SyncHealthLevel::Disabled:
            badge = "[OFF]";
            break;
        case SyncHealthLevel::Healthy:
            badge = "[OK]";
            break;
        case SyncHealthLevel::Warning:
            badge = "[WARN]";
            break;
        case SyncHealthLevel::Error:
            badge = "[ERR]";
            break;
    }
    out << badge << " " << report.summary << '\n';
    for (const auto& finding : report.findings) {
        out << "  - " << finding << '\n';
    }
    if (!report.hints.empty()) {
        out << "  Next steps:\n";
        for (const auto& hint : report.hints) {
            out << "    " << hint << '\n';
        }
    }
    return out.str();
}

nlohmann::json formatSyncDoctorReportJson(const SyncDoctorReport& report) {
    return nlohmann::json{
        {"level", std::string(healthLevelToString(report.level))},
        {"summary", report.summary},
        {"findings", report.findings},
        {"hints", report.hints},
    };
}

SyncStatusSummary
buildSyncStatusSummary(const MemorySyncConfigSummary& config,
                       const std::optional<daemon::MemorySyncResponse>& syncStatus) {
    SyncStatusSummary summary;
    const bool liveStarted = syncStatus.has_value() && syncStatus->started;
    summary.enabled = config.enabled || liveStarted;
    summary.started = liveStarted;

    if (!summary.enabled) {
        summary.oneLine = "paused (on-device only)";
        summary.json = nlohmann::json{
            {"enabled", false},
            {"started", false},
            {"state", "paused"},
        };
        return summary;
    }

    if (!liveStarted) {
        summary.oneLine = "enabled (not started)";
        summary.json = nlohmann::json{
            {"enabled", true},
            {"started", false},
            {"state", "not_started"},
            {"ring", config.corpusId},
            {"epoch", config.corpusEpoch},
        };
        return summary;
    }

    const auto& st = syncStatus.value();
    const bool degraded =
        st.quarantinedWriters > 0 || st.quarantinedRecords > 0 || st.applyFailures() > 0;

    std::ostringstream line;
    line << "enabled (";
    if (!st.corpusId.empty()) {
        line << "ring=" << st.corpusId << ", ";
    }
    line << "peers=" << st.peerCount << ", records=" << st.records;
    if (st.quarantinedWriters > 0) {
        line << ", quarantined_writers=" << st.quarantinedWriters;
    } else if (st.quarantinedRecords > 0) {
        line << ", quarantined=" << st.quarantinedRecords;
    }
    if (st.applyFailures() > 0) {
        line << ", apply_failures=" << st.applyFailures();
    }
    line << ")";
    summary.oneLine = line.str();

    summary.json = nlohmann::json{
        {"enabled", true},
        {"started", true},
        {"state", degraded ? "degraded" : "enabled"},
        {"ring", st.corpusId},
        {"epoch", st.corpusEpoch},
        {"node_id", st.nodeId},
        {"peers", st.peerCount},
        {"records", st.records},
        {"quarantined", st.quarantinedRecords},
        {"quarantined_writers", st.quarantinedWriters},
        {"apply_failures", st.applyFailures()},
    };
    return summary;
}

} // namespace yams::cli
