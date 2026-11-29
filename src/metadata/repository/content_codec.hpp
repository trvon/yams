// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <zstd.h>

#include <yams/core/types.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace yams::metadata::repository {

inline constexpr int kContentEncodingPlain = 0;
inline constexpr int kContentEncodingZstd = 1;
inline constexpr std::size_t kContentInlinePreviewBytes = 2048;
inline constexpr std::size_t kContentCompressThresholdBytes = kContentInlinePreviewBytes + 1;
inline constexpr int kContentZstdCompressionLevel = 3;
inline constexpr std::size_t kContentMaxDecodedBytes = 64u * 1024u * 1024u;

struct EncodedContent {
    std::string contentText;
    std::vector<std::byte> contentBlob;
    int encoding{kContentEncodingPlain};
};

/// Truncate UTF-8 text to at most @p maxBytes bytes without splitting a multi-byte sequence.
[[nodiscard]] inline std::string_view truncateUtf8Safe(std::string_view text,
                                                       std::size_t maxBytes) noexcept {
    if (text.size() <= maxBytes) {
        return text;
    }
    std::size_t end = maxBytes;
    while (end > 0 && (static_cast<unsigned char>(text[end]) & 0xC0u) == 0x80u) {
        --end;
    }
    return text.substr(0, end);
}

/// Truncate valid UTF-8 text to at most @p maxChars Unicode code points (matching SQLite substr).
[[nodiscard]] inline std::string_view truncateUtf8Chars(std::string_view text,
                                                        std::size_t maxChars) noexcept {
    std::size_t count = 0;
    for (std::size_t i = 0; i < text.size(); ++i) {
        if ((static_cast<unsigned char>(text[i]) & 0xC0u) != 0x80u) {
            if (count == maxChars) {
                return text.substr(0, i);
            }
            ++count;
        }
    }
    return text;
}

namespace detail {

struct ThreadLocalZstdCCtx {
    ZSTD_CCtx* ctx{nullptr};
    ~ThreadLocalZstdCCtx() {
        if (ctx) {
            ZSTD_freeCCtx(ctx);
        }
    }
    ZSTD_CCtx* get() {
        if (!ctx) {
            ctx = ZSTD_createCCtx();
        }
        return ctx;
    }
};

struct ThreadLocalZstdDCtx {
    ZSTD_DCtx* ctx{nullptr};
    ~ThreadLocalZstdDCtx() {
        if (ctx) {
            ZSTD_freeDCtx(ctx);
        }
    }
    ZSTD_DCtx* get() {
        if (!ctx) {
            ctx = ZSTD_createDCtx();
        }
        return ctx;
    }
};

inline ZSTD_CCtx* threadZstdCCtx() {
    thread_local ThreadLocalZstdCCtx holder;
    return holder.get();
}

inline ZSTD_DCtx* threadZstdDCtx() {
    thread_local ThreadLocalZstdDCtx holder;
    return holder.get();
}

} // namespace detail

/// Encode full UTF-8 document text for storage in document_content.
/// Stores Zstd-compressed bytes in contentBlob alongside a <=2048-byte UTF-8-safe preview in
/// contentText only when (preview.size() + compressed.size() < fullText.size()).
[[nodiscard]] inline EncodedContent encodeContentForStorage(std::string_view fullText) {
    EncodedContent out;
    if (fullText.size() <= kContentInlinePreviewBytes ||
        fullText.size() > kContentMaxDecodedBytes) {
        out.contentText.assign(fullText);
        out.encoding = kContentEncodingPlain;
        return out;
    }

    const std::string_view preview = truncateUtf8Safe(fullText, kContentInlinePreviewBytes);

    ZSTD_CCtx* cctx = detail::threadZstdCCtx();
    if (!cctx) {
        out.contentText.assign(fullText);
        out.encoding = kContentEncodingPlain;
        return out;
    }

    const std::size_t bound = ZSTD_compressBound(fullText.size());
    std::vector<std::byte> compressed(bound);
    const std::size_t rc =
        ZSTD_compressCCtx(cctx, compressed.data(), compressed.size(), fullText.data(),
                          fullText.size(), kContentZstdCompressionLevel);
    if (ZSTD_isError(rc)) {
        out.contentText.assign(fullText);
        out.encoding = kContentEncodingPlain;
        return out;
    }
    compressed.resize(rc);

    if (compressed.size() + preview.size() < fullText.size()) {
        out.contentText.assign(preview);
        out.contentBlob = std::move(compressed);
        out.encoding = kContentEncodingZstd;
        return out;
    }

    out.contentText.assign(fullText);
    out.encoding = kContentEncodingPlain;
    return out;
}

/// Decode document_content storage back into full UTF-8 text.
[[nodiscard]] inline Result<std::string>
decodeContentFromStorage(std::string_view contentText, std::span<const std::byte> contentBlob,
                         int encoding) {
    if (encoding == kContentEncodingPlain) {
        return std::string(contentText);
    }
    if (encoding != kContentEncodingZstd) {
        return Error{ErrorCode::DatabaseError,
                     "Unsupported document_content encoding: " + std::to_string(encoding)};
    }
    if (contentBlob.empty()) {
        return Error{ErrorCode::DatabaseError,
                     "Compressed document_content row has empty content_blob"};
    }

    ZSTD_DCtx* dctx = detail::threadZstdDCtx();
    if (!dctx) {
        return Error{ErrorCode::InternalError, "Failed to allocate ZSTD_DCtx"};
    }

    const unsigned long long frameSize =
        ZSTD_getFrameContentSize(contentBlob.data(), contentBlob.size());
    if (frameSize == ZSTD_CONTENTSIZE_ERROR) {
        return Error{ErrorCode::DatabaseError,
                     "Corrupt Zstd frame in document_content.content_blob"};
    }

    if (frameSize != ZSTD_CONTENTSIZE_UNKNOWN) {
        if (frameSize > kContentMaxDecodedBytes) {
            return Error{ErrorCode::DatabaseError,
                         "Decompressed document_content exceeds safety cap"};
        }
        std::string decoded(static_cast<std::size_t>(frameSize), '\0');
        const std::size_t rc = ZSTD_decompressDCtx(dctx, decoded.data(), decoded.size(),
                                                   contentBlob.data(), contentBlob.size());
        if (ZSTD_isError(rc)) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to decompress document_content: ") +
                             ZSTD_getErrorName(rc)};
        }
        decoded.resize(rc);
        return decoded;
    }

    // Streaming fallback for frames without a declared content size.
    ZSTD_DCtx_reset(dctx, ZSTD_reset_session_only);
    ZSTD_inBuffer input{contentBlob.data(), contentBlob.size(), 0};
    std::string decoded;
    std::string chunk(16u * 1024u, '\0');
    std::size_t lastRc = 1;
    while (input.pos < input.size || lastRc != 0) {
        ZSTD_outBuffer output{chunk.data(), chunk.size(), 0};
        lastRc = ZSTD_decompressStream(dctx, &output, &input);
        if (ZSTD_isError(lastRc)) {
            return Error{ErrorCode::DatabaseError,
                         std::string("Failed to stream-decompress document_content: ") +
                             ZSTD_getErrorName(lastRc)};
        }
        if (decoded.size() + output.pos > kContentMaxDecodedBytes) {
            return Error{ErrorCode::DatabaseError,
                         "Stream-decompressed document_content exceeds safety cap"};
        }
        decoded.append(chunk.data(), output.pos);
        if (lastRc == 0) {
            break;
        }
        if (output.pos == 0 && input.pos >= input.size) {
            return Error{ErrorCode::DatabaseError,
                         "Truncated Zstd frame in document_content.content_blob"};
        }
    }
    return decoded;
}

[[nodiscard]] inline Result<std::string>
decodeContentFromStorage(std::string_view contentText, std::span<const std::uint8_t> contentBlob,
                         int encoding) {
    return decodeContentFromStorage(contentText, std::as_bytes(contentBlob), encoding);
}

} // namespace yams::metadata::repository
