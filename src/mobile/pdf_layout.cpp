#include "pdf_layout.h"

#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string_view>
#include <system_error>

#include <nlohmann/json.hpp>

#if defined(YAMS_MOBILE_HAVE_ZPDF)
#include <zpdf.h>
#endif

namespace yams::mobile::pdf {

#if defined(YAMS_MOBILE_HAVE_ZPDF)

namespace {

// Bounds the decompressed content zpdf will inflate for one page, so a
// hostile stream cannot exhaust a phone's memory.
constexpr std::size_t kPageDecompressLimit = 64U * 1024U * 1024U;

struct Doc {
    ZpdfDocument* handle = nullptr;
    Doc() = default;
    explicit Doc(ZpdfDocument* h) : handle(h) {}
    Doc(const Doc&) = delete;
    Doc& operator=(const Doc&) = delete;
    Doc(Doc&& o) noexcept : handle(o.handle) { o.handle = nullptr; }
    Doc& operator=(Doc&& o) noexcept {
        if (this != &o) {
            reset();
            handle = o.handle;
            o.handle = nullptr;
        }
        return *this;
    }
    ~Doc() { reset(); }
    void reset() noexcept {
        if (handle)
            zpdf_close(handle);
        handle = nullptr;
    }
};

// One cached document, keyed by path and file identity. zpdf documents
// cache fonts as pages are read, so calls on one handle are serialized.
struct Cache {
    std::mutex mutex;
    Doc doc;
    std::string path;
    std::uintmax_t size = 0;
    std::filesystem::file_time_type mtime{};
};

Cache& cache() {
    static Cache c;
    return c;
}

Result<ZpdfDocument*> openCached(Cache& c, const std::string& path) {
    std::error_code ec;
    const auto size = std::filesystem::file_size(path, ec);
    if (ec)
        return Error{ErrorCode::FileNotFound, "PDF not found: " + path};
    const auto mtime = std::filesystem::last_write_time(path, ec);
    if (ec)
        return Error{ErrorCode::IOError, "cannot stat PDF: " + path};
    if (c.doc.handle && c.path == path && c.size == size && c.mtime == mtime)
        return c.doc.handle;
    c.doc.reset();
    Doc d(zpdf_open(path.c_str()));
    if (!d.handle)
        return Error{ErrorCode::InvalidData, "not a readable PDF"};
    zpdf_set_page_decompress_limit(d.handle, kPageDecompressLimit);
    c.doc = std::move(d);
    c.path = path;
    c.size = size;
    c.mtime = mtime;
    return c.doc.handle;
}

struct WordsGuard {
    CWord* ptr = nullptr;
    std::size_t count = 0;
    WordsGuard(CWord* p, std::size_t c) noexcept : ptr(p), count(c) {}
    ~WordsGuard() {
        if (ptr)
            zpdf_free_words(ptr, count);
    }
    WordsGuard(const WordsGuard&) = delete;
    WordsGuard& operator=(const WordsGuard&) = delete;
};

struct BufferGuard {
    std::uint8_t* ptr = nullptr;
    std::size_t len = 0;
    BufferGuard(std::uint8_t* p, std::size_t l) noexcept : ptr(p), len(l) {}
    ~BufferGuard() {
        if (ptr)
            zpdf_free_buffer(ptr, len);
    }
    BufferGuard(const BufferGuard&) = delete;
    BufferGuard& operator=(const BufferGuard&) = delete;
};

// Truncate `s` to at most `maxBytes` without splitting a multi-byte UTF-8 sequence.
void truncateUtf8(std::string& s, std::size_t maxBytes) noexcept {
    if (s.size() <= maxBytes)
        return;
    std::size_t end = maxBytes;
    while (end > 0 && (static_cast<unsigned char>(s[end]) & 0xC0U) == 0x80U)
        --end;
    s.resize(end);
}

nlohmann::json box(const double b[4]) {
    return nlohmann::json::array({b[0], b[1], b[2], b[3]});
}

} // namespace

bool available() noexcept {
    return true;
}

Result<std::string> layoutJson(const std::string& path, int page) {
    if (path.empty())
        return Error{ErrorCode::InvalidArgument, "path is required"};
    if (page < 0)
        return Error{ErrorCode::InvalidArgument, "page must be >= 0"};
    auto& c = cache();
    int count = 0;
    double media[4] = {};
    double crop[4] = {};
    int rotation = 0;
    nlohmann::json words = nlohmann::json::array();
    {
        std::lock_guard lock(c.mutex);
        auto opened = openCached(c, path);
        if (!opened)
            return opened.error();
        ZpdfDocument* h = opened.value();
        count = zpdf_page_count(h);
        if (page >= count)
            return Error{ErrorCode::NotFound, "page out of range"};

        if (zpdf_get_page_geometry(h, page, media, crop, &rotation) != 0)
            return Error{ErrorCode::InvalidData, "page geometry unavailable"};

        std::size_t n = 0;
        WordsGuard wg{zpdf_extract_words(h, page, &n), 0};
        wg.count = n;
        if (wg.ptr) {
            for (std::size_t i = 0; i < wg.count; ++i) {
                std::string text;
                if (wg.ptr[i].text != nullptr && wg.ptr[i].text_len > 0) {
                    text.assign(reinterpret_cast<const char*>(wg.ptr[i].text), wg.ptr[i].text_len);
                }
                words.push_back(
                    nlohmann::json::array({wg.ptr[i].x0, wg.ptr[i].y0, wg.ptr[i].x1, wg.ptr[i].y1,
                                           wg.ptr[i].font_size, std::move(text)}));
            }
        }
    }

    nlohmann::json root;
    root["pageCount"] = count;
    root["page"] = page;
    root["mediaBox"] = box(media);
    root["cropBox"] = box(crop);
    root["rotation"] = rotation;
    root["words"] = std::move(words);
    // Replace rather than throw on text a font maps to invalid UTF-8.
    return root.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

Result<std::string> extractText(const std::string& bytes, std::size_t maxBytes) {
    if (bytes.empty())
        return Error{ErrorCode::InvalidArgument, "empty PDF"};
    // Readers accept the header anywhere in the first 1024 bytes.
    if (std::string_view(bytes).substr(0, 1024).find("%PDF-") == std::string_view::npos)
        return Error{ErrorCode::InvalidData, "not a PDF"};
    // zpdf reads the buffer in place; `bytes` outlives the handle.
    Doc d(zpdf_open_memory(reinterpret_cast<const std::uint8_t*>(bytes.data()), bytes.size()));
    if (!d.handle)
        return Error{ErrorCode::InvalidData, "not a readable PDF"};
    zpdf_set_page_decompress_limit(d.handle, kPageDecompressLimit);
    std::string out;
    const int count = zpdf_page_count(d.handle);
    for (int p = 0; p < count && out.size() < maxBytes; ++p) {
        std::size_t len = 0;
        BufferGuard bg{zpdf_extract_page(d.handle, p, &len), 0};
        bg.len = len;
        if (bg.ptr) {
            if (!out.empty())
                out.push_back('\f');
            out.append(reinterpret_cast<const char*>(bg.ptr), bg.len);
        }
    }
    truncateUtf8(out, maxBytes);
    return out;
}

void closeCached() noexcept {
    auto& c = cache();
    std::lock_guard lock(c.mutex);
    c.doc.reset();
    c.path.clear();
}

#else // !YAMS_MOBILE_HAVE_ZPDF

bool available() noexcept {
    return false;
}

Result<std::string> layoutJson(const std::string&, int) {
    return Error{ErrorCode::NotSupported, "PDF layout needs a build with zpdf"};
}

Result<std::string> extractText(const std::string&, std::size_t) {
    return Error{ErrorCode::NotSupported, "PDF text needs a build with zpdf"};
}

void closeCached() noexcept {}

#endif

} // namespace yams::mobile::pdf
