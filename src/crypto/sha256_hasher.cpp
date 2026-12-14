#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>
#include <array>
#include <fstream>
#include <stdexcept>
#include <vector>
#include <openssl/evp.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/hasher.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

namespace yams::crypto {

namespace {

Result<std::string> hashFileImpl(const std::filesystem::path& path,
                                 const IContentHasher::ProgressCallback& progressCallback) {
    std::error_code dirEc;
    if (std::filesystem::is_directory(path, dirEc) && !dirEc) {
        return Error{ErrorCode::IOError, fmt::format("Cannot hash directory: {}", path.string())};
    }

    std::ifstream file(path, std::ios::binary);
    if (!file.is_open()) {
        std::error_code existsEc;
        const bool exists = std::filesystem::exists(path, existsEc);
        const auto code = (!exists && !existsEc) ? ErrorCode::FileNotFound : ErrorCode::IOError;
        return Error{code, fmt::format("Failed to open file: {}", path.string())};
    }

    MdCtxPtr ctx(EVP_MD_CTX_new());
    if (!ctx || EVP_DigestInit_ex(ctx.get(), EVP_sha256(), nullptr) != 1) {
        return Error{ErrorCode::InternalError,
                     "Failed to initialize SHA256 for hashFile: " + opensslErrorString()};
    }

    constexpr size_t bufferSize = DEFAULT_BUFFER_SIZE;
    std::vector<std::byte> buffer(bufferSize);

    std::error_code sizeEc;
    uint64_t fileSize = std::filesystem::file_size(path, sizeEc);
    if (sizeEc) {
        fileSize = 0;
    }
    uint64_t processed = 0;

    while (file) {
        file.read(reinterpret_cast<char*>(buffer.data()), static_cast<std::streamsize>(bufferSize));
        const auto bytesRead = file.gcount();

        if (bytesRead > 0) {
            if (EVP_DigestUpdate(ctx.get(), buffer.data(), static_cast<size_t>(bytesRead)) != 1) {
                return Error{ErrorCode::InternalError,
                             "Failed to update SHA256 for hashFile: " + opensslErrorString()};
            }
            processed += static_cast<uint64_t>(bytesRead);

            if (progressCallback) {
                progressCallback(processed, fileSize);
            }
        }
    }

    if (file.bad() || (!file.eof() && file.fail())) {
        return Error{ErrorCode::IOError, fmt::format("Failed to read file: {}", path.string())};
    }

    std::array<std::uint8_t, EVP_MAX_MD_SIZE> hash{};
    unsigned int hashLen = 0;
    if (EVP_DigestFinal_ex(ctx.get(), hash.data(), &hashLen) != 1) {
        return Error{ErrorCode::InternalError,
                     "Failed to finalize SHA256 for hashFile: " + opensslErrorString()};
    }

    return hexEncode(std::span<const std::uint8_t>(hash.data(), hashLen));
}

} // namespace

// SHA256Hasher instances are NOT thread-safe. Create one per thread.
struct SHA256Hasher::Impl {
    MdCtxPtr ctx;
    ProgressCallback progressCallback;

    Impl() : ctx(EVP_MD_CTX_new()) {
        if (!ctx) {
            throw std::runtime_error("Failed to create EVP_MD_CTX: " + opensslErrorString());
        }
    }

    ~Impl() = default;

    // Delete copy operations
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;

    // Default move operations preserve both ctx and progressCallback
    Impl(Impl&&) noexcept = default;
    Impl& operator=(Impl&&) noexcept = default;
};

SHA256Hasher::SHA256Hasher() : pImpl(std::make_unique<Impl>()) {
    if (EVP_DigestInit_ex(pImpl->ctx.get(), EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("Failed to initialize SHA256: " + opensslErrorString());
    }
}

SHA256Hasher::~SHA256Hasher() = default;

SHA256Hasher::SHA256Hasher(SHA256Hasher&&) noexcept = default;
SHA256Hasher& SHA256Hasher::operator=(SHA256Hasher&&) noexcept = default;

void SHA256Hasher::init() {
    if (!pImpl || !pImpl->ctx) {
        throw std::runtime_error("SHA256Hasher is in a moved-from state");
    }
    if (EVP_DigestInit_ex(pImpl->ctx.get(), EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("Failed to initialize SHA256: " + opensslErrorString());
    }
}

void SHA256Hasher::update(std::span<const std::byte> data) {
    if (!pImpl || !pImpl->ctx) {
        throw std::runtime_error("SHA256Hasher is in a moved-from state");
    }
    if (data.empty()) {
        return;
    }
    if (EVP_DigestUpdate(pImpl->ctx.get(), data.data(), data.size()) != 1) {
        throw std::runtime_error("Failed to update SHA256: " + opensslErrorString());
    }
}

std::string SHA256Hasher::finalize() {
    if (!pImpl || !pImpl->ctx) {
        throw std::runtime_error("SHA256Hasher is in a moved-from state");
    }
    std::array<std::uint8_t, EVP_MAX_MD_SIZE> hash{};
    unsigned int hashLen = 0;

    if (EVP_DigestFinal_ex(pImpl->ctx.get(), hash.data(), &hashLen) != 1) {
        throw std::runtime_error("Failed to finalize SHA256: " + opensslErrorString());
    }

    std::string result = hexEncode(std::span<const std::uint8_t>(hash.data(), hashLen));

    // Reset for potential reuse
    if (EVP_DigestInit_ex(pImpl->ctx.get(), EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("Failed to re-initialize SHA256 after finalize: " +
                                 opensslErrorString());
    }

    return result;
}

std::string SHA256Hasher::hashFile(const std::filesystem::path& path) {
    if (!pImpl) {
        throw std::runtime_error("SHA256Hasher is in a moved-from state");
    }
    auto res = hashFileImpl(path, pImpl->progressCallback);
    if (!res) {
        throw std::runtime_error(res.error().message);
    }
    return std::move(res.value());
}

std::future<Result<std::string>> SHA256Hasher::hashFileAsync(const std::filesystem::path& path) {
    if (!pImpl) {
        std::promise<Result<std::string>> promise;
        promise.set_value(Error{ErrorCode::InvalidState, "SHA256Hasher is in a moved-from state"});
        return promise.get_future();
    }
    ProgressCallback callback = pImpl->progressCallback;
    return std::async(
        std::launch::async, [path, callback = std::move(callback)]() -> Result<std::string> {
            try {
                auto res = hashFileImpl(path, callback);
                if (!res) {
                    spdlog::error("Failed to hash file {}: {}", path.string(), res.error().message);
                }
                return res;
            } catch (const std::exception& e) {
                spdlog::error("Failed to hash file {}: {}", path.string(), e.what());
                return Error{ErrorCode::InternalError, e.what()};
            }
        });
}

void SHA256Hasher::setProgressCallback(ProgressCallback callback) {
    if (!pImpl) {
        throw std::runtime_error("SHA256Hasher is in a moved-from state");
    }
    pImpl->progressCallback = std::move(callback);
}

std::string SHA256Hasher::hash(std::span<const std::byte> data) {
    auto raw = sha256Raw(std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(data.data()), data.size()));
    if (!raw) {
        throw std::runtime_error(raw.error().message);
    }
    return hexEncode(raw.value());
}

std::unique_ptr<IContentHasher> createSHA256Hasher() {
    return std::make_unique<SHA256Hasher>();
}

} // namespace yams::crypto
