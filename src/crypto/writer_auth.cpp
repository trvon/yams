// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/memory_sync/writer_auth.h>

#include <yams/crypto/encoding.h>
#include <yams/crypto/openssl_raii.h>

#include <algorithm>
#include <array>
#include <map>
#include <span>
#include <string_view>
#include <utility>

#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

namespace yams::memory_sync {
namespace {

using Pkey = std::shared_ptr<EVP_PKEY>;

constexpr std::size_t kMaxPemBytes = std::size_t{64} * 1024;
constexpr std::size_t kMaxTrustedKeys = 8192;

std::string opensslDetail(const char* prefix) {
    const std::string detail = yams::crypto::opensslErrorString();
    if (detail.empty() || detail == "unknown OpenSSL error") {
        return std::string(prefix);
    }
    return std::string(prefix) + ": " + detail;
}

Pkey readPublicKey(const std::string& pem) {
    if (pem.empty() || pem.size() > kMaxPemBytes) {
        return {};
    }
    yams::crypto::BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        ERR_clear_error();
        return {};
    }
    Pkey key(PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr),
             yams::crypto::PkeyDeleter{});
    if (!key) {
        ERR_clear_error();
    }
    return key;
}

int rejectEncryptedPem(char* buffer, int size, int readWrite, void* userData) {
    (void)buffer;
    (void)size;
    (void)readWrite;
    (void)userData;
    return 0;
}

Pkey readPrivateKey(const std::string& pem) {
    if (pem.empty() || pem.size() > kMaxPemBytes) {
        return {};
    }
    yams::crypto::BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        ERR_clear_error();
        return {};
    }
    Pkey key(PEM_read_bio_PrivateKey(bio.get(), nullptr, rejectEncryptedPem, nullptr),
             yams::crypto::PkeyDeleter{});
    if (!key) {
        ERR_clear_error();
    }
    return key;
}

bool validKeyId(std::string_view value) {
    return !value.empty() && value.size() <= 128 &&
           std::ranges::all_of(value, [](unsigned char ch) {
               return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                      (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.';
           });
}

bool samePublicKey(EVP_PKEY* lhs, EVP_PKEY* rhs) {
    std::array<unsigned char, 32> left{};
    std::array<unsigned char, 32> right{};
    std::size_t leftSize = left.size();
    std::size_t rightSize = right.size();
    if (EVP_PKEY_get_raw_public_key(lhs, left.data(), &leftSize) != 1 ||
        EVP_PKEY_get_raw_public_key(rhs, right.data(), &rightSize) != 1) {
        ERR_clear_error();
        return false;
    }
    return leftSize == rightSize && std::equal(left.begin(), left.end(), right.begin());
}

struct PrivateBioCleaner {
    BIO* bio{nullptr};
    ~PrivateBioCleaner() noexcept {
        if (bio != nullptr) {
            BUF_MEM* mem = nullptr;
            (void)BIO_ctrl(bio, BIO_C_GET_BUF_MEM_PTR, 0, static_cast<void*>(&mem));
            if (mem != nullptr && mem->data != nullptr && mem->length > 0) {
                OPENSSL_cleanse(mem->data, mem->length);
            }
        }
    }
};

} // namespace

struct WriterAuthenticator::Impl {
    struct KeyEntry {
        Pkey key;
        bool revoked{false};
    };

    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    bool authRequired{false};
    NodeId localWriterId;
    std::string localKeyId;
    Pkey privateKey;
    std::map<std::pair<NodeId, std::string>, KeyEntry> trusted;
};

Result<WriterKeyPair> generateWriterKeyPair() {
    yams::crypto::PkeyCtxPtr context(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr));
    if (!context || EVP_PKEY_keygen_init(context.get()) != 1) {
        return Error{ErrorCode::InternalError,
                     opensslDetail("failed to initialize Ed25519 key generation")};
    }
    EVP_PKEY* rawKey = nullptr;
    if (EVP_PKEY_keygen(context.get(), &rawKey) != 1 || rawKey == nullptr) {
        return Error{ErrorCode::InternalError, opensslDetail("failed to generate Ed25519 key")};
    }
    Pkey key(rawKey, yams::crypto::PkeyDeleter{});
    yams::crypto::BioPtr privateBio(BIO_new(BIO_s_mem()));
    PrivateBioCleaner privateBioCleaner{privateBio.get()};
    yams::crypto::BioPtr publicBio(BIO_new(BIO_s_mem()));
    if (!privateBio || !publicBio ||
        PEM_write_bio_PrivateKey(privateBio.get(), key.get(), nullptr, nullptr, 0, nullptr,
                                 nullptr) != 1 ||
        PEM_write_bio_PUBKEY(publicBio.get(), key.get()) != 1) {
        return Error{ErrorCode::InternalError, opensslDetail("failed to encode Ed25519 key pair")};
    }
    BUF_MEM* privateBuffer = nullptr;
    BUF_MEM* publicBuffer = nullptr;
    (void)BIO_ctrl(privateBio.get(), BIO_C_GET_BUF_MEM_PTR, 0, static_cast<void*>(&privateBuffer));
    (void)BIO_ctrl(publicBio.get(), BIO_C_GET_BUF_MEM_PTR, 0, static_cast<void*>(&publicBuffer));
    if (privateBuffer == nullptr || publicBuffer == nullptr || privateBuffer->length == 0 ||
        publicBuffer->length == 0) {
        ERR_clear_error();
        return Error{ErrorCode::InternalError, "generated Ed25519 key encoding is empty"};
    }
    return WriterKeyPair{.privateKeyPem = std::string(privateBuffer->data, privateBuffer->length),
                         .publicKeyPem = std::string(publicBuffer->data, publicBuffer->length)};
}

WriterAuthenticator::WriterAuthenticator(std::shared_ptr<Impl> impl) : impl_(std::move(impl)) {}

Result<std::shared_ptr<const WriterAuthenticator>>
WriterAuthenticator::create(WriterAuthConfig config, std::string corpusId,
                            std::uint64_t corpusEpoch) {
    yams::crypto::ScopedCleanse cleansePem(config.localPrivateKeyPem);

    if (corpusId.empty() || corpusEpoch == 0) {
        return Error{ErrorCode::InvalidArgument, "writer authentication requires corpus identity"};
    }
    if (config.trustedKeys.size() > kMaxTrustedKeys) {
        return Error{ErrorCode::InvalidArgument, "trusted writer key set exceeds hard limit"};
    }
    auto impl = std::make_shared<Impl>();
    impl->corpusId = std::move(corpusId);
    impl->corpusEpoch = corpusEpoch;
    impl->authRequired = config.required;

    for (const auto& trusted : config.trustedKeys) {
        if (trusted.writerId.empty() || !validKeyId(trusted.keyId) ||
            trusted.publicKeyPem.empty()) {
            return Error{ErrorCode::InvalidArgument, "trusted writer entry is incomplete"};
        }
        auto key = readPublicKey(trusted.publicKeyPem);
        if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
            return Error{ErrorCode::InvalidArgument,
                         "trusted writer key is not a valid Ed25519 public key"};
        }
        if (!impl->trusted
                 .emplace(std::pair{trusted.writerId, trusted.keyId},
                          Impl::KeyEntry{.key = std::move(key), .revoked = trusted.revoked})
                 .second) {
            return Error{ErrorCode::InvalidArgument, "duplicate trusted writer and key identifier"};
        }
    }

    if (!config.localPrivateKeyPem.empty()) {
        if (config.localWriterId.empty() || !validKeyId(config.localKeyId)) {
            return Error{ErrorCode::InvalidArgument, "local signing identity is incomplete"};
        }
        auto privateKey = readPrivateKey(config.localPrivateKeyPem);
        if (!privateKey || EVP_PKEY_base_id(privateKey.get()) != EVP_PKEY_ED25519) {
            return Error{ErrorCode::InvalidArgument,
                         "local writer key is not a valid Ed25519 private key"};
        }
        const auto trusted = impl->trusted.find({config.localWriterId, config.localKeyId});
        if (trusted == impl->trusted.end() || trusted->second.revoked ||
            !samePublicKey(privateKey.get(), trusted->second.key.get())) {
            return Error{ErrorCode::InvalidArgument,
                         "local signing key is not an active trusted writer key"};
        }
        impl->localWriterId = std::move(config.localWriterId);
        impl->localKeyId = std::move(config.localKeyId);
        impl->privateKey = std::move(privateKey);
    }
    if (impl->authRequired && (!impl->privateKey || impl->trusted.empty())) {
        return Error{ErrorCode::InvalidArgument,
                     "required writer authentication needs local and trusted keys"};
    }
    return std::shared_ptr<const WriterAuthenticator>{new WriterAuthenticator(std::move(impl))};
}

bool WriterAuthenticator::required() const noexcept {
    return impl_->authRequired;
}

Result<void> WriterAuthenticator::sign(MemoryIndexRecord& record) const {
    if (!impl_->privateKey || record.origin != impl_->localWriterId ||
        record.corpusId != impl_->corpusId || record.corpusEpoch != impl_->corpusEpoch) {
        return Error{ErrorCode::InvalidState,
                     "writer signing identity does not match the configured corpus"};
    }

    MemoryIndexRecord candidate = record;
    candidate.schemaVersion = kAuthenticatedMemoryIndexSchemaVersion;
    candidate.signatureAlgorithm = std::string(kMemoryIndexSignatureAlgorithm);
    candidate.signingKeyId = impl_->localKeyId;
    candidate.signature.clear();
    if (!candidate.hasValidIdentity(impl_->corpusId, impl_->corpusEpoch, candidate.logicalKey)) {
        return Error{ErrorCode::InvalidData, "cannot sign an invalid memory envelope"};
    }

    const std::string canonical = canonicalEnvelopeBytes(candidate);
    yams::crypto::MdCtxPtr context(EVP_MD_CTX_new());
    if (!context || EVP_DigestSignInit(context.get(), nullptr, nullptr, nullptr,
                                       impl_->privateKey.get()) != 1) {
        return Error{ErrorCode::InternalError,
                     opensslDetail("failed to initialize envelope signing")};
    }
    std::size_t signatureSize = 0;
    if (EVP_DigestSign(context.get(), nullptr, &signatureSize,
                       reinterpret_cast<const unsigned char*>(canonical.data()),
                       canonical.size()) != 1 ||
        signatureSize != 64) {
        return Error{ErrorCode::InternalError, opensslDetail("failed to size Ed25519 signature")};
    }
    std::vector<std::uint8_t> signature(signatureSize);
    if (EVP_DigestSign(context.get(), signature.data(), &signatureSize,
                       reinterpret_cast<const unsigned char*>(canonical.data()),
                       canonical.size()) != 1) {
        return Error{ErrorCode::InternalError, opensslDetail("failed to sign memory envelope")};
    }
    signature.resize(signatureSize);
    candidate.signature = yams::crypto::hexEncode(signature);
    record = std::move(candidate);
    return {};
}

Result<DetachedWriterSignature> WriterAuthenticator::signDigest(std::string_view domain,
                                                                std::string_view digest) const {
    if (!impl_->privateKey || domain.empty() || !isSha256Digest(digest)) {
        return Error{ErrorCode::InvalidState, "detached writer signing input is invalid"};
    }
    std::string canonical;
    try {
        canonical =
            nlohmann::json::array({"yams-detached-writer-signature-v1", std::string(domain),
                                   impl_->corpusId, impl_->corpusEpoch, std::string(digest)})
                .dump();
    } catch (const nlohmann::json::exception& e) {
        return Error{ErrorCode::InvalidArgument,
                     std::string("detached writer signing input is not valid UTF-8: ") + e.what()};
    }
    yams::crypto::MdCtxPtr context(EVP_MD_CTX_new());
    if (!context || EVP_DigestSignInit(context.get(), nullptr, nullptr, nullptr,
                                       impl_->privateKey.get()) != 1) {
        return Error{ErrorCode::InternalError,
                     opensslDetail("failed to initialize detached signing")};
    }
    std::size_t signatureSize = 0;
    if (EVP_DigestSign(context.get(), nullptr, &signatureSize,
                       reinterpret_cast<const unsigned char*>(canonical.data()),
                       canonical.size()) != 1 ||
        signatureSize != 64) {
        return Error{ErrorCode::InternalError, opensslDetail("failed to size detached signature")};
    }
    std::vector<std::uint8_t> signature(signatureSize);
    if (EVP_DigestSign(context.get(), signature.data(), &signatureSize,
                       reinterpret_cast<const unsigned char*>(canonical.data()),
                       canonical.size()) != 1) {
        return Error{ErrorCode::InternalError,
                     opensslDetail("failed to create detached signature")};
    }
    signature.resize(signatureSize);
    return DetachedWriterSignature{.writerId = impl_->localWriterId,
                                   .keyId = impl_->localKeyId,
                                   .algorithm = std::string(kMemoryIndexSignatureAlgorithm),
                                   .signature = yams::crypto::hexEncode(signature)};
}

bool WriterAuthenticator::verifyDigest(const DetachedWriterSignature& signature,
                                       std::string_view domain,
                                       std::string_view digest) const noexcept {
    try {
        if (domain.empty() || !isSha256Digest(digest) ||
            signature.algorithm != kMemoryIndexSignatureAlgorithm) {
            return false;
        }
        const auto trusted = impl_->trusted.find({signature.writerId, signature.keyId});
        if (trusted == impl_->trusted.end() || trusted->second.revoked) {
            return false;
        }
        const auto decoded = yams::crypto::hexDecode(signature.signature, false);
        if (!decoded || decoded->size() != 64) {
            return false;
        }
        const std::string canonical =
            nlohmann::json::array({"yams-detached-writer-signature-v1", std::string(domain),
                                   impl_->corpusId, impl_->corpusEpoch, std::string(digest)})
                .dump();
        yams::crypto::MdCtxPtr context(EVP_MD_CTX_new());
        const bool verified =
            context &&
            EVP_DigestVerifyInit(context.get(), nullptr, nullptr, nullptr,
                                 trusted->second.key.get()) == 1 &&
            EVP_DigestVerify(context.get(), decoded->data(), decoded->size(),
                             reinterpret_cast<const unsigned char*>(canonical.data()),
                             canonical.size()) == 1;
        if (!verified) {
            ERR_clear_error();
        }
        return verified;
    } catch (...) {
        ERR_clear_error();
        return false;
    }
}

bool WriterAuthenticator::verify(const MemoryIndexRecord& record) const noexcept {
    try {
        if (record.schemaVersion != kAuthenticatedMemoryIndexSchemaVersion ||
            record.signatureAlgorithm != kMemoryIndexSignatureAlgorithm ||
            record.corpusId != impl_->corpusId || record.corpusEpoch != impl_->corpusEpoch ||
            !record.hasValidIdentity(impl_->corpusId, impl_->corpusEpoch, record.logicalKey)) {
            return false;
        }
        const auto trusted = impl_->trusted.find({record.origin, record.signingKeyId});
        if (trusted == impl_->trusted.end() || trusted->second.revoked) {
            return false;
        }
        const auto signature = yams::crypto::hexDecode(record.signature, false);
        if (!signature || signature->size() != 64) {
            return false;
        }
        const std::string canonical = canonicalEnvelopeBytes(record);
        yams::crypto::MdCtxPtr context(EVP_MD_CTX_new());
        const bool verified =
            context &&
            EVP_DigestVerifyInit(context.get(), nullptr, nullptr, nullptr,
                                 trusted->second.key.get()) == 1 &&
            EVP_DigestVerify(context.get(), signature->data(), signature->size(),
                             reinterpret_cast<const unsigned char*>(canonical.data()),
                             canonical.size()) == 1;
        if (!verified) {
            ERR_clear_error();
        }
        return verified;
    } catch (...) {
        ERR_clear_error();
        return false;
    }
}

} // namespace yams::memory_sync
