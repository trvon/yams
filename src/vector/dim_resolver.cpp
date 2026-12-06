#include <yams/vector/dim_resolver.h>

#include <nlohmann/json.hpp>
#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <fstream>

namespace yams::vector::dimres {

std::optional<std::size_t> dim_from_model_name(const std::string& modelName) {
    if (modelName.empty())
        return std::nullopt;

    // Lowercase for comparison
    std::string name = modelName;
    std::transform(name.begin(), name.end(), name.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    // Training-free Simeon defaults and frozen profiles
    if (name == "simeon-default" || name == "simeon")
        return 1024;
    if (name == "simeon-v1-384")
        return 384;

    // Known model dimensions (add new models here)
    if (name.find("minilm") != std::string::npos)
        return 384;
    if (name.find("mpnet") != std::string::npos)
        return 768;
    if (name.find("jina") != std::string::npos)
        return 768;
    if (name.find("nomic") != std::string::npos)
        return 768;
    if (name.find("bge-small") != std::string::npos)
        return 384;
    if (name.find("bge-base") != std::string::npos)
        return 768;
    if (name.find("bge-large") != std::string::npos)
        return 1024;
    if (name.find("e5-small") != std::string::npos)
        return 384;
    if (name.find("e5-base") != std::string::npos)
        return 768;
    if (name.find("e5-large") != std::string::npos)
        return 1024;
    if (name.find("embeddinggemma") != std::string::npos)
        return 768;

    return std::nullopt; // Unknown model - caller must query actual model
}

std::optional<std::size_t> dim_from_model_config(const std::filesystem::path& modelDir) {
    namespace fs = std::filesystem;
    static constexpr const char* kConfigFiles[] = {
        "sentence_bert_config.json",
        "config.json",
        "model.onnx.yams.meta.json",
        "config.json.yams.meta.json",
        "sentence_bert_config.json.yams.meta.json",
    };
    static constexpr const char* kDimKeys[] = {
        "embedding_dimension",   "embedding_dim", "hidden_size",
        "output_embedding_size", "n_embd",        "dim",
    };

    for (const char* configName : kConfigFiles) {
        try {
            std::error_code ec;
            fs::path configPath = modelDir / configName;
            if (!fs::exists(configPath, ec) || ec)
                continue;
            std::ifstream in(configPath);
            if (!in)
                continue;
            nlohmann::json j;
            in >> j;
            if (!j.is_object())
                continue;
            for (const char* key : kDimKeys) {
                if (j.contains(key) && j[key].is_number_integer()) {
                    const auto val = j[key].get<std::int64_t>();
                    if (val > 0)
                        return static_cast<std::size_t>(val);
                }
            }
        } catch (const std::exception&) {
            continue;
        }
    }
    return std::nullopt;
}

std::optional<std::size_t> read_dim_from_sentinel(const std::filesystem::path& dataDir) {
    try {
        namespace fs = std::filesystem;
        fs::path p = dataDir / "vectors_sentinel.json";
        if (!fs::exists(p))
            return std::nullopt;
        std::ifstream in(p);
        if (!in)
            return std::nullopt;
        nlohmann::json j;
        in >> j;
        if (j.contains("embedding_dim"))
            return j["embedding_dim"].get<std::size_t>();
    } catch (const std::exception&) {
        return std::nullopt;
    }
    return std::nullopt;
}

std::size_t resolve_dim(const std::filesystem::path& dataDir, std::size_t generatorDim,
                        std::size_t defaultDim) {
    if (auto s = read_dim_from_sentinel(dataDir))
        return *s;
    if (generatorDim > 0)
        return generatorDim;
    return defaultDim;
}

} // namespace yams::vector::dimres
