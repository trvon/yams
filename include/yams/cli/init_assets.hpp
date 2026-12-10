#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace yams::cli::init_assets {

struct EmbeddingModel {
    std::string name;
    std::string url;
    std::string description;
    size_t size_mb;
    int dimensions;
};

struct GlinerModel {
    std::string name;
    std::string repo;
    std::string model_file;
    std::string description;
    size_t size_mb;
};

const std::vector<EmbeddingModel>& embeddingModels();
const std::vector<GlinerModel>& glinerModels();
const std::vector<std::string>& glinerTokenizerFiles();
std::string_view yamsSkillContent();

} // namespace yams::cli::init_assets
