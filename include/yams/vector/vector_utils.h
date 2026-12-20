#pragma once

#include <span>
#include <vector>

namespace yams::vector::vector_utils {

/// Normalize a vector to unit length. Returns a copy of the input unchanged if its norm is zero.
std::vector<float> normalize(std::span<const float> vector);

/// Cosine similarity between two float spans. Returns 0.0 when the sizes
/// differ or either span has zero norm. Extracted from the static
/// VectorDatabase::computeCosineSimilarity so vector backends do not depend
/// on the storage-class header for pure math helpers.
double computeCosineSimilarity(std::span<const float> a, std::span<const float> b);

} // namespace yams::vector::vector_utils
