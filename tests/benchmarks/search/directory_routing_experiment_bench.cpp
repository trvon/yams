// Directory-tagging & directory-directed search routing experiment benchmark.
// Evaluates:
//   Part 1: Ingestion tagging schemes (T0 none, T1 leaf_dir, T2 ancestors_d4,
//           T3 segments+ancestors, T4 path_tree_native) — ingest time, DB size,
//           metadata rows, scoped lookup latency, and parent-dir subtree coverage.
//   Part 2: Search direction arms (Arm 0 control, Arm 1 pushdown, Arm 2 dir_lex_prior,
//           Arm 3 dir_centroid_prior, Arm 4 dir_hybrid_prior, Arm 5 dir_routed_rescue)
//           over real FTS5 + SimeonLexical + Simeon VectorDatabase + executeSearchV2
//           across 60 stratified judged queries (Classes A/B/C/D, repeats=3).
//   Part 3: Flat-corpus self-gating non-regression gate on BEIR scifact.

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <yams/config/config_helpers.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/corpus_auto_tuner.h>
#include <yams/search/query_router.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/search_engine_v2.h>
#include "../../../src/search/directory_prior_internal.h"
#include <yams/search/simeon_lexical_backend.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/simeon_embedding_backend.h>
#include <yams/vector/vector_database.h>

#include "../../../src/search/search_vector_pipeline_internal.h"

namespace fs = std::filesystem;
using namespace yams;
using namespace yams::metadata;
using namespace yams::search;
using namespace yams::vector;

namespace {

struct RawDoc {
    std::string relPath; // e.g. "src/daemon/components/RepairService.cpp"
    std::string relDir;  // e.g. "src/daemon/components"
    std::string fileName;
    std::string ext;
    std::string content;
    std::string hash;
};

struct JudgedQuery {
    std::string id;
    std::string qclass; // "A", "B", "C", "D"
    std::string text;
    std::string scopeDir; // non-empty for Class D
    std::vector<std::string> relevant;
};

struct QueryMetrics {
    double mrr = 0.0;
    double ndcg = 0.0;
    double recall = 0.0;
    int found = 0;
};

bool isTextExt(const std::string& e) {
    static const std::set<std::string> kOk = {".cpp", ".cc",  ".h",   ".hpp",  ".c",
                                              ".md",  ".txt", ".py",  ".json", ".toml",
                                              ".sh",  ".yml", ".yaml"};
    return kOk.count(e) > 0;
}

std::string readFileText(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    if (!in)
        return {};
    return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

std::vector<RawDoc> loadRepoDocs(const fs::path& root) {
    std::vector<RawDoc> docs;
    std::size_t idx = 0;
    for (const char* sub : {"src", "include", "tests", "docs"}) {
        const fs::path dir = root / sub;
        if (!fs::exists(dir))
            continue;
        for (auto it = fs::recursive_directory_iterator(
                 dir, fs::directory_options::skip_permission_denied);
             it != fs::recursive_directory_iterator(); ++it) {
            const auto& p = it->path();
            const std::string ps = p.generic_string();
            if (ps.find("/build") != std::string::npos || ps.find("/.git") != std::string::npos ||
                ps.find("/third_party") != std::string::npos) {
                continue;
            }
            if (!it->is_regular_file() || !isTextExt(p.extension().string()))
                continue;
            std::error_code ec;
            if (fs::file_size(p, ec) > std::uintmax_t{256} * 1024 || ec)
                continue;
            std::string content = readFileText(p);
            if (content.empty())
                continue;
            fs::path rel = fs::relative(p, root, ec);
            if (ec)
                continue;
            RawDoc d;
            d.relPath = rel.generic_string();
            d.relDir = rel.parent_path().generic_string();
            d.fileName = p.filename().string();
            d.ext = p.extension().string();
            d.content = std::move(content);
            d.hash = "dirbench_" + std::to_string(idx++);
            docs.push_back(std::move(d));
        }
    }
    std::sort(docs.begin(), docs.end(),
              [](const RawDoc& a, const RawDoc& b) { return a.relPath < b.relPath; });
    return docs;
}

std::vector<std::string> splitPathSegments(std::string_view dir) {
    std::vector<std::string> segs;
    std::size_t pos = 0;
    while (pos < dir.size()) {
        while (pos < dir.size() && dir[pos] == '/')
            ++pos;
        std::size_t end = dir.find('/', pos);
        if (end == std::string_view::npos)
            end = dir.size();
        if (end > pos)
            segs.emplace_back(dir.substr(pos, end - pos));
        pos = end;
    }
    return segs;
}

std::vector<std::string> ancestorDirPrefixes(std::string_view relDir, std::size_t maxDepth) {
    const auto segs = splitPathSegments(relDir);
    std::vector<std::string> out;
    std::string cur;
    const std::size_t limit = maxDepth == 0 ? segs.size() : std::min(segs.size(), maxDepth);
    for (std::size_t i = 0; i < limit; ++i) {
        if (!cur.empty())
            cur.push_back('/');
        cur += segs[i];
        out.push_back(cur);
    }
    return out;
}

// Tokenize query or directory path into lowercase alpha-numeric words (splitting /, _, -,
// camelCase).
std::vector<std::string> tokenizeForDir(std::string_view text) {
    static const std::unordered_set<std::string> kStop = {
        "the",  "and",   "for",  "with", "from", "that", "this", "into", "over",  "src", "include",
        "yams", "tests", "unit", "docs", "cpp",  "hpp",  "json", "file", "files", "not", "all"};
    std::vector<std::string> out;
    std::string tok;
    auto flush = [&]() {
        if (tok.size() >= 2 && !kStop.contains(tok)) {
            out.push_back(tok);
        }
        tok.clear();
    };
    for (std::size_t i = 0; i < text.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(text[i]);
        if (std::isalnum(c) != 0) {
            // Split camelCase boundary (e.g. RepairService -> repair, service)
            if (!tok.empty() && std::isupper(c) != 0 &&
                std::islower(static_cast<unsigned char>(text[i - 1])) != 0) {
                flush();
            }
            tok.push_back(static_cast<char>(std::tolower(c)));
        } else {
            flush();
        }
    }
    flush();
    return out;
}

bool isRelevant(const std::string& path, const std::vector<std::string>& rels) {
    for (const auto& r : rels) {
        if (path.find(r) != std::string::npos)
            return true;
    }
    return false;
}

QueryMetrics scoreRanked(const std::vector<std::string>& ranked,
                         const std::vector<std::string>& rels, std::size_t k) {
    QueryMetrics m;
    double dcg = 0.0;
    int hits = 0;
    std::unordered_set<std::size_t> matchedRelIdx;
    for (std::size_t rank = 0; rank < std::min(k, ranked.size()); ++rank) {
        bool hit = false;
        for (std::size_t rIdx = 0; rIdx < rels.size(); ++rIdx) {
            if (ranked[rank].find(rels[rIdx]) != std::string::npos) {
                hit = true;
                matchedRelIdx.insert(rIdx);
            }
        }
        if (hit) {
            dcg += 1.0 / std::log2(static_cast<double>(rank) + 2.0);
            ++hits;
            if (m.mrr == 0.0) {
                m.mrr = 1.0 / static_cast<double>(rank + 1);
            }
        }
    }
    const std::size_t idealN = std::min(rels.size(), k);
    double idcg = 0.0;
    for (std::size_t r = 0; r < idealN; ++r) {
        idcg += 1.0 / std::log2(static_cast<double>(r) + 2.0);
    }
    m.ndcg = idcg > 0.0 ? dcg / idcg : 0.0;
    m.recall = rels.empty()
                   ? 0.0
                   : static_cast<double>(matchedRelIdx.size()) / static_cast<double>(rels.size());
    m.found = hits > 0 ? 1 : 0;
    return m;
}

double percentile(std::vector<double> v, double p) {
    if (v.empty())
        return 0.0;
    std::sort(v.begin(), v.end());
    const double idx = std::clamp(p, 0.0, 1.0) * static_cast<double>(v.size() - 1);
    const auto lo = static_cast<std::size_t>(std::floor(idx));
    const auto hi = static_cast<std::size_t>(std::ceil(idx));
    if (lo == hi)
        return v[lo];
    const double frac = idx - static_cast<double>(lo);
    return v[lo] * (1.0 - frac) + v[hi] * frac;
}

// ============================================================================
// Part 1: Directory Tagging Scheme Benchmark (T0..T4)
// ============================================================================
enum class TagScheme { T0_None, T1_LeafDir, T2_AncestorsD4, T3_SegPlusAnc, T4_PathTreeNative };

std::string schemeName(TagScheme s) {
    switch (s) {
        case TagScheme::T0_None:
            return "T0_none";
        case TagScheme::T1_LeafDir:
            return "T1_leaf_dir";
        case TagScheme::T2_AncestorsD4:
            return "T2_ancestors_d4";
        case TagScheme::T3_SegPlusAnc:
            return "T3_seg_plus_anc";
        case TagScheme::T4_PathTreeNative:
            return "T4_path_tree_native";
    }
    return "unknown";
}

struct TagSchemeBenchResult {
    std::string name;
    double baseIngestMs = 0.0;
    double tagOrTreeMs = 0.0;
    double totalIngestMs = 0.0;
    std::size_t extraRows = 0;
    std::uintmax_t dbBytes = 0;
    double lookupUsP50 = 0.0;
    double lookupUsP95 = 0.0;
    int subtreeCovered = 0;
    int subtreeTotal = 0;
};

TagSchemeBenchResult runTagSchemeBench(TagScheme scheme, const std::vector<RawDoc>& docs,
                                       const std::vector<JudgedQuery>& classDQueries,
                                       const fs::path& tmpDir) {
    TagSchemeBenchResult res;
    res.name = schemeName(scheme);
    const fs::path dbPath = tmpDir / ("scheme_" + res.name + ".db");
    std::error_code ec;
    fs::remove(dbPath, ec);
    fs::remove(dbPath.string() + "-wal", ec);
    fs::remove(dbPath.string() + "-shm", ec);

    ConnectionPoolConfig pcfg;
    ConnectionPool pool(dbPath.string(), pcfg);
    if (!pool.initialize().has_value()) {
        std::fprintf(stderr, "pool init failed for %s\n", res.name.c_str());
        return res;
    }
    MetadataRepository repo(pool);

    const auto tBase0 = std::chrono::steady_clock::now();
    std::vector<DocumentInfo> insertedInfos;
    insertedInfos.reserve(docs.size());
    std::vector<std::int64_t> insertedIds;
    insertedIds.reserve(docs.size());

    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    for (const auto& raw : docs) {
        DocumentInfo d;
        d.filePath = "/" + raw.relPath;
        d.fileName = raw.fileName;
        d.fileExtension = raw.ext;
        d.fileSize = static_cast<int64_t>(raw.content.size());
        d.sha256Hash = raw.hash;
        d.mimeType = "text/plain";
        d.createdTime = now;
        d.modifiedTime = now;
        d.indexedTime = now;
        auto did = repo.insertDocument(d);
        if (!did)
            continue;
        d.id = did.value();
        (void)repo.indexDocumentContent(d.id, raw.fileName, raw.content, "text/plain");
        insertedInfos.push_back(std::move(d));
        insertedIds.push_back(did.value());
    }
    const auto tBase1 = std::chrono::steady_clock::now();
    res.baseIngestMs = std::chrono::duration<double, std::milli>(tBase1 - tBase0).count();

    const auto tTag0 = std::chrono::steady_clock::now();
    if (scheme == TagScheme::T1_LeafDir || scheme == TagScheme::T2_AncestorsD4 ||
        scheme == TagScheme::T3_SegPlusAnc) {
        std::vector<std::tuple<int64_t, std::string, MetadataValue>> batch;
        batch.reserve(docs.size() * 4);
        for (std::size_t i = 0; i < insertedIds.size(); ++i) {
            const auto& raw = docs[i];
            if (scheme == TagScheme::T1_LeafDir) {
                if (!raw.relDir.empty()) {
                    const std::string tag = "dir:" + raw.relDir;
                    batch.emplace_back(insertedIds[i], "tag:" + tag, MetadataValue(tag));
                }
            } else if (scheme == TagScheme::T2_AncestorsD4 || scheme == TagScheme::T3_SegPlusAnc) {
                for (const auto& anc : ancestorDirPrefixes(raw.relDir, 4)) {
                    const std::string tag = "dir:" + anc;
                    batch.emplace_back(insertedIds[i], "tag:" + tag, MetadataValue(tag));
                }
                if (scheme == TagScheme::T3_SegPlusAnc) {
                    std::unordered_set<std::string> seenSeg;
                    for (const auto& seg : splitPathSegments(raw.relDir)) {
                        if (seenSeg.insert(seg).second) {
                            const std::string tag = "seg:" + seg;
                            batch.emplace_back(insertedIds[i], "tag:" + tag, MetadataValue(tag));
                        }
                    }
                }
            }
        }
        res.extraRows = batch.size();
        // Commit in chunks of 4,000 rows for realistic batch write behavior
        for (std::size_t off = 0; off < batch.size(); off += 4000) {
            const std::size_t len = std::min<std::size_t>(4000, batch.size() - off);
            std::vector<std::tuple<int64_t, std::string, MetadataValue>> slice(
                batch.begin() + static_cast<ptrdiff_t>(off),
                batch.begin() + static_cast<ptrdiff_t>(off + len));
            (void)repo.setMetadataBatch(slice);
        }
    } else if (scheme == TagScheme::T4_PathTreeNative) {
        std::vector<std::pair<const DocumentInfo*, int64_t>> pairs;
        pairs.reserve(insertedInfos.size());
        for (std::size_t i = 0; i < insertedInfos.size(); ++i) {
            pairs.emplace_back(&insertedInfos[i], insertedIds[i]);
        }
        (void)repo.upsertPathTreeForDocumentsBatch(pairs);
        res.extraRows = 0; // zero metadata tag rows!
    }
    const auto tTag1 = std::chrono::steady_clock::now();
    res.tagOrTreeMs = std::chrono::duration<double, std::milli>(tTag1 - tTag0).count();
    res.totalIngestMs = res.baseIngestMs + res.tagOrTreeMs;

    // Measure scoped lookup latency & subtree coverage across Class D queries (repeats=3)
    std::vector<double> lookupUs;
    res.subtreeTotal = static_cast<int>(classDQueries.size());
    for (int rep = 0; rep < 3; ++rep) {
        int coveredThisRep = 0;
        for (const auto& q : classDQueries) {
            const auto tl0 = std::chrono::steady_clock::now();
            std::vector<DocumentInfo> matched;
            if (scheme == TagScheme::T0_None) {
                // Baseline has no dir tags; must scan documents via path prefix query
                DocumentQueryOptions qopts;
                qopts.pathPrefix = "/" + q.scopeDir + "/";
                qopts.prefixIsDirectory = true;
                if (auto r = repo.queryDocuments(qopts); r)
                    matched = std::move(r.value());
            } else if (scheme == TagScheme::T4_PathTreeNative) {
                if (auto r = repo.findDocumentsByPathTreePrefix("/" + q.scopeDir, true, 0); r)
                    matched = std::move(r.value());
            } else {
                if (auto r = repo.findDocumentsByTags({"dir:" + q.scopeDir}, false); r)
                    matched = std::move(r.value());
            }
            const double us =
                std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - tl0)
                    .count();
            lookupUs.push_back(us);
            if (rep == 0) {
                bool foundRel = false;
                for (const auto& d : matched) {
                    if (isRelevant(d.filePath, q.relevant)) {
                        foundRel = true;
                        break;
                    }
                }
                if (foundRel)
                    ++coveredThisRep;
            }
        }
        if (rep == 0)
            res.subtreeCovered = coveredThisRep;
    }
    res.lookupUsP50 = percentile(lookupUs, 0.50);
    res.lookupUsP95 = percentile(lookupUs, 0.95);

    pool.shutdown();
    res.dbBytes = fs::exists(dbPath, ec) ? fs::file_size(dbPath, ec) : 0;
    if (fs::exists(dbPath.string() + "-wal", ec))
        res.dbBytes += fs::file_size(dbPath.string() + "-wal", ec);

    fs::remove(dbPath, ec);
    fs::remove(dbPath.string() + "-wal", ec);
    fs::remove(dbPath.string() + "-shm", ec);
    return res;
}

// ============================================================================
// Part 2: Directory-Directed Search Routing Arms (Arms 0..5)
// ============================================================================
struct DirIndexEntry {
    std::string dirPath; // e.g. "src/daemon/components"
    std::unordered_set<std::string> tokens;
    std::unordered_map<std::string, double>
        tfidfTags;               // top-K distinctive terms auto-tagged to this dir
    std::vector<float> centroid; // L2-normalized mean Simeon embedding
    std::vector<int64_t> docIds;
    std::unordered_set<std::string> docHashes;
};

struct DirectoryRouter {
    std::vector<DirIndexEntry> dirs;
    std::unordered_map<std::string, std::size_t> dirByPath;
    std::unordered_map<std::string, double> tokenIdf;
    std::unordered_map<std::string, std::string> hashToRelDir;

    void build(const std::vector<RawDoc>& docs, const std::vector<int64_t>& docIds,
               const std::vector<std::vector<float>>& embeddings) {
        std::unordered_map<std::string, std::vector<std::size_t>> dirToIndices;
        for (std::size_t i = 0; i < docs.size(); ++i) {
            hashToRelDir[docs[i].hash] = docs[i].relDir;
            for (const auto& anc : ancestorDirPrefixes(docs[i].relDir, 4)) {
                dirToIndices[anc].push_back(i);
            }
        }
        std::unordered_map<std::string, int> df;
        dirs.reserve(dirToIndices.size());
        for (const auto& [dirPath, indices] : dirToIndices) {
            // Skip overly broad top-level roots (>40% of corpus) from acting as soft routing
            // targets
            if (indices.size() * 5 > docs.size() * 2)
                continue;
            DirIndexEntry e;
            e.dirPath = dirPath;
            for (const auto& tok : tokenizeForDir(dirPath)) {
                e.tokens.insert(tok);
            }
            for (const auto& tok : e.tokens) {
                df[tok]++;
            }
            std::vector<double> sum;
            for (std::size_t idx : indices) {
                e.docIds.push_back(docIds[idx]);
                e.docHashes.insert(docs[idx].hash);
                const auto& emb = embeddings[idx];
                if (!emb.empty()) {
                    if (sum.empty())
                        sum.resize(emb.size(), 0.0);
                    for (std::size_t d = 0; d < emb.size(); ++d)
                        sum[d] += static_cast<double>(emb[d]);
                }
            }
            if (!sum.empty()) {
                double norm2 = 0.0;
                for (double v : sum)
                    norm2 += v * v;
                const double inv = norm2 > 1e-12 ? 1.0 / std::sqrt(norm2) : 0.0;
                e.centroid.resize(sum.size());
                for (std::size_t d = 0; d < sum.size(); ++d)
                    e.centroid[d] = static_cast<float>(sum[d] * inv);
            }
            dirByPath[dirPath] = dirs.size();
            dirs.push_back(std::move(e));
        }
        const double N = static_cast<double>(std::max<std::size_t>(1, dirs.size()));
        for (const auto& [tok, cnt] : df) {
            tokenIdf[tok] = std::log((N + 1.0) / (static_cast<double>(cnt) + 1.0)) + 1.0;
        }

        // Auto-extract top-16 distinctive TF-IDF content tags per directory node
        // (stored per directory node in path_tree_nodes — 0 extra per-document metadata rows!).
        std::vector<std::unordered_map<std::string, int>> dirTermTf(dirs.size());
        std::unordered_map<std::string, int> dirTermDf;
        for (std::size_t di = 0; di < dirs.size(); ++di) {
            auto& tf = dirTermTf[di];
            const auto& indices = dirToIndices[dirs[di].dirPath];
            for (std::size_t docIdx : indices) {
                // Sample first 1500 chars + filename (mirrors cheap ingestion-time extraction)
                const std::string sample =
                    docs[docIdx].fileName + " " + docs[docIdx].content.substr(0, 1500);
                std::unordered_set<std::string> seenInDoc;
                for (const auto& t : tokenizeForDir(sample)) {
                    if (t.size() >= 3 && seenInDoc.insert(t).second) {
                        tf[t]++;
                    }
                }
            }
            for (const auto& [term, _] : tf) {
                dirTermDf[term]++;
            }
        }
        for (std::size_t di = 0; di < dirs.size(); ++di) {
            std::vector<std::pair<double, std::string>> scoredTerms;
            scoredTerms.reserve(dirTermTf[di].size());
            const double docNorm =
                std::sqrt(static_cast<double>(std::max<std::size_t>(1, dirs[di].docIds.size())));
            for (const auto& [term, cnt] : dirTermTf[di]) {
                const int dfc = dirTermDf[term];
                if (dfc * 3 > static_cast<int>(dirs.size()))
                    continue; // skip ubiquitous boilerplate across >33% of dirs
                const double idf = std::log((N + 1.0) / (static_cast<double>(dfc) + 1.0)) + 1.0;
                const double score = (static_cast<double>(cnt) / docNorm) * idf;
                scoredTerms.emplace_back(score, term);
            }
            const std::size_t keep = std::min<std::size_t>(16, scoredTerms.size());
            std::partial_sort(scoredTerms.begin(),
                              scoredTerms.begin() + static_cast<ptrdiff_t>(keep), scoredTerms.end(),
                              [](const auto& a, const auto& b) { return a.first > b.first; });
            for (std::size_t k = 0; k < keep; ++k) {
                dirs[di].tfidfTags[scoredTerms[k].second] = scoredTerms[k].first;
            }
        }
    }

    bool shouldAutoGate() const { return dirs.size() >= 4; }

    struct RankedDir {
        std::size_t idx = 0;
        double lexScore = 0.0;
        double semScore = 0.0;
        double hybridScore = 0.0;
        double tfidfTagScore = 0.0;
    };

    std::vector<RankedDir> scoreDirectories(const std::string& query,
                                            const std::vector<float>& queryEmb) const {
        const auto qtoks = tokenizeForDir(query);
        std::unordered_set<std::string> uniqQ(qtoks.begin(), qtoks.end());

        std::vector<RankedDir> out;
        out.reserve(dirs.size());
        double maxLex = 0.0;
        double maxTfidf = 0.0;
        double minSem = 1.0, maxSem = -1.0;

        for (std::size_t i = 0; i < dirs.size(); ++i) {
            const auto& d = dirs[i];
            double lex = 0.0;
            double tfidf = 0.0;
            for (const auto& qt : uniqQ) {
                if (d.tokens.contains(qt)) {
                    auto it = tokenIdf.find(qt);
                    const double w = (it != tokenIdf.end() ? it->second : 1.0);
                    lex += w;
                    tfidf += w * 1.5; // path-segment tag match + auto content tags
                }
                if (auto tit = d.tfidfTags.find(qt); tit != d.tfidfTags.end()) {
                    tfidf += std::log1p(tit->second);
                }
            }
            double sem = 0.0;
            if (!queryEmb.empty() && d.centroid.size() == queryEmb.size()) {
                double dot = 0.0;
                for (std::size_t k = 0; k < queryEmb.size(); ++k) {
                    dot += static_cast<double>(queryEmb[k]) * static_cast<double>(d.centroid[k]);
                }
                sem = dot;
            }
            maxLex = std::max(maxLex, lex);
            maxTfidf = std::max(maxTfidf, tfidf);
            minSem = std::min(minSem, sem);
            maxSem = std::max(maxSem, sem);
            out.push_back(RankedDir{i, lex, sem, 0.0, tfidf});
        }
        const double semSpan = maxSem - minSem;
        for (auto& r : out) {
            r.lexScore = maxLex > 0.0 ? r.lexScore / maxLex : 0.0;
            r.tfidfTagScore = maxTfidf > 0.0 ? r.tfidfTagScore / maxTfidf : 0.0;
            r.semScore =
                semSpan > 1e-9 ? std::clamp((r.semScore - minSem) / semSpan, 0.0, 1.0) : 0.0;
            r.hybridScore = (maxLex > 0.0) ? (0.60 * r.lexScore + 0.40 * r.semScore) : r.semScore;
        }
        return out;
    }

    // Best directory score for a given document hash among all ancestor dirs in `scored`.
    double docDirScore(const std::string& docHash, const std::vector<RankedDir>& scored,
                       int mode /*0=lex, 1=sem, 2=hybrid, 3=tfidf_tags*/,
                       const std::unordered_set<std::size_t>* topMFilter = nullptr) const {
        auto it = hashToRelDir.find(docHash);
        if (it == hashToRelDir.end())
            return 0.0;
        double best = 0.0;
        for (const auto& anc : ancestorDirPrefixes(it->second, 4)) {
            auto dit = dirByPath.find(anc);
            if (dit == dirByPath.end())
                continue;
            const std::size_t idx = dit->second;
            if (topMFilter && !topMFilter->contains(idx))
                continue;
            const auto& r = scored[idx];
            const double val =
                mode == 0
                    ? r.lexScore
                    : (mode == 1 ? r.semScore : (mode == 2 ? r.hybridScore : r.tfidfTagScore));
            best = std::max(best, val);
        }
        return best;
    }
};

enum class SearchArmKind {
    Arm0_Control,
    Arm0_StockEngine,
    Arm1_Pushdown,
    Arm2_LexPrior,
    Arm3_CentroidPrior,
    Arm4_HybridPrior,
    Arm5_RoutedRescue,
    Arm6_DirTfidfTags
};

struct ArmSpec {
    std::string name;
    SearchArmKind kind;
    double gamma = 0.0;
    std::size_t topM = 4;
    std::size_t rescueK = 25;
};

struct ArmSummary {
    std::string name;
    double mrrAll = 0.0, ndcgAll = 0.0, recallAll = 0.0;
    std::map<std::string, double> mrrByClass;
    std::map<std::string, double> ndcgByClass;
    std::map<std::string, double> recallByClass;
    int wins = 0, losses = 0, ties = 0;
    double p50Ms = 0.0, p95Ms = 0.0;
};

// Execute one query under an ArmSpec using real FTS5 + SimeonLexical + VectorDatabase +
// fuseSearchCandidates.
std::vector<std::string>
runArmQuery(const ArmSpec& arm, const JudgedQuery& q,
            const std::shared_ptr<MetadataRepository>& repo,
            const std::shared_ptr<VectorDatabase>& vectorDb,
            const std::shared_ptr<EmbeddingGenerator>& embGen, SimeonLexicalBackend* simeonLex,
            const SearchEngineConfig& engineCfg, const CorpusSearchProfile& profile,
            const DirectoryRouter& router,
            const std::shared_ptr<const yams::search::detail::DirectoryPriorIndex>& cachedDirPrior =
                nullptr) {
    const bool isScoped = !q.scopeDir.empty();

    // Arm 0 (control): executeSearchV2 with directory prior disabled (pre-change baseline).
    // Arm 0 (stock): executeSearchV2 with default directory prior + cached DirectoryPriorIndex.
    if (arm.kind == SearchArmKind::Arm0_Control || arm.kind == SearchArmKind::Arm0_StockEngine) {
        SearchParams params;
        params.limit = 10;
        if (isScoped) {
            params.tags = {"dir:" + q.scopeDir};
        }
        SearchEngineConfig cfg = engineCfg;
        cfg.enableDirectoryPrior = (arm.kind == SearchArmKind::Arm0_StockEngine);
        if (arm.gamma > 0.0) {
            cfg.directoryPriorWeight = static_cast<float>(arm.gamma);
        }
        auto resp = executeSearchV2(repo, vectorDb, embGen, simeonLex, {}, q.text, cfg, params,
                                    cfg.enableDirectoryPrior ? cachedDirPrior : nullptr);
        std::vector<std::string> ranked;
        if (resp) {
            for (const auto& r : resp.value().results)
                ranked.push_back(r.document.filePath);
        }
        return ranked;
    }

    // Arms 1..5: use real Stage 1 legs + pushdown for Class D + optional dir directing for
    // unscoped!
    const auto intentMatch = IntentRouteFamily::classify(q.text, {});
    const QueryIntent intent = intentMatch ? intentMatch->label : QueryIntent::Mixed;
    const bool isCodeLike = (intent == QueryIntent::Code || intent == QueryIntent::Path);
    const auto& v2 = engineCfg.v2;
    const size_t poolLimit = std::max<size_t>(v2.candidateLimit, 100);

    std::optional<std::vector<int64_t>> pushedDocIds;
    std::optional<std::unordered_set<std::string>> pushedHashes;
    if (isScoped) {
        // Resolve scoped directory via path_tree_nodes (works for both leaf & parent dirs!)
        auto docsRes = repo->findDocumentsByPathTreePrefix("/" + q.scopeDir, true, 0);
        if (!docsRes || docsRes.value().empty()) {
            return {};
        }
        pushedDocIds.emplace();
        pushedHashes.emplace();
        pushedDocIds->reserve(docsRes.value().size());
        pushedHashes->reserve(docsRes.value().size());
        for (const auto& d : docsRes.value()) {
            pushedDocIds->push_back(d.id);
            if (!d.sha256Hash.empty())
                pushedHashes->insert(d.sha256Hash);
        }
    }

    // Compute query embedding ONLY when needed (matching executeSearchV2's activeAlphaPrior < 1.0f
    // gate, or when a centroid-based routing arm requests it).
    const float activeAlphaPrior = isCodeLike
                                       ? v2.codeLexicalWeight.value_or(profile.codeLexicalWeight)
                                       : v2.proseLexicalWeight.value_or(profile.proseLexicalWeight);
    const bool needVectorLeg = v2.enableVector && vectorDb && embGen && activeAlphaPrior < 1.0f;
    const bool needCentroidEmb = !isScoped && (arm.kind == SearchArmKind::Arm3_CentroidPrior ||
                                               arm.kind == SearchArmKind::Arm4_HybridPrior ||
                                               arm.kind == SearchArmKind::Arm5_RoutedRescue);
    const auto queryEmb = (needVectorLeg || needCentroidEmb) && embGen
                              ? embGen->generateEmbedding(q.text)
                              : std::vector<float>{};

    // Unscoped directory routing (Arms 2..6) when corpus is non-flat
    const bool doDirRoute =
        !isScoped && arm.kind != SearchArmKind::Arm1_Pushdown && router.shouldAutoGate();
    std::vector<DirectoryRouter::RankedDir> dirScores;
    std::unordered_set<std::size_t> topMSet;
    std::vector<int64_t> rescueDocIds;
    if (doDirRoute) {
        dirScores = router.scoreDirectories(q.text, queryEmb);
        std::vector<std::size_t> ord(dirScores.size());
        std::iota(ord.begin(), ord.end(), 0);
        const int mode = (arm.kind == SearchArmKind::Arm2_LexPrior)
                             ? 0
                             : (arm.kind == SearchArmKind::Arm3_CentroidPrior
                                    ? 1
                                    : (arm.kind == SearchArmKind::Arm6_DirTfidfTags ? 3 : 2));
        auto scoreOf = [&](std::size_t i) {
            return mode == 0 ? dirScores[i].lexScore
                             : (mode == 1 ? dirScores[i].semScore
                                          : (mode == 2 ? dirScores[i].hybridScore
                                                       : dirScores[i].tfidfTagScore));
        };
        const std::size_t m = std::min(arm.topM, ord.size());
        std::partial_sort(ord.begin(), ord.begin() + static_cast<ptrdiff_t>(m), ord.end(),
                          [&](std::size_t a, std::size_t b) { return scoreOf(a) > scoreOf(b); });
        std::unordered_set<int64_t> rescueSeen;
        for (std::size_t i = 0; i < m; ++i) {
            if (scoreOf(ord[i]) <= 0.0)
                continue;
            topMSet.insert(ord[i]);
            if (arm.kind == SearchArmKind::Arm5_RoutedRescue) {
                for (int64_t id : router.dirs[ord[i]].docIds) {
                    if (rescueSeen.insert(id).second)
                        rescueDocIds.push_back(id);
                }
            }
        }
    }

    std::unordered_map<int64_t, std::pair<DocumentInfo, std::string>> docCache;
    std::vector<SearchLegCandidate> ftsCands;
    std::vector<SearchLegCandidate> simeonCands;
    std::vector<SearchLegCandidate> vecCands;

    // Stage 1A-1: FTS5 (with allowed-docId pushdown on Class D!)
    {
        auto ftsRes = repo->searchCandidates(q.text, static_cast<int>(poolLimit), 0, pushedDocIds,
                                             !isCodeLike);
        if (ftsRes) {
            for (const auto& row : ftsRes.value().results) {
                SearchLegCandidate c;
                c.documentId = row.document.id;
                c.documentHash = row.document.sha256Hash;
                c.document = row.document;
                c.snippet = row.snippet;
                c.rawScore = std::max(0.0, -row.score);
                docCache.try_emplace(c.documentId, c.document, c.snippet);
                ftsCands.push_back(std::move(c));
            }
        }
    }

    // Arm 5: Routed candidate rescue from top-M directories into FTS pool
    if (arm.kind == SearchArmKind::Arm5_RoutedRescue && !rescueDocIds.empty()) {
        auto rescueRes = repo->searchCandidates(q.text, static_cast<int>(arm.rescueK), 0,
                                                rescueDocIds, !isCodeLike);
        if (rescueRes) {
            std::unordered_set<int64_t> existing;
            for (const auto& c : ftsCands)
                existing.insert(c.documentId);
            for (const auto& row : rescueRes.value().results) {
                if (existing.insert(row.document.id).second) {
                    SearchLegCandidate c;
                    c.documentId = row.document.id;
                    c.documentHash = row.document.sha256Hash;
                    c.document = row.document;
                    c.snippet = row.snippet;
                    c.rawScore = std::max(0.0, -row.score);
                    docCache.try_emplace(c.documentId, c.document, c.snippet);
                    ftsCands.push_back(std::move(c));
                }
            }
        }
    }

    // Stage 1A-2: Simeon lexical leg (pushed down via scoreBanditRouted/allowed set on Class D!)
    if (v2.enableSimeonLexical && simeonLex && simeonLex->ready()) {
        if (isScoped && pushedDocIds && !pushedDocIds->empty()) {
            auto scored = simeonLex->score(q.text, *pushedDocIds);
            if (scored) {
                const auto& sc = scored.value();
                std::vector<std::pair<double, int64_t>> pairs;
                pairs.reserve(pushedDocIds->size());
                for (std::size_t i = 0; i < std::min(sc.size(), pushedDocIds->size()); ++i) {
                    if (sc[i] > 0.0f)
                        pairs.emplace_back(static_cast<double>(sc[i]), (*pushedDocIds)[i]);
                }
                const std::size_t lim = std::min<std::size_t>(poolLimit, pairs.size());
                std::partial_sort(pairs.begin(), pairs.begin() + static_cast<ptrdiff_t>(lim),
                                  pairs.end(),
                                  [](const auto& a, const auto& b) { return a.first > b.first; });
                pairs.resize(lim);
                std::vector<int64_t> missing;
                for (const auto& [_, id] : pairs) {
                    if (!docCache.contains(id))
                        missing.push_back(id);
                }
                if (!missing.empty()) {
                    if (auto hyd = repo->batchGetDocumentsWithContentPreviewByIds(missing, 240);
                        hyd) {
                        for (auto& [id, p] : hyd.value())
                            docCache.try_emplace(id, std::move(p.first), std::move(p.second));
                    }
                }
                for (const auto& [score, id] : pairs) {
                    auto it = docCache.find(id);
                    if (it == docCache.end())
                        continue;
                    SearchLegCandidate c;
                    c.documentId = id;
                    c.documentHash = it->second.first.sha256Hash;
                    c.document = it->second.first;
                    c.snippet = it->second.second;
                    c.rawScore = score;
                    simeonCands.push_back(std::move(c));
                }
            }
        } else {
            SimeonLexicalBackend::QuerySession session(*simeonLex, q.text);
            auto topDec = session.searchTop(poolLimit);
            if (topDec && !topDec.value().candidates.empty()) {
                std::vector<int64_t> missing;
                for (const auto& cand : topDec.value().candidates) {
                    if (cand.document_id > 0 && !docCache.contains(cand.document_id))
                        missing.push_back(cand.document_id);
                }
                if (!missing.empty()) {
                    if (auto hyd = repo->batchGetDocumentsWithContentPreviewByIds(missing, 240);
                        hyd) {
                        for (auto& [id, p] : hyd.value())
                            docCache.try_emplace(id, std::move(p.first), std::move(p.second));
                    }
                }
                for (const auto& cand : topDec.value().candidates) {
                    auto it = docCache.find(cand.document_id);
                    if (it == docCache.end())
                        continue;
                    SearchLegCandidate c;
                    c.documentId = cand.document_id;
                    c.documentHash = it->second.first.sha256Hash;
                    c.document = it->second.first;
                    c.snippet = it->second.second;
                    c.rawScore = std::max(0.0, static_cast<double>(cand.score));
                    simeonCands.push_back(std::move(c));
                }
            }
        }
    }

    // Stage 1B: Dense Vector leg (only when activeAlphaPrior < 1.0f, matching executeSearchV2!)
    if (needVectorLeg && !queryEmb.empty()) {
        Result<std::vector<ComponentResult>> vecRes =
            (isScoped && pushedHashes) ? yams::search::detail::queryVectorIndexPipeline(
                                             repo, vectorDb, queryEmb, engineCfg, poolLimit,
                                             *pushedHashes, CandidateFilterMode::BackendDefault)
                                       : yams::search::detail::queryVectorIndexPipeline(
                                             repo, vectorDb, queryEmb, engineCfg, poolLimit);
        if (vecRes) {
            std::vector<int64_t> missing;
            for (const auto& comp : vecRes.value()) {
                if (comp.documentId > 0 && !docCache.contains(comp.documentId))
                    missing.push_back(comp.documentId);
            }
            if (!missing.empty()) {
                if (auto hyd = repo->batchGetDocumentsWithContentPreviewByIds(missing, 240); hyd) {
                    for (auto& [id, p] : hyd.value())
                        docCache.try_emplace(id, std::move(p.first), std::move(p.second));
                }
            }
            for (const auto& comp : vecRes.value()) {
                SearchLegCandidate c;
                c.documentId = comp.documentId;
                c.documentHash = comp.documentHash;
                c.rawScore = std::max(0.0, static_cast<double>(comp.score));
                if (auto it = docCache.find(comp.documentId); it != docCache.end()) {
                    c.document = it->second.first;
                    c.snippet = comp.snippet.value_or(it->second.second);
                } else {
                    c.document.id = comp.documentId;
                    c.document.sha256Hash = comp.documentHash;
                    c.document.filePath = comp.filePath;
                }
                vecCands.push_back(std::move(c));
            }
        }
    }

    // Stage 2: Convex fusion
    SearchParams params;
    params.limit = 10;
    auto fused = fuseSearchCandidates(ftsCands, simeonCands, vecCands, intent, profile, v2, params,
                                      pushedHashes ? &*pushedHashes : nullptr);

    // Apply soft directory prior for Arms 2..6 (only on unscoped queries when gated on)
    if (doDirRoute && arm.gamma > 0.0 && !fused.results.empty()) {
        const int mode = (arm.kind == SearchArmKind::Arm2_LexPrior)
                             ? 0
                             : (arm.kind == SearchArmKind::Arm3_CentroidPrior
                                    ? 1
                                    : (arm.kind == SearchArmKind::Arm6_DirTfidfTags ? 3 : 2));
        const std::unordered_set<std::size_t>* filterPtr =
            (arm.kind == SearchArmKind::Arm3_CentroidPrior ||
             arm.kind == SearchArmKind::Arm5_RoutedRescue)
                ? &topMSet
                : nullptr;
        for (auto& r : fused.results) {
            const double dScore =
                router.docDirScore(r.document.sha256Hash, dirScores, mode, filterPtr);
            r.score = (1.0 - arm.gamma) * r.score + arm.gamma * dScore;
        }
        std::stable_sort(fused.results.begin(), fused.results.end(),
                         [](const yams::search::SearchResult& a,
                            const yams::search::SearchResult& b) { return a.score > b.score; });
    }

    std::vector<std::string> ranked;
    const std::size_t n = std::min<std::size_t>(10, fused.results.size());
    ranked.reserve(n);
    for (std::size_t i = 0; i < n; ++i)
        ranked.push_back(fused.results[i].document.filePath);
    return ranked;
}

// ============================================================================
// Part 3: BEIR scifact Flat-Corpus Self-Gating Non-Regression Gate
// ============================================================================
void runScifactFlatGate(const fs::path& scifactDir, const fs::path& tmpDir,
                        const std::shared_ptr<EmbeddingGenerator>& embGen) {
    const fs::path corpusFile = scifactDir / "corpus.jsonl";
    const fs::path queriesFile = scifactDir / "queries.jsonl";
    const fs::path qrelsFile = scifactDir / "qrels" / "test.tsv";
    if (!fs::exists(corpusFile) || !fs::exists(queriesFile) || !fs::exists(qrelsFile)) {
        std::printf("\n[Part 3] BEIR scifact not found at %s; skipping flat-corpus gate.\n",
                    scifactDir.string().c_str());
        return;
    }

    std::printf("\n====================================================================\n");
    std::printf("PART 3: Flat-Corpus Non-Regression Gate (BEIR scifact)\n");
    std::printf("====================================================================\n");

    std::vector<RawDoc> docs;
    std::unordered_map<std::string, std::string> idToPath;
    {
        std::ifstream in(corpusFile);
        std::string line;
        while (std::getline(in, line)) {
            if (line.empty())
                continue;
            auto j = nlohmann::json::parse(line, nullptr, false);
            if (j.is_discarded())
                continue;
            const std::string cid = j.value("_id", "");
            const std::string title = j.value("title", "");
            const std::string text = j.value("text", "");
            RawDoc d;
            d.relPath = "scifact/" + cid + ".txt";
            d.relDir = "scifact";
            d.fileName = cid + ".txt";
            d.ext = ".txt";
            d.content = title + "\n" + text;
            d.hash = "sci_" + cid;
            idToPath[cid] = "/" + d.relPath;
            docs.push_back(std::move(d));
        }
    }
    std::unordered_map<std::string, std::string> qText;
    {
        std::ifstream in(queriesFile);
        std::string line;
        while (std::getline(in, line)) {
            if (line.empty())
                continue;
            auto j = nlohmann::json::parse(line, nullptr, false);
            if (j.is_discarded())
                continue;
            qText[j.value("_id", "")] = j.value("text", "");
        }
    }
    std::map<std::string, std::vector<std::string>> qrels;
    {
        std::ifstream in(qrelsFile);
        std::string line;
        std::getline(in, line); // header
        while (std::getline(in, line)) {
            std::string qid, cid;
            int score = 0;
            std::istringstream iss(line);
            if ((iss >> qid >> cid >> score) && score > 0) {
                if (auto it = idToPath.find(cid); it != idToPath.end())
                    qrels[qid].push_back(it->second);
            }
        }
    }
    std::vector<JudgedQuery> queries;
    for (const auto& [qid, rels] : qrels) {
        if (auto it = qText.find(qid); it != qText.end()) {
            JudgedQuery jq;
            jq.id = qid;
            jq.qclass = "FLAT";
            jq.text = it->second;
            jq.relevant = rels;
            queries.push_back(std::move(jq));
        }
    }

    const fs::path dbPath = tmpDir / "scifact_gate.db";
    const fs::path vecPath = tmpDir / "scifact_vec.db";
    std::error_code ec;
    fs::remove(dbPath, ec);
    fs::remove(vecPath, ec);

    ConnectionPoolConfig pcfg;
    ConnectionPool pool(dbPath.string(), pcfg);
    if (!pool.initialize().has_value())
        return;
    auto repo = std::make_shared<MetadataRepository>(pool);

    VectorDatabaseConfig vcfg;
    vcfg.database_path = vecPath.string();
    vcfg.embedding_dim = 384;
    vcfg.use_in_memory = true;
    vcfg.search_engine = VectorSearchEngine::SimeonPqAdc;
    auto vectorDb = std::make_shared<VectorDatabase>(vcfg);
    if (!vectorDb->initialize())
        return;

    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    std::vector<int64_t> docIds;
    std::vector<std::vector<float>> embeddings;
    std::vector<VectorRecord> vecBatch;
    docIds.reserve(docs.size());
    embeddings.reserve(docs.size());
    vecBatch.reserve(docs.size());

    for (const auto& raw : docs) {
        DocumentInfo d;
        d.filePath = "/" + raw.relPath;
        d.fileName = raw.fileName;
        d.fileExtension = raw.ext;
        d.fileSize = static_cast<int64_t>(raw.content.size());
        d.sha256Hash = raw.hash;
        d.mimeType = "text/plain";
        d.createdTime = now;
        d.modifiedTime = now;
        d.indexedTime = now;
        auto did = repo->insertDocument(d);
        if (!did)
            continue;
        (void)repo->indexDocumentContent(did.value(), raw.fileName, raw.content, "text/plain");
        DocumentContent dc;
        dc.documentId = did.value();
        dc.contentText = raw.content;
        dc.contentLength = static_cast<int64_t>(raw.content.size());
        dc.extractionMethod = "bench";
        dc.language = "en";
        (void)repo->insertContent(dc);
        docIds.push_back(did.value());
        auto emb = embGen->generateEmbedding(raw.content.substr(0, 1500));
        VectorRecord vr;
        vr.chunk_id = raw.hash + "_0";
        vr.document_hash = raw.hash;
        vr.embedding = emb;
        vecBatch.push_back(std::move(vr));
        embeddings.push_back(std::move(emb));
    }
    (void)vectorDb->insertVectorsBatch(vecBatch);

    SimeonLexicalBackend::Config scfg;
    scfg.strategy_router_enabled = true;
    scfg.fragment_geometry_enabled = false;
    scfg.concept_mining_enabled = true;
    SimeonLexicalBackend simeonLex(scfg);
    (void)simeonLex.buildAsync(repo);
    while (!simeonLex.ready())
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

    DirectoryRouter router;
    router.build(docs, docIds, embeddings);
    std::printf("scifact indexed: docs=%zu queries=%zu routed_dirs=%zu auto_gate_active=%s\n",
                docs.size(), queries.size(), router.dirs.size(),
                router.shouldAutoGate() ? "YES" : "NO (self-gated OFF)");

    SearchEngineConfig ecfg;
    CorpusSearchProfile profile;
    if (auto st = repo->getCorpusStats(); st)
        profile = CorpusAutoTuner::deriveProfile(st.value());
    auto cachedDirPrior = yams::search::detail::buildDirectoryPriorIndex(*repo);

    const std::vector<ArmSpec> gateArms = {
        {"Stock_dirPrior_OFF", SearchArmKind::Arm0_Control, 0.0, 4, 25},
        {"Stock_dirPrior_ON", SearchArmKind::Arm0_StockEngine, 0.15, 4, 25},
    };
    for (const auto& arm : gateArms) {
        double sumMrr = 0.0, sumNdcg = 0.0, sumRec = 0.0;
        std::vector<double> latMs;
        for (const auto& q : queries) {
            const auto t0 = std::chrono::steady_clock::now();
            auto ranked = runArmQuery(arm, q, repo, vectorDb, embGen, &simeonLex, ecfg, profile,
                                      router, cachedDirPrior);
            latMs.push_back(
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0)
                    .count());
            auto m = scoreRanked(ranked, q.relevant, 10);
            sumMrr += m.mrr;
            sumNdcg += m.ndcg;
            sumRec += m.recall;
        }
        const double n = static_cast<double>(std::max<std::size_t>(1, queries.size()));
        std::printf("  %-20s MRR@10=%.4f nDCG@10=%.4f Recall@10=%.4f p50=%.2fms p95=%.2fms\n",
                    arm.name.c_str(), sumMrr / n, sumNdcg / n, sumRec / n, percentile(latMs, 0.50),
                    percentile(latMs, 0.95));
    }
    pool.shutdown();
    fs::remove(dbPath, ec);
    fs::remove(vecPath, ec);
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);
    const fs::path root = argc > 1 ? fs::path(argv[1]) : fs::path("/Users/trevon/work/tools/yams");
    const fs::path qpath =
        argc > 2 ? fs::path(argv[2])
                 : root / "tests/benchmarks/relevance/yams_directory_routing_queries.json";

    std::vector<JudgedQuery> queries;
    std::vector<JudgedQuery> classDQueries;
    {
        std::ifstream in(qpath);
        if (!in) {
            std::fprintf(stderr, "Cannot open queries JSON: %s\n", qpath.string().c_str());
            return 1;
        }
        nlohmann::json j;
        in >> j;
        for (const auto& item : j["queries"]) {
            JudgedQuery q;
            q.id = item.value("id", "");
            q.qclass = item.value("class", "A");
            q.text = item.value("query", "");
            q.scopeDir = item.value("scope_dir", "");
            for (const auto& r : item["relevant"])
                q.relevant.push_back(r.get<std::string>());
            if (q.qclass == "D")
                classDQueries.push_back(q);
            queries.push_back(std::move(q));
        }
    }

    const auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    const fs::path tmpDir = fs::temp_directory_path() / ("yams_dir_exp_" + std::to_string(ts));
    fs::create_directories(tmpDir);

    std::printf("Loading repo corpus from %s ...\n", root.string().c_str());
    const auto docs = loadRepoDocs(root);
    std::unordered_set<std::string> uniqueLeafDirs;
    for (const auto& d : docs)
        uniqueLeafDirs.insert(d.relDir);
    std::printf("Loaded %zu docs across %zu unique leaf directories; %zu stratified queries.\n",
                docs.size(), uniqueLeafDirs.size(), queries.size());

    // ========================================================================
    // PART 1: Tagging Schemes (T0..T4)
    // ========================================================================
    std::printf("\n====================================================================\n");
    std::printf("PART 1: Ingestion Directory Tagging Schemes (T0..T4)\n");
    std::printf("====================================================================\n");
    std::printf("%-20s %9s %9s %9s %10s %10s %10s %10s %9s\n", "Scheme", "Base(ms)", "Tag(ms)",
                "Tot(ms)", "ExtraRows", "DB(KiB)", "LookP50us", "LookP95us", "Subtree");
    for (TagScheme s : {TagScheme::T0_None, TagScheme::T1_LeafDir, TagScheme::T2_AncestorsD4,
                        TagScheme::T3_SegPlusAnc, TagScheme::T4_PathTreeNative}) {
        auto r = runTagSchemeBench(s, docs, classDQueries, tmpDir);
        std::printf("%-20s %9.1f %9.1f %9.1f %10zu %10.1f %10.1f %10.1f %4d/%-4d\n", r.name.c_str(),
                    r.baseIngestMs, r.tagOrTreeMs, r.totalIngestMs, r.extraRows,
                    static_cast<double>(r.dbBytes) / 1024.0, r.lookupUsP50, r.lookupUsP95,
                    r.subtreeCovered, r.subtreeTotal);
    }

    // ========================================================================
    // PART 2: Build Full Hybrid Corpus (FTS5 + SimeonLexical + Simeon 384d Vectors + PathTree)
    // ========================================================================
    std::printf("\n====================================================================\n");
    std::printf("PART 2: Directory-Directed Search Routing Arms (Arms 0..5, repeats=3)\n");
    std::printf("====================================================================\n");

    EmbeddingConfig embCfg;
    embCfg.backend = EmbeddingConfig::Backend::Simeon;
    embCfg.embedding_dim = 384;
    embCfg.model_name = "simeon-default";
    auto simeonBackend = makeSimeonBackend(embCfg);
    if (!simeonBackend || !simeonBackend->initialize()) {
        std::fprintf(stderr, "Failed to initialize Simeon embedding backend\n");
        return 1;
    }
    auto embGen = std::make_shared<EmbeddingGenerator>(std::move(simeonBackend), embCfg);
    if (!embGen->initialize()) {
        std::fprintf(stderr, "Failed to initialize EmbeddingGenerator: %s\n",
                     embGen->getLastError().c_str());
        return 1;
    }
    const auto probeEmb = embGen->generateEmbedding("probe simeon vector");
    if (probeEmb.empty()) {
        std::fprintf(stderr, "Probe embedding returned empty! err=%s\n",
                     embGen->getLastError().c_str());
        return 1;
    }
    std::printf("Simeon EmbeddingGenerator ready: dim=%zu\n", probeEmb.size());

    const fs::path mainDbPath = tmpDir / "main_corpus.db";
    const fs::path mainVecPath = tmpDir / "main_vectors.db";
    ConnectionPoolConfig pcfg;
    ConnectionPool pool(mainDbPath.string(), pcfg);
    if (!pool.initialize().has_value()) {
        std::fprintf(stderr, "Failed to initialize main metadata DB\n");
        return 1;
    }
    auto repo = std::make_shared<MetadataRepository>(pool);

    VectorDatabaseConfig vcfg;
    vcfg.database_path = mainVecPath.string();
    vcfg.embedding_dim = 384;
    vcfg.use_in_memory = true;
    vcfg.search_engine = VectorSearchEngine::SimeonPqAdc;
    auto vectorDb = std::make_shared<VectorDatabase>(vcfg);
    if (!vectorDb->initialize()) {
        std::fprintf(stderr, "Failed to initialize VectorDatabase\n");
        return 1;
    }

    const auto tBuild0 = std::chrono::steady_clock::now();
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    std::vector<int64_t> docIds;
    std::vector<DocumentInfo> docInfos;
    std::vector<std::vector<float>> embeddings;
    std::vector<VectorRecord> vecBatch;
    std::vector<std::tuple<int64_t, std::string, MetadataValue>> tagBatch;
    docIds.reserve(docs.size());
    docInfos.reserve(docs.size());
    embeddings.reserve(docs.size());
    vecBatch.reserve(docs.size());
    tagBatch.reserve(docs.size() * 4);

    for (const auto& raw : docs) {
        DocumentInfo d;
        d.filePath = "/" + raw.relPath;
        d.fileName = raw.fileName;
        d.fileExtension = raw.ext;
        d.fileSize = static_cast<int64_t>(raw.content.size());
        d.sha256Hash = raw.hash;
        d.mimeType = "text/plain";
        d.createdTime = now;
        d.modifiedTime = now;
        d.indexedTime = now;
        auto did = repo->insertDocument(d);
        if (!did)
            continue;
        d.id = did.value();
        (void)repo->indexDocumentContent(d.id, raw.fileName, raw.content, "text/plain");
        DocumentContent dc;
        dc.documentId = d.id;
        dc.contentText = raw.content;
        dc.contentLength = static_cast<int64_t>(raw.content.size());
        dc.extractionMethod = "bench";
        dc.language = "en";
        (void)repo->insertContent(dc);

        auto emb = embGen->generateEmbedding(raw.content.substr(0, 2000));
        VectorRecord vr;
        vr.chunk_id = raw.hash + "_0";
        vr.document_hash = raw.hash;
        vr.embedding = emb;
        vecBatch.push_back(std::move(vr));

        for (const auto& anc : ancestorDirPrefixes(raw.relDir, 4)) {
            const std::string tag = "dir:" + anc;
            tagBatch.emplace_back(d.id, "tag:" + tag, MetadataValue(tag));
        }

        docIds.push_back(d.id);
        docInfos.push_back(std::move(d));
        embeddings.push_back(std::move(emb));
    }
    (void)vectorDb->insertVectorsBatch(vecBatch);
    for (std::size_t off = 0; off < tagBatch.size(); off += 4000) {
        const std::size_t len = std::min<std::size_t>(4000, tagBatch.size() - off);
        std::vector<std::tuple<int64_t, std::string, MetadataValue>> slice(
            tagBatch.begin() + static_cast<ptrdiff_t>(off),
            tagBatch.begin() + static_cast<ptrdiff_t>(off + len));
        (void)repo->setMetadataBatch(slice);
    }
    {
        std::vector<std::pair<const DocumentInfo*, int64_t>> pairs;
        pairs.reserve(docInfos.size());
        for (std::size_t i = 0; i < docInfos.size(); ++i)
            pairs.emplace_back(&docInfos[i], docIds[i]);
        (void)repo->upsertPathTreeForDocumentsBatch(pairs);
    }

    SimeonLexicalBackend::Config scfg;
    scfg.strategy_router_enabled = true;
    scfg.fragment_geometry_enabled = false;
    scfg.concept_mining_enabled = true;
    SimeonLexicalBackend simeonLex(scfg);
    (void)simeonLex.buildAsync(repo);
    while (!simeonLex.ready())
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

    DirectoryRouter router;
    router.build(docs, docIds, embeddings);
    const double buildS =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - tBuild0).count();
    std::printf("Hybrid corpus built in %.2fs (docs=%zu, dirs_in_router=%zu, vectors=%zu)\n\n",
                buildS, docs.size(), router.dirs.size(), vecBatch.size());

    // Oracle Directory Routing Diagnostic (hit@1, hit@3, hit@5 on Classes A/B/C)
    std::printf("Oracle Directory Routing Hit Rate (Classes A, B, C — 45 unscoped queries):\n");
    for (int mode = 0; mode < 4; ++mode) {
        const char* mname = mode == 0 ? "dir_lexical"
                                      : (mode == 1 ? "dir_centroid"
                                                   : (mode == 2 ? "dir_hybrid" : "dir_tfidf_tags"));
        std::map<std::string, int> hit1, hit3, hit5, tot;
        for (const auto& q : queries) {
            if (q.qclass == "D")
                continue;
            const auto qEmb = embGen->generateEmbedding(q.text);
            const auto scored = router.scoreDirectories(q.text, qEmb);
            std::vector<std::size_t> ord(scored.size());
            std::iota(ord.begin(), ord.end(), 0);
            auto val = [&](std::size_t i) {
                return mode == 0
                           ? scored[i].lexScore
                           : (mode == 1
                                  ? scored[i].semScore
                                  : (mode == 2 ? scored[i].hybridScore : scored[i].tfidfTagScore));
            };
            std::sort(ord.begin(), ord.end(),
                      [&](std::size_t a, std::size_t b) { return val(a) > val(b); });
            std::unordered_set<std::string> trueDirs;
            for (const auto& r : q.relevant) {
                const auto p = fs::path(r).parent_path().generic_string();
                for (const auto& anc : ancestorDirPrefixes(p, 4))
                    trueDirs.insert(anc);
            }
            int bestRank = 9999;
            for (std::size_t rk = 0; rk < std::min<std::size_t>(5, ord.size()); ++rk) {
                if (val(ord[rk]) <= 0.0)
                    break;
                if (trueDirs.contains(router.dirs[ord[rk]].dirPath)) {
                    bestRank = static_cast<int>(rk + 1);
                    break;
                }
            }
            tot[q.qclass]++;
            tot["ALL"]++;
            if (bestRank <= 1) {
                hit1[q.qclass]++;
                hit1["ALL"]++;
            }
            if (bestRank <= 3) {
                hit3[q.qclass]++;
                hit3["ALL"]++;
            }
            if (bestRank <= 5) {
                hit5[q.qclass]++;
                hit5["ALL"]++;
            }
        }
        std::printf(
            "  %-13s ALL: @1=%4.1f%% @3=%4.1f%% @5=%4.1f%% | A@3=%4.1f%% B@3=%4.1f%% C@3=%4.1f%%\n",
            mname, 100.0 * hit1["ALL"] / tot["ALL"], 100.0 * hit3["ALL"] / tot["ALL"],
            100.0 * hit5["ALL"] / tot["ALL"], 100.0 * hit3["A"] / tot["A"],
            100.0 * hit3["B"] / tot["B"], 100.0 * hit3["C"] / tot["C"]);
    }

    // Run Arms 0..5 with repeats=3
    SearchEngineConfig engineCfg;
    CorpusSearchProfile profile;
    if (auto st = repo->getCorpusStats(); st)
        profile = CorpusAutoTuner::deriveProfile(st.value());
    auto cachedDirPrior = yams::search::detail::buildDirectoryPriorIndex(*repo);

    const std::vector<ArmSpec> arms = {
        {"Arm0_no_dir_prior", SearchArmKind::Arm0_Control, 0.00, 4, 25},
        {"Stock_dirPrior15", SearchArmKind::Arm0_StockEngine, 0.15, 4, 25},
        {"Stock_dirPrior20", SearchArmKind::Arm0_StockEngine, 0.20, 4, 25},
        {"Arm1_pushdown", SearchArmKind::Arm1_Pushdown, 0.00, 4, 25},
        {"Arm2_lex_g15", SearchArmKind::Arm2_LexPrior, 0.15, 4, 25},
        {"Arm2_lex_g20", SearchArmKind::Arm2_LexPrior, 0.20, 4, 25},
    };

    std::vector<double> baselineMrrPerQ(queries.size(), 0.0);
    std::printf("\n%-17s %7s %7s %7s | %6s %6s %6s %6s | %9s | %7s %7s\n", "Arm", "MRR@10",
                "nDCG10", "Rec@10", "A_MRR", "B_MRR", "C_Rec", "D_MRR", "W/L/T", "p50ms", "p95ms");
    for (std::size_t aIdx = 0; aIdx < arms.size(); ++aIdx) {
        const auto& arm = arms[aIdx];
        std::vector<double> latMs;
        std::vector<double> qMrr(queries.size(), 0.0);
        std::vector<double> qNdcg(queries.size(), 0.0);
        std::vector<double> qRec(queries.size(), 0.0);
        constexpr int kRepeats = 3;
        for (int rep = 0; rep < kRepeats; ++rep) {
            for (std::size_t qi = 0; qi < queries.size(); ++qi) {
                const auto t0 = std::chrono::steady_clock::now();
                auto ranked = runArmQuery(arm, queries[qi], repo, vectorDb, embGen, &simeonLex,
                                          engineCfg, profile, router, cachedDirPrior);
                const double ms =
                    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0)
                        .count();
                latMs.push_back(ms);
                if (rep == 0) {
                    auto m = scoreRanked(ranked, queries[qi].relevant, 10);
                    qMrr[qi] = m.mrr;
                    qNdcg[qi] = m.ndcg;
                    qRec[qi] = m.recall;
                }
            }
        }
        if (aIdx == 0)
            baselineMrrPerQ = qMrr;

        ArmSummary s;
        s.name = arm.name;
        std::map<std::string, int> clsCnt;
        for (std::size_t qi = 0; qi < queries.size(); ++qi) {
            const auto& cl = queries[qi].qclass;
            clsCnt[cl]++;
            s.mrrAll += qMrr[qi];
            s.ndcgAll += qNdcg[qi];
            s.recallAll += qRec[qi];
            s.mrrByClass[cl] += qMrr[qi];
            s.ndcgByClass[cl] += qNdcg[qi];
            s.recallByClass[cl] += qRec[qi];
            if (qMrr[qi] > baselineMrrPerQ[qi] + 1e-6)
                ++s.wins;
            else if (qMrr[qi] + 1e-6 < baselineMrrPerQ[qi])
                ++s.losses;
            else
                ++s.ties;
        }
        const double n = static_cast<double>(queries.size());
        s.mrrAll /= n;
        s.ndcgAll /= n;
        s.recallAll /= n;
        for (auto& [cl, cnt] : clsCnt) {
            s.mrrByClass[cl] /= static_cast<double>(cnt);
            s.ndcgByClass[cl] /= static_cast<double>(cnt);
            s.recallByClass[cl] /= static_cast<double>(cnt);
        }
        s.p50Ms = percentile(latMs, 0.50);
        s.p95Ms = percentile(latMs, 0.95);

        char wlt[32];
        std::snprintf(wlt, sizeof(wlt), "%2d/%2d/%2d", s.wins, s.losses, s.ties);
        std::printf("%-17s %7.4f %7.4f %7.4f | %6.4f %6.4f %6.4f %6.4f | %9s | %7.2f %7.2f\n",
                    s.name.c_str(), s.mrrAll, s.ndcgAll, s.recallAll, s.mrrByClass["A"],
                    s.mrrByClass["B"], s.recallByClass["C"], s.mrrByClass["D"], wlt, s.p50Ms,
                    s.p95Ms);
    }

    // Class D isolated latency comparison: Arm 0 (post-filter) vs Arm 1 (pushdown)
    {
        std::vector<double> dLat0, dLat1;
        double dRec0 = 0.0, dRec1 = 0.0;
        for (int rep = 0; rep < 3; ++rep) {
            for (const auto& q : classDQueries) {
                auto t0 = std::chrono::steady_clock::now();
                auto r0 = runArmQuery(arms[0], q, repo, vectorDb, embGen, &simeonLex, engineCfg,
                                      profile, router);
                dLat0.push_back(
                    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0)
                        .count());
                auto t1 = std::chrono::steady_clock::now();
                auto r1 = runArmQuery(arms[1], q, repo, vectorDb, embGen, &simeonLex, engineCfg,
                                      profile, router);
                dLat1.push_back(
                    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t1)
                        .count());
                if (rep == 0) {
                    dRec0 += scoreRanked(r0, q.relevant, 10).recall;
                    dRec1 += scoreRanked(r1, q.relevant, 10).recall;
                }
            }
        }
        const double dn = static_cast<double>(std::max<std::size_t>(1, classDQueries.size()));
        std::printf("\nClass D Scoped Queries Isolated (15 queries x 3 repeats):\n");
        std::printf("  Arm0_control (post-filter): Recall@10=%.4f p50=%.2fms p95=%.2fms\n",
                    dRec0 / dn, percentile(dLat0, 0.50), percentile(dLat0, 0.95));
        std::printf("  Arm1_pushdown (path_tree):  Recall@10=%.4f p50=%.2fms p95=%.2fms\n",
                    dRec1 / dn, percentile(dLat1, 0.50), percentile(dLat1, 0.95));
    }

    pool.shutdown();

    // ========================================================================
    // PART 3: BEIR scifact Flat-Corpus Gate
    // ========================================================================
    if (auto home = yams::config::getenv_optional("HOME"); home && !home->empty()) {
        runScifactFlatGate(fs::path(*home) / ".cache/yams/benchmarks/scifact", tmpDir, embGen);
    }

    std::error_code ec;
    fs::remove_all(tmpDir, ec);
    return 0;
}
