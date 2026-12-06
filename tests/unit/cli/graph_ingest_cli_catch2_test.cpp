// End-to-end `yams graph ingest` / `yams graph remove` against a private embedded corpus.
#include "embedded_cli_fixture.h"

#include <catch2/catch_test_macros.hpp>

#include <map>
#include <set>

using nlohmann::json;
using yams::test::EmbeddedCorpus;

namespace {

json parseJson(const yams::test::CliRun& r) {
    auto parsed = json::parse(r.out, nullptr, false);
    INFO("stdout: " << r.out << "\nstderr: " << r.err);
    REQUIRE_FALSE(parsed.is_discarded());
    return parsed;
}

constexpr const char* kPayload = R"({
  "nodes": [
    {"node_key": "paper:a", "type": "paper", "label": "A", "properties": {"ns": "pb"}},
    {"node_key": "paper:b", "type": "paper", "label": "B", "properties": {"ns": "pb"}},
    {"node_key": "note:z", "type": "note", "label": "Z"}
  ],
  "edges": [
    {"src_node_key": "paper:a", "dst_node_key": "paper:b", "relation": "cites",
     "properties": {"ns": "pb"}},
    {"src_node_key": "paper:a", "dst_node_key": "paper:missing", "relation": "cites",
     "properties": {"ns": "pb"}},
    {"src_node_key": "note:z", "dst_node_key": "paper:a", "relation": "about"}
  ]
})";

} // namespace

TEST_CASE("graph ingest and remove round-trip through the CLI", "[cli][graph][ingest][e2e]") {
    EmbeddedCorpus corpus("yams_graph_ingest_cli_");

    auto first = corpus.run({"graph", "ingest", "--file", "-", "--json"}, kPayload);
    REQUIRE(first.rc == 0);
    auto j = parseJson(first);
    CHECK(j["success"] == true);
    CHECK(j["nodes_inserted"] == 3);
    CHECK(j["edges_inserted"] == 2);
    CHECK(j["chunks_committed"] == 2);
    CHECK(j["chunks_total"] == 2);
    REQUIRE(j["unresolved_edges"].size() == 1);
    CHECK(j["unresolved_edges"][0]["dst_node_key"] == "paper:missing");
    CHECK(j["ns_conflicts"].empty());

    auto again = corpus.run({"graph", "ingest", "-f", "-", "--json"}, kPayload);
    REQUIRE(again.rc == 0);
    j = parseJson(again);
    CHECK(j["nodes_updated"] == 3);
    CHECK(j["edges_updated"] == 2);

    // Taking over a row owned by nobody is refused and reported, not applied.
    auto takeover =
        corpus.run({"graph", "ingest", "-f", "-", "--json"},
                   R"({"nodes":[{"node_key":"note:z","type":"note","properties":{"ns":"pb"}}]})");
    REQUIRE(takeover.rc == 0);
    j = parseJson(takeover);
    CHECK(j["nodes_skipped"] == 1);
    REQUIRE(j["ns_conflicts"].size() == 1);
    CHECK(j["ns_conflicts"][0]["reason"] == "ns_change");

    auto dry = corpus.run({"graph", "remove", "--ns", "pb", "--dry-run", "--json"});
    REQUIRE(dry.rc == 0);
    j = parseJson(dry);
    CHECK(j["nodes_removed"] == 2);
    CHECK(j["foreign_edges_removed"] == 1);

    auto refused = corpus.run({"graph", "remove", "--ns", "pb", "--json"});
    CHECK(refused.rc != 0);
    j = parseJson(refused);
    CHECK(j["refused"] == true);
    CHECK(j["success"] == false);
    CHECK((refused.out + refused.err).find("--include-foreign-edges") != std::string::npos);

    auto removed =
        corpus.run({"graph", "remove", "--ns", "pb", "--include-foreign-edges", "--json"});
    REQUIRE(removed.rc == 0);
    j = parseJson(removed);
    CHECK(j["refused"] == false);
    CHECK(j["nodes_removed"] == 2);
    CHECK(j["edges_removed"] == 2);

    auto gone = corpus.run({"graph", "--node-key", "paper:a"});
    CHECK(gone.rc != 0);
    auto kept = corpus.run({"graph", "--node-key", "note:z"});
    CHECK(kept.rc == 0);
}

TEST_CASE("graph ingest rejects malformed namespaces and document_hash before writing",
          "[cli][graph][ingest][e2e]") {
    EmbeddedCorpus corpus("yams_graph_ingest_cli_bad_");
    for (const auto* payload : {R"({"nodes":[{"node_key":"a","properties":{"ns":""}}]})",
                                R"({"nodes":[{"node_key":"a","properties":{"ns":5}}]})",
                                R"({"nodes":[{"node_key":"a","properties":{"ns":{}}}]})",
                                R"({"nodes":[{"node_key":"a"}],"document_hash":"abc"})"}) {
        auto r = corpus.run({"graph", "ingest", "-f", "-"}, payload);
        INFO(payload << " -> " << r.out << r.err);
        CHECK(r.rc != 0);
    }
    auto none = corpus.run({"graph", "--node-key", "a"});
    CHECK(none.rc != 0);
}

TEST_CASE("graph ingest --strict fails on refused rows and unresolved edges",
          "[cli][graph][ingest][e2e]") {
    EmbeddedCorpus corpus("yams_graph_ingest_cli_strict_");
    constexpr const char* kUnresolved = R"({"ns":"pb","nodes":[{"node_key":"paper:s",
        "properties":{"ns":"pb"}}],"edges":[{"src_node_key":"paper:s",
        "dst_node_key":"paper:none","relation":"cites","properties":{"ns":"pb"}}]})";

    auto lenient = corpus.run({"graph", "ingest", "-f", "-"}, kUnresolved);
    CHECK(lenient.rc == 0);
    auto strict = corpus.run({"graph", "ingest", "-f", "-", "--strict", "--json"}, kUnresolved);
    CHECK(strict.rc != 0);
    auto j = parseJson(strict);
    CHECK(j["nodes_updated"] == 1); // the written rows stay written
    CHECK((strict.out + strict.err).find("strict") != std::string::npos);

    // An alias on a node another namespace owns is refused under the request's ns.
    auto alias = corpus.run({"graph", "ingest", "-f", "-", "--strict"},
                            R"({"ns":"other","aliases":[{"node_key":"paper:s","alias":"s"}]})");
    CHECK(alias.rc != 0);
}

TEST_CASE("graph link creates typed provenance chains and surfaces them via yams graph",
          "[cli][graph][link][e2e]") {
    EmbeddedCorpus corpus("yams_graph_link_cli_");

    const auto specHash = corpus.addText("spec", "Design specification for typed graph edges.");
    const auto resultHash = corpus.addText("result", "Experiment results supporting the spec.");
    const auto reviewHash = corpus.addText("review", "Peer review contradicting initial results.");
    const auto paperHash = corpus.addText("paper", "Final paper superseding the review.");

    // Link spec --supports--> result (interleaved --rel between positionals).
    auto link1 = corpus.run({"graph", "link", "spec", "--rel", "supports", "result", "--json"});
    INFO("link1 stdout: " << link1.out << "\nstderr: " << link1.err);
    REQUIRE(link1.rc == 0);
    auto j1 = parseJson(link1);
    CHECK(j1["action"] == "link");
    CHECK(j1["success"] == true);
    CHECK(j1["src_node_key"] == "doc:" + specHash);
    CHECK(j1["dst_node_key"] == "doc:" + resultHash);
    CHECK(j1["relation"] == "supports");
    CHECK(j1["weight"] == 1.0);
    CHECK(j1["edges_inserted"] == 1);
    CHECK(j1["edges_skipped"] == 0);

    // Link result --contradicts--> review with --weight, --ns, --note, --prop.
    auto link2 =
        corpus.run({"graph", "link", "result", "--rel", "CONTRADICTS", "review", "--weight", "0.75",
                    "--ns", "audit", "--note", "recheck metric", "--prop", "source=ci", "--json"});
    INFO("link2 stdout: " << link2.out << "\nstderr: " << link2.err);
    REQUIRE(link2.rc == 0);
    auto j2 = parseJson(link2);
    CHECK(j2["relation"] == "contradicts");
    CHECK(j2["weight"] == 0.75);
    CHECK(j2["ns"] == "audit");
    CHECK(j2["properties"]["note"] == "recheck metric");
    CHECK(j2["properties"]["source"] == "ci");
    CHECK(j2["edges_inserted"] == 1);

    // Link review --supersedes--> paper using hash prefix and explicit doc:<hash>.
    auto link3 = corpus.run({"graph", "link", reviewHash.substr(0, 12), "--rel", "supersedes",
                             "doc:" + paperHash, "--json"});
    INFO("link3 stdout: " << link3.out << "\nstderr: " << link3.err);
    REQUIRE(link3.rc == 0);
    auto j3 = parseJson(link3);
    CHECK(j3["src_node_key"] == "doc:" + reviewHash);
    CHECK(j3["dst_node_key"] == "doc:" + paperHash);
    CHECK(j3["relation"] == "supersedes");
    CHECK(j3["edges_inserted"] == 1);

    // `yams graph --name spec` surfaces custom typed edge `supports`.
    auto byName = corpus.run({"graph", "--name", "spec", "--json"});
    INFO("byName stdout: " << byName.out << "\nstderr: " << byName.err);
    REQUIRE(byName.rc == 0);
    auto jName = parseJson(byName);
    CHECK(jName["graphEnabled"] == true);
    REQUIRE(jName["related"].size() == 1);
    CHECK(jName["related"][0]["hash"] == resultHash);
    CHECK(jName["related"][0]["relationship"] == "supports");
    CHECK(jName["related"][0]["distance"] == 1);

    // `yams graph --name spec --depth 3` surfaces the entire 3-hop custom provenance chain.
    auto byNameDepth3 = corpus.run({"graph", "--name", "spec", "--depth", "3", "--json"});
    INFO("byNameDepth3 stdout: " << byNameDepth3.out << "\nstderr: " << byNameDepth3.err);
    REQUIRE(byNameDepth3.rc == 0);
    auto jDepth3 = parseJson(byNameDepth3);
    std::map<std::string, std::pair<std::string, int>> relByHash;
    for (const auto& rel : jDepth3["related"]) {
        relByHash[rel["hash"].get<std::string>()] = {rel["relationship"].get<std::string>(),
                                                     rel["distance"].get<int>()};
    }
    REQUIRE(relByHash.size() == 3);
    CHECK(relByHash[resultHash] == std::pair<std::string, int>{"supports", 1});
    CHECK(relByHash[reviewHash] == std::pair<std::string, int>{"contradicts", 2});
    CHECK(relByHash[paperHash] == std::pair<std::string, int>{"supersedes", 3});

    // `yams graph --name spec -r supports` filters cleanly by relation.
    auto filteredMatch = corpus.run({"graph", "--name", "spec", "-r", "supports", "--json"});
    INFO("filteredMatch stdout: " << filteredMatch.out << "\nstderr: " << filteredMatch.err);
    REQUIRE(filteredMatch.rc == 0);
    auto jMatch = parseJson(filteredMatch);
    CHECK(jMatch["graphEnabled"] == true);
    REQUIRE(jMatch["related"].size() == 1);
    CHECK(jMatch["related"][0]["hash"] == resultHash);
    CHECK(jMatch["related"][0]["relationship"] == "supports");

    // Non-matching relation returns empty related without same_directory noise.
    auto filteredMiss = corpus.run({"graph", "--name", "spec", "-r", "contradicts", "--json"});
    INFO("filteredMiss stdout: " << filteredMiss.out << "\nstderr: " << filteredMiss.err);
    REQUIRE(filteredMiss.rc == 0);
    auto jMiss = parseJson(filteredMiss);
    CHECK(jMiss["graphEnabled"] == true);
    CHECK(jMiss["related"].empty());

    // Hash lookup with `-r supports` honors the relation filter too.
    auto byHashFiltered = corpus.run({"graph", specHash, "-r", "supports", "--json"});
    INFO("byHashFiltered stdout: " << byHashFiltered.out << "\nstderr: " << byHashFiltered.err);
    REQUIRE(byHashFiltered.rc == 0);
    auto jHash = parseJson(byHashFiltered);
    REQUIRE(jHash["related"].size() == 1);
    CHECK(jHash["related"][0]["hash"] == resultHash);
    CHECK(jHash["related"][0]["relationship"] == "supports");

    // `yams graph --node-key doc:<specHash> --depth 3` traverses the 3-hop provenance chain.
    auto chain = corpus.run({"graph", "--node-key", "doc:" + specHash, "--depth", "3", "--json"});
    INFO("chain stdout: " << chain.out << "\nstderr: " << chain.err);
    REQUIRE(chain.rc == 0);
    auto jChain = parseJson(chain);
    std::map<std::string, int> nodeDist;
    for (const auto& n : jChain["connectedNodes"]) {
        nodeDist[n["nodeKey"].get<std::string>()] = n["distance"].get<int>();
    }
    CHECK(nodeDist["doc:" + resultHash] == 1);
    CHECK(nodeDist["doc:" + reviewHash] == 2);
    CHECK(nodeDist["doc:" + paperHash] == 3);
    std::set<std::string> edgeRelations;
    for (const auto& e : jChain["edges"]) {
        edgeRelations.insert(e["relation"].get<std::string>());
    }
    CHECK(edgeRelations.count("supports") == 1);
    CHECK(edgeRelations.count("contradicts") == 1);
    CHECK(edgeRelations.count("supersedes") == 1);

    // Idempotent re-linking does not duplicate edges; lower weight on un-namespaced edge skips.
    auto relinkSame =
        corpus.run({"graph", "link", "spec", "--rel", "supports", "result", "--json"});
    REQUIRE(relinkSame.rc == 0);
    auto jRelink = parseJson(relinkSame);
    CHECK(jRelink["edges_inserted"] == 0);
    CHECK(jRelink["edges_updated"] == 1);

    auto relinkLower = corpus.run(
        {"graph", "link", "spec", "--rel", "supports", "result", "--weight", "0.2", "--json"});
    REQUIRE(relinkLower.rc == 0);
    auto jLower = parseJson(relinkLower);
    CHECK(jLower["edges_inserted"] == 0);
    CHECK(jLower["edges_skipped"] == 1);

    auto afterRelink = corpus.run({"graph", "--name", "spec", "-r", "supports", "--json"});
    REQUIRE(afterRelink.rc == 0);
    CHECK(parseJson(afterRelink)["related"].size() == 1);

    // Human-readable output prints a crisp summary line, and namespace conflicts fail cleanly.
    auto humanOut = corpus.run({"graph", "link", "spec", "--rel", "cites", "paper"});
    REQUIRE(humanOut.rc == 0);
    CHECK(humanOut.out.find("Linked doc:" + specHash + " -[cites]-> doc:" + paperHash) !=
          std::string::npos);

    auto nsConflict = corpus.run(
        {"graph", "link", "result", "--rel", "contradicts", "review", "--ns", "other_ns"});
    CHECK(nsConflict.rc != 0);
    CHECK((nsConflict.out + nsConflict.err).find("Namespace conflict") != std::string::npos);

    // Namespaced edge cleanup via `yams graph remove --ns audit` removes only the audit edge.
    auto removed = corpus.run({"graph", "remove", "--ns", "audit", "--json"});
    INFO("removed stdout: " << removed.out << "\nstderr: " << removed.err);
    REQUIRE(removed.rc == 0);
    auto jRem = parseJson(removed);
    CHECK(jRem["nodes_removed"] == 0);
    CHECK(jRem["edges_removed"] == 1);

    auto afterRemove = corpus.run({"graph", "--name", "result", "-r", "contradicts", "--json"});
    REQUIRE(afterRemove.rc == 0);
    CHECK(parseJson(afterRemove)["related"].empty());
}

TEST_CASE("graph link resolves existing non-document KG nodes and reports missing endpoints",
          "[cli][graph][link][e2e]") {
    EmbeddedCorpus corpus("yams_graph_link_cli_nodes_");

    const auto docHash = corpus.addText("claim", "A claim referencing an external entity.");

    // Seed an entity node and a custom-prefixed node via `graph ingest`.
    auto seed =
        corpus.run({"graph", "ingest", "-f", "-", "--json"},
                   R"({"nodes":[{"node_key":"entity:einstein","type":"entity","label":"Einstein"},)"
                   R"({"node_key":"paper:relativity","type":"paper","label":"Relativity"}]})");
    REQUIRE(seed.rc == 0);

    auto linkEntity =
        corpus.run({"graph", "link", "claim", "--rel", "mentions", "entity:einstein", "--json"});
    INFO("linkEntity stdout: " << linkEntity.out << "\nstderr: " << linkEntity.err);
    REQUIRE(linkEntity.rc == 0);
    auto jEntity = parseJson(linkEntity);
    CHECK(jEntity["src_node_key"] == "doc:" + docHash);
    CHECK(jEntity["dst_node_key"] == "entity:einstein");
    CHECK(jEntity["edges_inserted"] == 1);

    // Fallback custom node key lookup (`paper:relativity`).
    auto linkFallback = corpus.run(
        {"graph", "link", "entity:einstein", "--rel", "authored", "paper:relativity", "--json"});
    INFO("linkFallback stdout: " << linkFallback.out << "\nstderr: " << linkFallback.err);
    REQUIRE(linkFallback.rc == 0);
    CHECK(parseJson(linkFallback)["dst_node_key"] == "paper:relativity");

    // Missing source and destination report crisp errors naming which endpoint was missing.
    auto badSrc = corpus.run({"graph", "link", "missing_src", "--rel", "supports", "claim"});
    CHECK(badSrc.rc != 0);
    CHECK((badSrc.out + badSrc.err).find("source") != std::string::npos);
    CHECK((badSrc.out + badSrc.err).find("missing_src") != std::string::npos);

    auto badDst = corpus.run({"graph", "link", "claim", "--rel", "supports", "missing_dst"});
    CHECK(badDst.rc != 0);
    CHECK((badDst.out + badDst.err).find("destination") != std::string::npos);
    CHECK((badDst.out + badDst.err).find("missing_dst") != std::string::npos);

    auto badKnown = corpus.run({"graph", "link", "claim", "--rel", "supports", "entity:missing"});
    CHECK(badKnown.rc != 0);
    CHECK((badKnown.out + badKnown.err).find("destination") != std::string::npos);
    CHECK((badKnown.out + badKnown.err).find("entity:missing") != std::string::npos);

    // Invalid weight rejected cleanly.
    auto badWeight =
        corpus.run({"graph", "link", "claim", "--rel", "supports", "entity:einstein", "-w", "-1"});
    CHECK(badWeight.rc != 0);
}

TEST_CASE("graph link parses non-greedy --prop, flexible flag orders, and hex-named docs",
          "[cli][graph][link][e2e]") {
    EmbeddedCorpus corpus("yams_graph_link_cli_parse_");

    const auto specHash = corpus.addText("spec", "Spec content for argument parsing tests.");
    const auto resultHash = corpus.addText("result", "Result content for argument parsing tests.");
    const auto hexDocHash =
        corpus.addText("deadbeef", "Document whose logical name looks like a hex hash prefix.");

    // --prop before <dst> with trailing --json must not swallow <dst>.
    auto propBeforeDst = corpus.run({"graph", "link", "spec", "--rel", "supports", "--prop",
                                     "source=ci", "--prop", "tier=1", "result", "--json"});
    INFO("propBeforeDst stdout: " << propBeforeDst.out << "\nstderr: " << propBeforeDst.err);
    REQUIRE(propBeforeDst.rc == 0);
    auto jBeforeDst = parseJson(propBeforeDst);
    CHECK(jBeforeDst["src_node_key"] == "doc:" + specHash);
    CHECK(jBeforeDst["dst_node_key"] == "doc:" + resultHash);
    CHECK(jBeforeDst["relation"] == "supports");
    CHECK(jBeforeDst["properties"]["source"] == "ci");
    CHECK(jBeforeDst["properties"]["tier"] == "1");

    // --prop placed before both positionals must not swallow <src> or <dst>.
    auto propBeforeBoth = corpus.run(
        {"graph", "link", "--prop", "source=ci", "spec", "result", "--rel", "verifies", "--json"});
    INFO("propBeforeBoth stdout: " << propBeforeBoth.out << "\nstderr: " << propBeforeBoth.err);
    REQUIRE(propBeforeBoth.rc == 0);
    auto jBeforeBoth = parseJson(propBeforeBoth);
    CHECK(jBeforeBoth["src_node_key"] == "doc:" + specHash);
    CHECK(jBeforeBoth["dst_node_key"] == "doc:" + resultHash);
    CHECK(jBeforeBoth["relation"] == "verifies");
    CHECK(jBeforeBoth["properties"]["source"] == "ci");

    // Flexible flag orderings: `<src> <dst> --rel ...`, `--rel ... <src> <dst>`, global `--json`.
    auto relAfter = corpus.run({"graph", "link", "spec", "result", "--rel", "refines", "--json"});
    INFO("relAfter stdout: " << relAfter.out << "\nstderr: " << relAfter.err);
    REQUIRE(relAfter.rc == 0);
    CHECK(parseJson(relAfter)["relation"] == "refines");

    auto relBefore = corpus.run({"graph", "link", "--rel", "extends", "spec", "result", "--json"});
    INFO("relBefore stdout: " << relBefore.out << "\nstderr: " << relBefore.err);
    REQUIRE(relBefore.rc == 0);
    CHECK(parseJson(relBefore)["relation"] == "extends");

    auto globalJson = corpus.run({"--json", "graph", "link", "spec", "--rel", "cites", "result"});
    INFO("globalJson stdout: " << globalJson.out << "\nstderr: " << globalJson.err);
    REQUIRE(globalJson.rc == 0);
    CHECK(parseJson(globalJson)["relation"] == "cites");

    // Logical document named `deadbeef` (8 hex chars) falls back from hash lookup to name lookup.
    auto hexNamed =
        corpus.run({"graph", "link", "deadbeef", "--rel", "supports", "spec", "--json"});
    INFO("hexNamed stdout: " << hexNamed.out << "\nstderr: " << hexNamed.err);
    REQUIRE(hexNamed.rc == 0);
    auto jHex = parseJson(hexNamed);
    CHECK(jHex["src_node_key"] == "doc:" + hexDocHash);
    CHECK(jHex["dst_node_key"] == "doc:" + specHash);
    CHECK(jHex["edges_inserted"] == 1);
}
