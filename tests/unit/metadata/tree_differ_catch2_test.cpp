// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <unordered_map>

#include <yams/metadata/tree_builder.h>
#include <yams/metadata/tree_differ.h>

namespace fs = std::filesystem;
using namespace yams::metadata;

namespace {

TreeNode createEmptyTree() {
    return TreeNode();
}

TreeNode createSimpleTree() {
    TreeNode tree;
    TreeEntry entry;
    entry.mode = 0100644;
    entry.name = "file1.txt";
    entry.hash = "0000000000000000000000000000000000000000000000000000000000000001";
    entry.isDirectory = false;
    entry.size = 100;
    tree.addEntry(entry);
    return tree;
}

TreeNode createTreeWithMultipleFiles() {
    TreeNode tree;

    TreeEntry f1;
    f1.mode = 0100644;
    f1.name = "a.txt";
    f1.hash = "000000000000000000000000000000000000000000000000000000000000000a";
    f1.isDirectory = false;
    f1.size = 50;
    tree.addEntry(f1);

    TreeEntry f2;
    f2.mode = 0100644;
    f2.name = "b.txt";
    f2.hash = "000000000000000000000000000000000000000000000000000000000000000b";
    f2.isDirectory = false;
    f2.size = 75;
    tree.addEntry(f2);

    TreeEntry f3;
    f3.mode = 0100644;
    f3.name = "c.txt";
    f3.hash = "000000000000000000000000000000000000000000000000000000000000000c";
    f3.isDirectory = false;
    f3.size = 120;
    tree.addEntry(f3);

    return tree;
}

} // namespace

TEST_CASE("TreeDiffer: empty trees produce no changes", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createEmptyTree();
    TreeNode target = createEmptyTree();

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 0);
    CHECK(result.value().filesAdded == 0);
    CHECK(result.value().filesDeleted == 0);
    CHECK(result.value().filesModified == 0);
}

TEST_CASE("TreeDiffer: identical trees produce no changes", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode tree = createSimpleTree();

    auto result = differ.computeDiff(tree, tree);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 0);
    CHECK(result.value().filesAdded == 0);
    CHECK(result.value().filesDeleted == 0);
}

TEST_CASE("TreeDiffer: file added", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createEmptyTree();
    TreeNode target = createSimpleTree();

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().filesAdded == 1);
    CHECK(result.value().filesDeleted == 0);

    const auto& change = result.value().changes[0];
    CHECK(change.type == ChangeType::Added);
    CHECK(change.newPath == "file1.txt");
    CHECK(change.newHash == "0000000000000000000000000000000000000000000000000000000000000001");
    CHECK_FALSE(change.isDirectory);
}

TEST_CASE("TreeDiffer: file deleted", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createSimpleTree();
    TreeNode target = createEmptyTree();

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().filesAdded == 0);
    CHECK(result.value().filesDeleted == 1);

    const auto& change = result.value().changes[0];
    CHECK(change.type == ChangeType::Deleted);
    CHECK(change.oldPath == "file1.txt");
    CHECK(change.oldHash == "0000000000000000000000000000000000000000000000000000000000000001");
}

TEST_CASE("TreeDiffer: file modified", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createSimpleTree();

    // Create target with modified file hash
    TreeNode target;
    TreeEntry modified;
    modified.mode = 0100644;
    modified.name = "file1.txt";
    modified.hash = "0000000000000000000000000000000000000000000000000000000000000011";
    modified.isDirectory = false;
    modified.size = 200;
    target.addEntry(modified);

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().filesModified == 1);

    const auto& change = result.value().changes[0];
    CHECK(change.type == ChangeType::Modified);
    CHECK(change.oldPath == "file1.txt");
    CHECK(change.newPath == "file1.txt");
    CHECK(change.oldHash == "0000000000000000000000000000000000000000000000000000000000000001");
    CHECK(change.newHash == "0000000000000000000000000000000000000000000000000000000000000011");
}

TEST_CASE("TreeDiffer: file renamed with rename detection enabled",
          "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createSimpleTree();
    TreeNode target;

    // Same file, different name
    TreeEntry renamed;
    renamed.mode = 0100644;
    renamed.name = "file1_renamed.txt";
    renamed.hash = "0000000000000000000000000000000000000000000000000000000000000001"; // Same hash!
    renamed.isDirectory = false;
    renamed.size = 100;
    target.addEntry(renamed);

    DiffOptions options;
    options.detectRenames = true;

    auto result = differ.computeDiff(base, target, options);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().filesRenamed == 1);

    const auto& change = result.value().changes[0];
    CHECK(change.type == ChangeType::Renamed);
    CHECK(change.oldPath == "file1.txt");
    CHECK(change.newPath == "file1_renamed.txt");
    CHECK(change.oldHash == "0000000000000000000000000000000000000000000000000000000000000001");
    CHECK(change.newHash == "0000000000000000000000000000000000000000000000000000000000000001");
}

TEST_CASE("TreeDiffer: rename detection disabled shows delete+add",
          "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createSimpleTree();
    TreeNode target;

    TreeEntry renamed;
    renamed.mode = 0100644;
    renamed.name = "file1_renamed.txt";
    renamed.hash = "0000000000000000000000000000000000000000000000000000000000000001";
    renamed.isDirectory = false;
    renamed.size = 100;
    target.addEntry(renamed);

    DiffOptions options;
    options.detectRenames = false;

    auto result = differ.computeDiff(base, target, options);
    REQUIRE(result.has_value());

    // Should see a delete and an add
    CHECK(result.value().changes.size() == 2);
    CHECK(result.value().filesDeleted == 1);
    CHECK(result.value().filesAdded == 1);
}

TEST_CASE("TreeDiffer: multiple changes", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createTreeWithMultipleFiles();
    TreeNode target;

    // Keep a.txt (unchanged)
    TreeEntry a;
    a.mode = 0100644;
    a.name = "a.txt";
    a.hash = "000000000000000000000000000000000000000000000000000000000000000a";
    a.isDirectory = false;
    a.size = 50;
    target.addEntry(a);

    // Modify b.txt
    TreeEntry b;
    b.mode = 0100644;
    b.name = "b.txt";
    b.hash = "00000000000000000000000000000000000000000000000000000000000000bb";
    b.isDirectory = false;
    b.size = 80;
    target.addEntry(b);

    // Delete c.txt (not in target)

    // Add d.txt
    TreeEntry d;
    d.mode = 0100644;
    d.name = "d.txt";
    d.hash = "000000000000000000000000000000000000000000000000000000000000000d";
    d.isDirectory = false;
    d.size = 90;
    target.addEntry(d);

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    // Should have: 1 modified, 1 deleted, 1 added
    CHECK(result.value().changes.size() == 3);
    CHECK(result.value().filesAdded == 1);
    CHECK(result.value().filesDeleted == 1);
    CHECK(result.value().filesModified == 1);
}

TEST_CASE("TreeDiffer: exclude patterns", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base;
    TreeNode target;

    // Add files to target
    TreeEntry f1;
    f1.mode = 0100644;
    f1.name = "file.txt";
    f1.hash = "0000000000000000000000000000000000000000000000000000000000000001";
    f1.isDirectory = false;
    f1.size = 100;
    target.addEntry(f1);

    TreeEntry f2;
    f2.mode = 0100644;
    f2.name = "file.log";
    f2.hash = "0000000000000000000000000000000000000000000000000000000000000002";
    f2.isDirectory = false;
    f2.size = 50;
    target.addEntry(f2);

    DiffOptions options;
    options.excludePatterns = {"*.log"};

    auto result = differ.computeDiff(base, target, options);
    REQUIRE(result.has_value());

    // Should only see file.txt added (file.log excluded)
    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().changes[0].newPath == "file.txt");
}

TEST_CASE("TreeDiffer: directory changes", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base;
    TreeNode target;

    // Add directory to target
    TreeEntry dir;
    dir.mode = 040755;
    dir.name = "subdir";
    dir.hash = "0000000000000000000000000000000000000000000000000000000000d00001";
    dir.isDirectory = true;
    dir.size = -1;
    target.addEntry(dir);

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().dirsAdded == 1);
    CHECK(result.value().changes[0].isDirectory);
}

TEST_CASE("TreeDiffer: diff from serialized data", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base = createSimpleTree();
    TreeNode target = createEmptyTree();

    // Serialize trees
    std::vector<uint8_t> baseData = base.serialize();
    std::vector<uint8_t> targetData = target.serialize();

    auto result = differ.computeDiffFromData(baseData, targetData);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 1);
    CHECK(result.value().filesDeleted == 1);
}

TEST_CASE("TreeDiffer: large diff with many files", "[unit][metadata][tree_differ]") {
    TreeDiffer differ;
    TreeNode base;
    TreeNode target;

    // Add 100 files to base
    for (int i = 0; i < 100; ++i) {
        TreeEntry entry;
        entry.mode = 0100644;
        entry.name = "file" + std::to_string(i) + ".txt";
        // Create proper 64-char hash with index encoded in last 2 digits
        char hashBuf[65];
        snprintf(hashBuf, sizeof(hashBuf), "%062d%02d", 0, i);
        entry.hash = hashBuf;
        entry.isDirectory = false;
        entry.size = i * 10;
        base.addEntry(entry);
    }

    // Add 100 different files to target
    for (int i = 0; i < 100; ++i) {
        TreeEntry entry;
        entry.mode = 0100644;
        entry.name = "newfile" + std::to_string(i) + ".txt";
        // Create proper 64-char hash with different prefix
        char hashBuf[65];
        snprintf(hashBuf, sizeof(hashBuf), "ff%060d%02d", 0, i);
        entry.hash = hashBuf;
        entry.isDirectory = false;
        entry.size = i * 15;
        target.addEntry(entry);
    }

    auto result = differ.computeDiff(base, target);
    REQUIRE(result.has_value());

    CHECK(result.value().changes.size() == 200);
    CHECK(result.value().filesDeleted == 100);
    CHECK(result.value().filesAdded == 100);
}

TEST_CASE("TreeDiffer: changeTypeToString", "[unit][metadata][tree_differ]") {
    CHECK(std::string(changeTypeToString(ChangeType::Added)) == "Added");
    CHECK(std::string(changeTypeToString(ChangeType::Deleted)) == "Deleted");
    CHECK(std::string(changeTypeToString(ChangeType::Modified)) == "Modified");
    CHECK(std::string(changeTypeToString(ChangeType::Renamed)) == "Renamed");
    CHECK(std::string(changeTypeToString(ChangeType::Moved)) == "Moved");
}

TEST_CASE("TreeDiffer: recursive 3-level subtree diff skips unchanged subtrees and detects "
          "cross-directory renames",
          "[unit][metadata][tree_differ][recursive]") {
    auto makeHash = [](char c) { return std::string(64, c); };

    std::unordered_map<std::string, TreeNode> cas;
    auto putTree = [&](const TreeNode& node) {
        std::string h = node.computeHash();
        cas[h] = node;
        return h;
    };

    // Unchanged sibling subtree (2 levels deep) — must incur 0 loader calls
    TreeNode unchangedLeaf;
    unchangedLeaf.addEntry(TreeEntry{0100644, "static.txt", makeHash('1'), false, 10});
    const std::string unchangedLeafHash = putTree(unchangedLeaf);

    TreeNode unchangedDir;
    unchangedDir.addEntry(TreeEntry{040000, "deep", unchangedLeafHash, true, 0});
    const std::string unchangedDirHash = putTree(unchangedDir);

    // Changed 3-level subtree: src/core/engine/{keep.cpp, edit.cpp, gone.cpp}
    TreeNode engineBase;
    engineBase.addEntry(TreeEntry{0100644, "keep.cpp", makeHash('2'), false, 20});
    engineBase.addEntry(TreeEntry{0100644, "edit.cpp", makeHash('3'), false, 30});
    engineBase.addEntry(TreeEntry{0100644, "gone.cpp", makeHash('4'), false, 40});
    const std::string engineBaseHash = putTree(engineBase);

    TreeNode engineTarget;
    engineTarget.addEntry(TreeEntry{0100644, "keep.cpp", makeHash('2'), false, 20});
    engineTarget.addEntry(TreeEntry{0100644, "edit.cpp", makeHash('5'), false, 35});
    engineTarget.addEntry(TreeEntry{0100644, "added.cpp", makeHash('6'), false, 45});
    const std::string engineTargetHash = putTree(engineTarget);

    TreeNode coreBase;
    coreBase.addEntry(TreeEntry{040000, "engine", engineBaseHash, true, 0});
    const std::string coreBaseHash = putTree(coreBase);

    TreeNode coreTarget;
    coreTarget.addEntry(TreeEntry{040000, "engine", engineTargetHash, true, 0});
    const std::string coreTargetHash = putTree(coreTarget);

    TreeNode srcBase;
    srcBase.addEntry(TreeEntry{040000, "core", coreBaseHash, true, 0});
    const std::string srcBaseHash = putTree(srcBase);

    TreeNode srcTarget;
    srcTarget.addEntry(TreeEntry{040000, "core", coreTargetHash, true, 0});
    const std::string srcTargetHash = putTree(srcTarget);

    // Purely deleted directory old_dir containing moved.txt, and purely added new_dir containing
    // the exact same moved.txt hash -> should be detected as cross-directory Rename!
    const std::string movedHash = makeHash('7');
    TreeNode oldDir;
    oldDir.addEntry(TreeEntry{0100644, "moved.txt", movedHash, false, 70});
    const std::string oldDirHash = putTree(oldDir);

    TreeNode newDir;
    newDir.addEntry(TreeEntry{0100644, "moved_here.txt", movedHash, false, 70});
    const std::string newDirHash = putTree(newDir);

    TreeNode rootBase;
    rootBase.addEntry(TreeEntry{040000, "unchanged", unchangedDirHash, true, 0});
    rootBase.addEntry(TreeEntry{040000, "src", srcBaseHash, true, 0});
    rootBase.addEntry(TreeEntry{040000, "old_dir", oldDirHash, true, 0});

    TreeNode rootTarget;
    rootTarget.addEntry(TreeEntry{040000, "unchanged", unchangedDirHash, true, 0});
    rootTarget.addEntry(TreeEntry{040000, "src", srcTargetHash, true, 0});
    rootTarget.addEntry(TreeEntry{040000, "new_dir", newDirHash, true, 0});

    std::unordered_map<std::string, int> loadCounts;
    DiffOptions opts;
    opts.detectRenames = true;
    opts.subtreeLoader = [&](std::string_view hash) -> yams::Result<TreeNode> {
        std::string key(hash);
        ++loadCounts[key];
        auto it = cas.find(key);
        if (it == cas.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "missing subtree"};
        }
        return it->second;
    };

    TreeDiffer differ;
    auto res = differ.computeDiff(rootBase, rootTarget, opts);
    REQUIRE(res.has_value());
    const auto& diff = res.value();

    // Unchanged sibling subtree must never be loaded!
    CHECK(loadCounts[unchangedDirHash] == 0);
    CHECK(loadCounts[unchangedLeafHash] == 0);

    CHECK(diff.filesAdded == 1);
    CHECK(diff.filesDeleted == 1);
    CHECK(diff.filesModified == 1);
    CHECK(diff.filesRenamed == 1);
    CHECK(diff.dirsAdded == 1);
    CHECK(diff.dirsDeleted == 1);
    REQUIRE(diff.changes.size() == 4);

    bool foundAdded = false;
    bool foundDeleted = false;
    bool foundModified = false;
    bool foundRenamed = false;
    for (const auto& ch : diff.changes) {
        if (ch.type == ChangeType::Added && ch.newPath == "src/core/engine/added.cpp") {
            foundAdded = true;
        } else if (ch.type == ChangeType::Deleted && ch.oldPath == "src/core/engine/gone.cpp") {
            foundDeleted = true;
        } else if (ch.type == ChangeType::Modified && ch.newPath == "src/core/engine/edit.cpp") {
            foundModified = true;
        } else if (ch.type == ChangeType::Renamed && ch.oldPath == "old_dir/moved.txt" &&
                   ch.newPath == "new_dir/moved_here.txt" && ch.newHash == movedHash) {
            foundRenamed = true;
        }
    }
    CHECK(foundAdded);
    CHECK(foundDeleted);
    CHECK(foundModified);
    CHECK(foundRenamed);
}

TEST_CASE("TreeDiffer: recursive diff respects maxDepth and guards cycles",
          "[unit][metadata][tree_differ][recursive]") {
    const std::string cyclicA(64, 'a');
    const std::string cyclicB(64, 'b');

    TreeNode nodeA;
    nodeA.addEntry(TreeEntry{040000, "loop", cyclicA, true, 0});

    TreeNode nodeB;
    nodeB.addEntry(TreeEntry{040000, "loop", cyclicB, true, 0});

    DiffOptions opts;
    opts.maxDepth = 8;
    int calls = 0;
    opts.subtreeLoader = [&](std::string_view hash) -> yams::Result<TreeNode> {
        ++calls;
        if (hash == cyclicA) {
            return nodeA;
        }
        return nodeB;
    };

    TreeDiffer differ;
    auto res = differ.computeDiff(nodeA, nodeB, opts);
    REQUIRE(res.has_value());
    CHECK(calls <= 4);
    CHECK(res.value().changes.size() == 1);
    CHECK(res.value().changes[0].type == ChangeType::Modified);
    CHECK(res.value().changes[0].isDirectory);
}

TEST_CASE("TreeDiffer: maxDepth=1 symmetrically expands modified and added/deleted directories",
          "[unit][metadata][tree_differ][recursive]") {
    auto makeHash = [](char c) { return std::string(64, c); };

    std::unordered_map<std::string, TreeNode> cas;
    auto putTree = [&](const TreeNode& node) {
        std::string h = node.computeHash();
        cas[h] = node;
        return h;
    };

    const std::string movedHash = makeHash('9');

    // Modified directory at depth 0: mod_dir/item.txt changes hash
    TreeNode modBase;
    modBase.addEntry(TreeEntry{0100644, "item.txt", makeHash('1'), false, 10});
    const std::string modBaseHash = putTree(modBase);

    TreeNode modTarget;
    modTarget.addEntry(TreeEntry{0100644, "item.txt", makeHash('2'), false, 12});
    const std::string modTargetHash = putTree(modTarget);

    // Purely deleted dir old_dir/moved.txt + purely added dir new_dir/moved_here.txt (same file
    // hash, different dir hashes so maxDepth=0 sees separate dir add/delete while maxDepth=1
    // expands both and detects the cross-directory file rename).
    TreeNode oldDir;
    oldDir.addEntry(TreeEntry{0100644, "moved.txt", movedHash, false, 40});
    const std::string oldDirHash = putTree(oldDir);

    TreeNode newDir;
    newDir.addEntry(TreeEntry{0100644, "moved_here.txt", movedHash, false, 40});
    const std::string newDirHash = putTree(newDir);

    TreeNode rootBase;
    rootBase.addEntry(TreeEntry{040000, "mod_dir", modBaseHash, true, 0});
    rootBase.addEntry(TreeEntry{040000, "old_dir", oldDirHash, true, 0});

    TreeNode rootTarget;
    rootTarget.addEntry(TreeEntry{040000, "mod_dir", modTargetHash, true, 0});
    rootTarget.addEntry(TreeEntry{040000, "new_dir", newDirHash, true, 0});

    int loaderCalls = 0;
    DiffOptions opts;
    opts.detectRenames = true;
    opts.subtreeLoader = [&](std::string_view hash) -> yams::Result<TreeNode> {
        ++loaderCalls;
        auto it = cas.find(std::string(hash));
        if (it == cas.end()) {
            return yams::Error{yams::ErrorCode::NotFound, "missing subtree"};
        }
        return it->second;
    };

    TreeDiffer differ;

    SECTION("maxDepth=0 loads zero child subtrees symmetrically") {
        opts.maxDepth = 0;
        auto res = differ.computeDiff(rootBase, rootTarget, opts);
        REQUIRE(res.has_value());
        CHECK(loaderCalls == 0);
        CHECK(res.value().changes.size() == 3);
        CHECK(res.value().dirsAdded == 1);
        CHECK(res.value().dirsDeleted == 1);
    }

    SECTION("maxDepth=1 loads 1 level for both modified and added/deleted dirs and detects "
            "cross-dir rename") {
        opts.maxDepth = 1;
        auto res = differ.computeDiff(rootBase, rootTarget, opts);
        REQUIRE(res.has_value());
        CHECK(loaderCalls == 4); // modBase, modTarget, oldDir, newDir
        CHECK(res.value().filesModified == 1);
        CHECK(res.value().dirsAdded == 1);
        CHECK(res.value().dirsDeleted == 1);
        CHECK(res.value().filesRenamed == 1);
        CHECK(res.value().filesAdded == 0);
        CHECK(res.value().filesDeleted == 0);
        REQUIRE(res.value().changes.size() == 2);

        bool foundMod = false;
        bool foundRename = false;
        for (const auto& ch : res.value().changes) {
            if (ch.type == ChangeType::Modified && ch.newPath == "mod_dir/item.txt") {
                foundMod = true;
            } else if (ch.type == ChangeType::Renamed && ch.oldPath == "old_dir/moved.txt" &&
                       ch.newPath == "new_dir/moved_here.txt" && ch.newHash == movedHash) {
                foundRename = true;
            }
        }
        CHECK(foundMod);
        CHECK(foundRename);
    }
}
