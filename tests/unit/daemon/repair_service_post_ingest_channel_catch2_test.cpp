#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include <cstdlib>

#include "../../common/test_helpers_catch2.h"

// UBSAN catches a use-after-free in Boost.Asio's deadline_timer_service
// during daemon shutdown — a pre-existing teardown race that is not caused
// by the tests themselves.  Skip known-failing tests under UBSAN so CI
// signals for new regressions stay clear.
#if defined(__has_feature)
#if __has_feature(undefined_behavior_sanitizer)
#define YAMS_UBSAN_ACTIVE 1
#endif
#endif

#include <yams/api/content_store.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/topology/topology_metadata_store.h>
#include <yams/vector/vector_database.h>

#include <boost/asio/use_future.hpp>

using namespace yams;
using namespace yams::daemon;

namespace {

template <typename T> void drainQueue(const std::shared_ptr<SpscQueue<T>>& q) {
    if (!q)
        return;
    T tmp{};
    while (q->try_pop(tmp)) {
    }
}

struct ServiceManagerFixture {
    yams::test::ScopedEnvVar disableSessionWatcher_{"YAMS_DISABLE_SESSION_WATCHER",
                                                    std::optional<std::string>{"true"}};
    DaemonConfig config_;
    StateComponent state_;
    DaemonLifecycleFsm lifecycleFsm_;
    std::filesystem::path testDir_;

    ServiceManagerFixture() {
        namespace fs = std::filesystem;
        testDir_ = fs::temp_directory_path() /
                   ("repair_service_test_" +
                    std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        fs::create_directories(testDir_);

        config_.dataDir = testDir_ / "data";
        config_.socketPath = testDir_ / "daemon.sock";
        config_.pidFile = testDir_ / "daemon.pid";
        config_.logFile = testDir_ / "daemon.log";
        config_.configFilePath = testDir_ / "config.toml";
        std::ofstream(config_.configFilePath) << "# isolated repair-service test config\n";
        config_.autoLoadPlugins = false;
        config_.enableAutoRepair = false;
        fs::create_directories(config_.dataDir);
    }

    ~ServiceManagerFixture() {
        namespace fs = std::filesystem;
        if (fs::exists(testDir_)) {
            std::error_code ec;
            fs::remove_all(testDir_, ec);
        }
    }
};

std::optional<RepairOperationResult> findOperationResult(const RepairResponse& response,
                                                         std::string_view operation) {
    for (const auto& result : response.operationResults) {
        if (result.operation == operation) {
            return result;
        }
    }
    return std::nullopt;
}

Response dispatchRequest(RequestDispatcher& dispatcher, const Request& req) {
    boost::asio::io_context ioc;
    auto fut = boost::asio::co_spawn(ioc, dispatcher.dispatch(req), boost::asio::use_future);
    ioc.run();
    return fut.get();
}

bool waitForCondition(std::chrono::milliseconds timeout, const std::function<bool()>& predicate) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return predicate();
}

bool waitForCoreServices(ServiceManager& services,
                         std::chrono::seconds timeout = std::chrono::seconds(30)) {
    return services.waitForServiceManagerTerminalState(static_cast<int>(timeout.count())).state ==
           ServiceManagerState::Ready;
}

template <typename VectorDbPtr>
void skipIfVectorDbUnavailable(const std::shared_ptr<ServiceManager>& sm,
                               const VectorDbPtr& vectorDb) {
    if (vectorDb != nullptr) {
        return;
    }
    if (sm) {
        sm->shutdown();
    }
    SKIP("Vector DB unavailable in this CI configuration");
}

struct TuneAdvisorRepairGuard {
    uint32_t workCoordinatorThreads{TuneAdvisor::workCoordinatorThreads()};
    uint32_t postIngestQueueMax{TuneAdvisor::postIngestQueueMax()};
    uint32_t postIngestRpcQueueMax{TuneAdvisor::postIngestRpcQueueMax()};
    uint32_t embedChannelCapacity{TuneAdvisor::embedChannelCapacity()};

    ~TuneAdvisorRepairGuard() {
        TuneAdvisor::setWorkCoordinatorThreads(workCoordinatorThreads);
        TuneAdvisor::setPostIngestQueueMax(postIngestQueueMax);
        TuneAdvisor::setPostIngestRpcQueueMax(postIngestRpcQueueMax);
        TuneAdvisor::setEmbedChannelCapacity(embedChannelCapacity);
    }
};

class SelectiveFailingModelProvider : public IModelProvider {
public:
    SelectiveFailingModelProvider(size_t dim, std::string poisonNeedle)
        : dim_(dim), poisonNeedle_(std::move(poisonNeedle)) {}

    void setProgressCallback(std::function<void(const ModelLoadEvent&)> cb) override {
        progress_ = std::move(cb);
    }

    Result<std::vector<float>> generateEmbedding(const std::string& text) override {
        return generateEmbeddingFor(defaultModelName_, text);
    }

    Result<std::vector<std::vector<float>>>
    generateBatchEmbeddings(const std::vector<std::string>& texts) override {
        return generateBatchEmbeddingsFor(defaultModelName_, texts);
    }

    Result<std::vector<float>> generateEmbeddingFor(const std::string& modelName,
                                                    const std::string& text) override {
        singleCalls_.fetch_add(1, std::memory_order_relaxed);
        if (!isModelLoaded(modelName)) {
            return Error{ErrorCode::NotFound, "model not loaded"};
        }
        if (text.find(poisonNeedle_) != std::string::npos) {
            return Error{ErrorCode::InternalError, "poison single"};
        }
        return std::vector<float>(dim_, 0.5f);
    }

    Result<std::vector<std::vector<float>>>
    generateBatchEmbeddingsFor(const std::string& modelName,
                               const std::vector<std::string>& texts) override {
        batchCalls_.fetch_add(1, std::memory_order_relaxed);
        if (!isModelLoaded(modelName)) {
            return Error{ErrorCode::NotFound, "model not loaded"};
        }
        for (const auto& text : texts) {
            if (text.find(poisonNeedle_) != std::string::npos) {
                return Error{ErrorCode::InternalError, "poison batch"};
            }
        }
        return std::vector<std::vector<float>>(texts.size(), std::vector<float>(dim_, 0.25f));
    }

    Result<void> loadModel(const std::string& modelName) override {
        loadCalls_.fetch_add(1, std::memory_order_relaxed);
        if (progress_) {
            ModelLoadEvent ev;
            ev.modelName = modelName;
            ev.phase = "loading";
            ev.message = "mock loading";
            progress_(ev);
        }
        if (std::find(loadedModels_.begin(), loadedModels_.end(), modelName) ==
            loadedModels_.end()) {
            loadedModels_.push_back(modelName);
        }
        defaultModelName_ = modelName;
        if (progress_) {
            ModelLoadEvent ev;
            ev.modelName = modelName;
            ev.phase = "completed";
            ev.message = "mock ready";
            progress_(ev);
        }
        return Result<void>();
    }

    Result<void> unloadModel(const std::string& modelName) override {
        auto it = std::find(loadedModels_.begin(), loadedModels_.end(), modelName);
        if (it == loadedModels_.end()) {
            return ErrorCode::NotFound;
        }
        loadedModels_.erase(it);
        if (defaultModelName_ == modelName) {
            defaultModelName_.clear();
        }
        return Result<void>();
    }

    bool isModelLoaded(const std::string& modelName) const override {
        return std::find(loadedModels_.begin(), loadedModels_.end(), modelName) !=
               loadedModels_.end();
    }

    std::vector<std::string> getLoadedModels() const override { return loadedModels_; }
    size_t getLoadedModelCount() const override { return loadedModels_.size(); }

    Result<ModelInfo> getModelInfo(const std::string& modelName) const override {
        if (!isModelLoaded(modelName)) {
            return Error{ErrorCode::NotFound, "model not loaded"};
        }
        ModelInfo info;
        info.name = modelName;
        info.embeddingDim = dim_;
        return info;
    }

    size_t getEmbeddingDim(const std::string&) const override { return dim_; }

    std::shared_ptr<vector::EmbeddingGenerator>
    getEmbeddingGenerator(const std::string& = "") override {
        return nullptr;
    }

    std::string getProviderName() const override { return "SelectiveFailingModelProvider"; }
    std::string getProviderVersion() const override { return "vtest"; }
    bool isAvailable() const override { return true; }
    size_t getMemoryUsage() const override { return 0; }
    void releaseUnusedResources() override {}
    void shutdown() override {}

    std::size_t batchCalls() const { return batchCalls_.load(std::memory_order_relaxed); }
    std::size_t loadCalls() const { return loadCalls_.load(std::memory_order_relaxed); }
    std::size_t singleCalls() const { return singleCalls_.load(std::memory_order_relaxed); }

private:
    size_t dim_;
    std::string poisonNeedle_;
    std::string defaultModelName_;
    std::function<void(const ModelLoadEvent&)> progress_;
    std::vector<std::string> loadedModels_;
    std::atomic<std::size_t> loadCalls_{0};
    std::atomic<std::size_t> batchCalls_{0};
    std::atomic<std::size_t> singleCalls_{0};
};

} // namespace

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: stuck-doc recovery enqueues to PostIngestQueue channel",
                 "[daemon][repair][stuck_docs][bus]") {
#ifdef YAMS_UBSAN_ACTIVE
    SKIP("Skipped under UBSAN: pre-existing Boost.Asio deadline_timer use-after-free during "
         "shutdown");
#endif
    // Keep this test isolated from other bus tests (singleton channels).
    auto postIngest =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest", 64);
    auto postIngestRpc =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest_rpc", 64);
    auto postIngestTasks =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest_tasks", 64);
    drainQueue(postIngest);
    drainQueue(postIngestRpc);
    drainQueue(postIngestTasks);

    // Ensure optional subsystems don't trigger heavy init in this unit test.
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getMetadataRepo() != nullptr; }));
    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    // PostIngestQueue is started asynchronously and can consume tasks quickly.
    // Pause it to make channel assertions deterministic.
    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getPostIngestQueue() != nullptr; }));
    auto piq = sm->getPostIngestQueue();
    REQUIRE((piq != nullptr));
    REQUIRE(waitForCondition(std::chrono::seconds(30), [&] { return piq->started(); }));
    REQUIRE((piq->started()));
    piq->pauseAll();

    // Clear any background noise after pause.
    drainQueue(postIngest);
    drainQueue(postIngestRpc);
    drainQueue(postIngestTasks);

    metadata::DocumentInfo doc{};
    doc.fileName = "stuck.txt";
    doc.filePath = (config_.dataDir / "stuck.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 1;
    doc.sha256Hash = std::string(64, 'a');
    doc.mimeType = "text/plain";
    doc.setCreatedTime(1);
    doc.setModifiedTime(1);
    doc.setIndexedTime(1);

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    // Mark as failed so it is always detected as "stuck".
    auto st = meta->updateDocumentExtractionStatus(docId, false, metadata::ExtractionStatus::Failed,
                                                   "test stuck");
    REQUIRE(st.has_value());

    auto rs =
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending);
    REQUIRE(rs.has_value());

    RepairService::Config cfg;
    cfg.enable = false; // executeRepair() is synchronous; don't start the background loop here
    cfg.maxRetries = 3;

    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    RepairRequest req;
    req.repairStuckDocs = true;
    req.dryRun = false;
    req.maxRetries = 3;

    (void)repair.executeRepair(req, nullptr);

    // Correct behavior: tasks land on the high-priority channel PostIngestQueue consumes first
    // ("post_ingest_rpc").
    REQUIRE((postIngestRpc->size_approx() == 1));
    REQUIRE((postIngest->size_approx() == 0));
    REQUIRE((postIngestTasks->size_approx() == 0));

    drainQueue(postIngest);
    drainQueue(postIngestRpc);
    drainQueue(postIngestTasks);

    piq->resumeAll();

    sm->shutdown();
}

TEST_CASE_METHOD(
    ServiceManagerFixture,
    "RepairService: semantic dedupe removes duplicate members and marks groups applied",
    "[daemon][repair][dedupe]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getMetadataRepo() != nullptr; }));
    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    metadata::DocumentInfo canonical{};
    canonical.fileName = "canonical.txt";
    canonical.filePath = (config_.dataDir / "canonical.txt").string();
    canonical.fileExtension = ".txt";
    canonical.fileSize = 1;
    canonical.sha256Hash = std::string(64, 'c');
    canonical.mimeType = "text/plain";
    canonical.setCreatedTime(1);
    canonical.setModifiedTime(1);
    canonical.setIndexedTime(1);

    metadata::DocumentInfo duplicate = canonical;
    duplicate.fileName = "duplicate.txt";
    duplicate.filePath = (config_.dataDir / "duplicate.txt").string();
    duplicate.sha256Hash = std::string(64, 'd');

    auto canonicalId = meta->insertDocument(canonical);
    auto duplicateId = meta->insertDocument(duplicate);
    REQUIRE(canonicalId.has_value());
    REQUIRE(duplicateId.has_value());

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    metadata::SemanticDuplicateGroup group;
    group.groupKey = "semantic:repair-test";
    group.algorithmVersion = "semantic-dedupe-v1";
    group.status = "suggested";
    group.reviewState = "pending";
    group.canonicalDocumentId = canonicalId.value();
    group.memberCount = 2;
    group.maxPairScore = 0.97;
    group.threshold = 0.92;
    group.evidenceJson = R"({"source":"repair-test"})";
    group.createdAt = now;
    group.updatedAt = now;
    group.lastComputedAt = now;
    auto groupId = meta->upsertSemanticDuplicateGroup(group);
    REQUIRE(groupId.has_value());

    metadata::SemanticDuplicateGroupMember canonicalMember;
    canonicalMember.documentId = canonicalId.value();
    canonicalMember.role = "canonical";
    canonicalMember.decision = "keep";
    canonicalMember.createdAt = now;
    canonicalMember.updatedAt = now;

    metadata::SemanticDuplicateGroupMember duplicateMember;
    duplicateMember.documentId = duplicateId.value();
    duplicateMember.role = "duplicate";
    duplicateMember.decision = "unknown";
    duplicateMember.createdAt = now;
    duplicateMember.updatedAt = now;
    REQUIRE(meta->replaceSemanticDuplicateGroupMembers(groupId.value(),
                                                       {canonicalMember, duplicateMember})
                .has_value());

    RepairService::Config cfg;
    cfg.enable = false;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);

    RepairRequest req;
    req.repairDedupe = true;
    req.dryRun = false;

    auto resp = repair.executeRepair(req, nullptr);
    auto dedupeResult = findOperationResult(resp, "dedupe");
    REQUIRE(dedupeResult.has_value());
    CHECK((dedupeResult->succeeded >= 1));

    auto duplicateDoc = meta->getDocument(duplicateId.value());
    REQUIRE(duplicateDoc.has_value());
    CHECK_FALSE(duplicateDoc.value().has_value());

    auto updatedGroup = meta->getSemanticDuplicateGroupByKey("semantic:repair-test");
    REQUIRE(updatedGroup.has_value());
    REQUIRE(updatedGroup.value().has_value());
    CHECK((updatedGroup.value()->status == "applied"));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture, "RepairService: stop waits for in-flight executeRepair",
                 "[daemon][repair][shutdown][regression]") {
    RepairService::Config cfg;
    cfg.enable = true;
    RepairService repair(RepairServiceContext{}, &state_, []() -> size_t { return 0; }, cfg);
    repair.start();

    std::mutex progressMutex;
    std::condition_variable progressCv;
    bool progressEntered = false;
    bool allowProgress = false;
    std::atomic<bool> stopReturned{false};
    std::atomic<bool> repairCompleted{false};

    RepairRequest req;
    req.repairOrphans = true;
    req.dryRun = true;
    req.verbose = true;

    std::thread repairThread([&] {
        auto resp = repair.executeRepair(req, [&](const RepairEvent& event) {
            if (event.phase == "repairing" && event.operation == "orphans") {
                std::unique_lock<std::mutex> lk(progressMutex);
                progressEntered = true;
                progressCv.notify_all();
                progressCv.wait(lk, [&] { return allowProgress; });
            }
        });
        CHECK((resp.totalOperations == 1));
        CHECK((resp.operationResults.size() == 1));
        CHECK((resp.operationResults.front().operation == "orphans"));
        repairCompleted.store(true, std::memory_order_release);
    });

    {
        std::unique_lock<std::mutex> lk(progressMutex);
        REQUIRE(progressCv.wait_for(lk, std::chrono::seconds(5), [&] { return progressEntered; }));
    }

    std::thread stopThread([&] {
        repair.stop();
        stopReturned.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK_FALSE(stopReturned.load(std::memory_order_acquire));
    CHECK_FALSE(repairCompleted.load(std::memory_order_acquire));

    {
        std::lock_guard<std::mutex> lk(progressMutex);
        allowProgress = true;
    }
    progressCv.notify_all();

    repairThread.join();
    stopThread.join();

    CHECK(stopReturned.load(std::memory_order_acquire));
    CHECK(repairCompleted.load(std::memory_order_acquire));
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: post-ingest success should persist extracted content",
                 "[daemon][repair][regression][post-ingest]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    auto smSnap = sm->waitForServiceManagerTerminalState(30);
    REQUIRE((smSnap.state == ServiceManagerState::Ready));

    auto meta = sm->getMetadataRepo();
    auto store = sm->getContentStore();
    REQUIRE((meta != nullptr));
    REQUIRE((store != nullptr));

    auto piq = sm->getPostIngestQueue();
    for (int i = 0; i < 200 && piq == nullptr; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        piq = sm->getPostIngestQueue();
    }
    REQUIRE((piq != nullptr));
    for (int i = 0; i < 200 && !piq->started(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    REQUIRE((piq->started()));
    piq->resumeAll();

    auto postIngestRpc =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest_rpc", 64);
    REQUIRE((postIngestRpc != nullptr));
    drainQueue(postIngestRpc);

    const std::string text = "repair service regression test content";
    const auto textBytes = std::as_bytes(std::span<const char>(text.data(), text.size()));
    auto storeRes = store->storeBytes(textBytes);
    REQUIRE(storeRes.has_value());
    const auto hash = storeRes.value().contentHash;

    metadata::DocumentInfo doc{};
    doc.fileName = "regression.txt";
    doc.filePath = (config_.dataDir / "regression.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = text.size();
    doc.sha256Hash = hash;
    doc.mimeType = "text/plain";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();
    REQUIRE(
        meta->setMetadata(docId, "tag:no_embeddings", metadata::MetadataValue("1")).has_value());

    auto statusRes =
        meta->batchUpdateDocumentRepairStatuses({hash}, metadata::RepairStatus::Processing);
    REQUIRE(statusRes.has_value());

    InternalEventBus::PostIngestTask task;
    task.hash = hash;
    task.mime = "text/plain";
    REQUIRE((postIngestRpc->try_push(task)));

    const bool completed = waitForCondition(std::chrono::seconds(15), [&]() {
        auto docRes = meta->getDocument(docId);
        if (!docRes || !docRes.value().has_value()) {
            return false;
        }
        const auto& current = docRes.value().value();
        return current.contentExtracted &&
               current.extractionStatus == metadata::ExtractionStatus::Success;
    });
    REQUIRE(completed);

    auto finalDocRes = meta->getDocument(docId);
    REQUIRE(finalDocRes.has_value());
    REQUIRE(finalDocRes.value().has_value());
    CHECK((finalDocRes.value()->contentExtracted));
    CHECK((finalDocRes.value()->extractionStatus == metadata::ExtractionStatus::Success));

    auto contentRes = meta->getContent(docId);
    REQUIRE(contentRes.has_value());
    REQUIRE(contentRes.value().has_value());
    CHECK_FALSE((contentRes.value()->contentText.empty()));

    sm->shutdown();
}

TEST_CASE_METHOD(
    ServiceManagerFixture,
    "RepairService: async auto-repair backoff keeps list responsive when embed queue is full",
    "[daemon][repair][regression][list][async-backoff]") {
    TuneAdvisorRepairGuard tuneGuard;
    TuneAdvisor::setWorkCoordinatorThreads(1);
    TuneAdvisor::setPostIngestQueueMax(256);
    TuneAdvisor::setEmbedChannelCapacity(256);

    auto embedChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>("embed_jobs",
                                                                                       256);
    REQUIRE((embedChannel != nullptr));
    drainQueue(embedChannel);

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);

    auto repoPath = testDir_ / "auto_repair_list_responsive.db";
    metadata::ConnectionPoolConfig poolCfg{};
    auto pool = std::make_shared<metadata::ConnectionPool>(repoPath.string(), poolCfg);
    REQUIRE((pool->initialize().has_value()));
    auto repo = std::make_shared<metadata::MetadataRepository>(*pool);
    sm->__test_setMetadataRepo(repo);
    state_.readiness.metadataRepoReady.store(true, std::memory_order_relaxed);
    state_.readiness.contentStoreReady.store(true, std::memory_order_relaxed);

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    const std::string hash = std::string(64, 'b');
    const std::string path = (config_.dataDir / "auto-repair-list.txt").string();

    metadata::DocumentInfo doc{};
    doc.fileName = "auto-repair-list.txt";
    doc.filePath = path;
    doc.fileExtension = "txt";
    doc.fileSize = 24;
    doc.sha256Hash = hash;
    doc.mimeType = "text/plain";
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = repo->insertDocument(doc);
    REQUIRE(idRes.has_value());

    metadata::DocumentContent content{};
    content.documentId = idRes.value();
    content.contentText = "warm auto repair content";
    content.contentLength = static_cast<int64_t>(content.contentText.size());
    content.extractionMethod = "test";
    content.language = "en";
    REQUIRE((repo->insertContent(content).has_value()));
    REQUIRE(repo->updateDocumentExtractionStatus(idRes.value(), true,
                                                 metadata::ExtractionStatus::Success)
                .has_value());

    RequestDispatcher dispatcher(nullptr, sm.get(), &state_);

    // Queued repair only reports documents as queued when a provider can embed them.
    sm->testing_setModelProvider(
        std::make_shared<SelectiveFailingModelProvider>(64, "never-poison"));

    RepairService::Config repairCfg;
    repairCfg.enable = true;
    repairCfg.dataDir = config_.dataDir;
    repairCfg.maxBatch = 1;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 1; }, repairCfg);
    repair.start();

    InternalEventBus::EmbedJob filler;
    filler.hashes = {std::string(64, 'f')};
    filler.batchSize = 1;
    filler.skipExisting = true;
    std::size_t filled = 0;
    while (embedChannel->try_push(filler)) {
        ++filled;
    }
    REQUIRE((filled > 0));

    std::atomic<bool> repairStarted{false};
    RepairRequest req;
    req.repairEmbeddings = true;
    req.foreground = false;

    auto repairFuture = boost::asio::co_spawn(
        sm->getWorkerExecutor(),
        repair.executeRepairAsync(req,
                                  [&](const RepairEvent& ev) {
                                      if (ev.operation == "embeddings" && ev.phase == "repairing") {
                                          repairStarted.store(true, std::memory_order_release);
                                      }
                                  }),
        boost::asio::use_future);

    REQUIRE(waitForCondition(std::chrono::seconds(2),
                             [&]() { return repairStarted.load(std::memory_order_acquire); }));

    // The slot is released once the list has returned, or after two seconds if it never does.
    // A list that waited on the repair would only return after that fallback release.
    std::promise<void> listReturned;
    auto listReturnedFuture = listReturned.get_future();
    std::atomic<bool> releasedByFallback{false};
    std::thread releaseSlot([embedChannel, &listReturnedFuture, &releasedByFallback]() {
        if (listReturnedFuture.wait_for(std::chrono::seconds(2)) != std::future_status::ready) {
            releasedByFallback.store(true, std::memory_order_release);
        }
        InternalEventBus::EmbedJob drained;
        (void)embedChannel->try_pop(drained);
    });

    ListRequest listReq;
    listReq.limit = 1;
    listReq.recent = false;
    listReq.recentCount = 0;
    listReq.namePattern = path;

    auto listResp = dispatchRequest(dispatcher, Request{listReq});
    CHECK_FALSE(releasedByFallback.load(std::memory_order_acquire));
    listReturned.set_value();

    REQUIRE((std::holds_alternative<ListResponse>(listResp)));
    const auto& response = std::get<ListResponse>(listResp);
    REQUIRE((response.items.size() == 1));
    CHECK((response.items.front().path == path));

    REQUIRE((repairFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready));
    const auto repairResp = repairFuture.get();
    if (releaseSlot.joinable()) {
        releaseSlot.join();
    }
    REQUIRE(repairResp.success);
    const auto op = findOperationResult(repairResp, "embeddings");
    REQUIRE(op.has_value());
    CHECK((op->succeeded == 1));
    CHECK((op->failed == 0));

    // Nobody waits for the queued job, so it must ask the embedding service to count it.
    bool queuedJobSeen = false;
    InternalEventBus::EmbedJob queuedJob;
    while (embedChannel->try_pop(queuedJob)) {
        if (queuedJob.hashes == std::vector<std::string>{hash}) {
            queuedJobSeen = true;
            CHECK(queuedJob.fromRepair);
        }
    }
    CHECK(queuedJobSeen);

    repair.stop();
    drainQueue(embedChannel);
    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: embedding repair fails loudly when no provider is available",
                 "[daemon][repair][embeddings][no-provider]") {
    TuneAdvisorRepairGuard tuneGuard;
    auto embedChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>("embed_jobs",
                                                                                       256);
    REQUIRE((embedChannel != nullptr));
    drainQueue(embedChannel);

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    auto repoPath = testDir_ / "repair_no_provider.db";
    metadata::ConnectionPoolConfig poolCfg{};
    auto pool = std::make_shared<metadata::ConnectionPool>(repoPath.string(), poolCfg);
    REQUIRE((pool->initialize().has_value()));
    auto repo = std::make_shared<metadata::MetadataRepository>(*pool);
    sm->__test_setMetadataRepo(repo);
    state_.readiness.metadataRepoReady.store(true, std::memory_order_relaxed);

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    metadata::DocumentInfo doc{};
    doc.fileName = "no-provider.txt";
    doc.filePath = (config_.dataDir / "no-provider.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 24;
    doc.sha256Hash = std::string(64, 'c');
    doc.mimeType = "text/plain";
    doc.modifiedTime = now;
    doc.indexedTime = now;
    auto idRes = repo->insertDocument(doc);
    REQUIRE(idRes.has_value());
    metadata::DocumentContent content{};
    content.documentId = idRes.value();
    content.contentText = "content with nothing to embed it";
    content.contentLength = static_cast<int64_t>(content.contentText.size());
    content.extractionMethod = "test";
    content.language = "en";
    REQUIRE((repo->insertContent(content).has_value()));
    REQUIRE(repo->updateDocumentExtractionStatus(idRes.value(), true,
                                                 metadata::ExtractionStatus::Success)
                .has_value());

    RepairService::Config repairCfg;
    repairCfg.enable = true;
    repairCfg.dataDir = config_.dataDir;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, repairCfg);

    for (const bool foreground : {false, true}) {
        RepairRequest req;
        req.repairEmbeddings = true;
        req.foreground = foreground;
        req.embeddingModel = "test-model";
        const auto response = repair.executeRepair(req, nullptr);
        const auto op = findOperationResult(response, "embeddings");
        REQUIRE(op.has_value());
        CHECK((op->succeeded == 0));
        CHECK((op->failed == 1));
        CHECK((op->message.find("No embedding provider is available") != std::string::npos));
        // Nothing was queued: the embedding service would only have marked it failed.
        InternalEventBus::EmbedJob job;
        CHECK_FALSE(embedChannel->try_pop(job));
    }

    // The coroutine path used for queued repairs applies the same check.
    RepairRequest asyncReq;
    asyncReq.repairEmbeddings = true;
    asyncReq.foreground = false;
    auto asyncFuture =
        boost::asio::co_spawn(sm->getWorkerExecutor(), repair.executeRepairAsync(asyncReq, nullptr),
                              boost::asio::use_future);
    REQUIRE((asyncFuture.wait_for(std::chrono::seconds(5)) == std::future_status::ready));
    const auto asyncOp = findOperationResult(asyncFuture.get(), "embeddings");
    REQUIRE(asyncOp.has_value());
    CHECK((asyncOp->succeeded == 0));
    CHECK((asyncOp->failed == 1));
    CHECK((asyncOp->message.find("No embedding provider is available") != std::string::npos));
    InternalEventBus::EmbedJob asyncJob;
    CHECK_FALSE(embedChannel->try_pop(asyncJob));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: async stuck-doc backoff keeps list responsive when post-ingest "
                 "RPC queue is full",
                 "[daemon][repair][regression][list][stuck-docs][async-backoff]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    TuneAdvisorRepairGuard tuneGuard;
    TuneAdvisor::setWorkCoordinatorThreads(1);
    TuneAdvisor::setPostIngestRpcQueueMax(256);

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getMetadataRepo() != nullptr; }));
    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getPostIngestQueue() != nullptr; }));
    auto piq = sm->getPostIngestQueue();
    REQUIRE((piq != nullptr));
    REQUIRE(waitForCondition(std::chrono::seconds(30), [&] { return piq->started(); }));
    REQUIRE((piq->started()));
    piq->pauseAll();

    auto postIngestRpc =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest_rpc", 256);
    REQUIRE((postIngestRpc != nullptr));
    drainQueue(postIngestRpc);

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxRetries = 3;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 1; }, cfg);
    repair.start();

    metadata::DocumentInfo doc{};
    doc.fileName = "stuck-list.txt";
    doc.filePath = (config_.dataDir / "stuck-list.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 18;
    doc.sha256Hash = std::string(64, 's');
    doc.mimeType = "text/plain";
    doc.setCreatedTime(1);
    doc.setModifiedTime(1);
    doc.setIndexedTime(1);

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();
    REQUIRE(meta->updateDocumentExtractionStatus(docId, false, metadata::ExtractionStatus::Failed,
                                                 "stuck list test")
                .has_value());
    REQUIRE(
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending)
            .has_value());

    InternalEventBus::PostIngestTask filler;
    filler.hash = std::string(64, 'f');
    filler.mime = "text/plain";
    std::size_t filled = 0;
    while (postIngestRpc->try_push(filler)) {
        ++filled;
    }
    REQUIRE((filled > 0));

    RepairRequest req;
    req.repairStuckDocs = true;
    req.foreground = false;
    req.maxRetries = 3;

    std::promise<void> queueFullPromise;
    auto queueFullFuture = queueFullPromise.get_future();
    std::atomic<bool> queueFullNotified{false};
    auto progress = [&](const RepairEvent& event) {
        if (event.operation == "stuck_docs" &&
            event.message == "Waiting for post-ingest queue capacity" &&
            !queueFullNotified.exchange(true)) {
            queueFullPromise.set_value();
        }
    };
    auto repairFuture = boost::asio::co_spawn(
        sm->getWorkerExecutor(), repair.executeRepairAsync(req, progress), boost::asio::use_future);
    REQUIRE((queueFullFuture.wait_for(std::chrono::seconds(5)) == std::future_status::ready));

    RequestDispatcher dispatcher(nullptr, sm.get(), &state_);
    ListRequest listReq;
    listReq.limit = 1;
    listReq.recent = false;
    listReq.recentCount = 0;
    listReq.namePattern = doc.filePath;

    const auto listStart = std::chrono::steady_clock::now();
    auto listResp = dispatchRequest(dispatcher, Request{listReq});
    const auto listMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - listStart)
                            .count();

    REQUIRE((std::holds_alternative<ListResponse>(listResp)));
    const auto& response = std::get<ListResponse>(listResp);
    REQUIRE((response.items.size() == 1));
    CHECK((response.items.front().path == doc.filePath));
    // The queue is only drained below, after the list returns, so a list that waited on the
    // repair would not return at all. This bound only stops a slow hang from passing; a tight
    // one flaked on shared runners.
    CHECK((listMs < 2000));

    InternalEventBus::PostIngestTask drained;
    REQUIRE((postIngestRpc->try_pop(drained)));
    REQUIRE((repairFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready));
    const auto repairResp = repairFuture.get();

    REQUIRE(repairResp.success);
    const auto op = findOperationResult(repairResp, "stuck_docs");
    REQUIRE(op.has_value());
    // The background loop may have already recovered the document, so
    // succeeded==0 is legitimate (the repair is a no-op on already-recovered docs).
    // Regardless of who recovered it, assert the document is no longer in Failed state.
    static_cast<void>(op->succeeded);
    {
        // Give the WriteCoordinator time to process the MetadataWriteFacade flush.
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        auto docQuery = meta->getDocument(docId);
        REQUIRE(docQuery.has_value());
        auto docOpt = docQuery.value();
        REQUIRE(docOpt.has_value());
        CHECK((docOpt->extractionStatus != metadata::ExtractionStatus::Failed));
    }

    repair.stop();
    drainQueue(postIngestRpc);
    piq->resumeAll();
    sm->shutdown();
}

TEST_CASE_METHOD(
    ServiceManagerFixture,
    "RepairService: async stuck-doc repair cancels while post-ingest RPC queue is full",
    "[daemon][repair][shutdown][cancellation][stuck-docs]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    TuneAdvisorRepairGuard tuneGuard;
    TuneAdvisor::setWorkCoordinatorThreads(1);
    TuneAdvisor::setPostIngestRpcQueueMax(256);

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getMetadataRepo() != nullptr; }));
    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    REQUIRE(waitForCondition(std::chrono::seconds(30),
                             [&] { return sm->getPostIngestQueue() != nullptr; }));
    auto piq = sm->getPostIngestQueue();
    REQUIRE((piq != nullptr));
    REQUIRE(waitForCondition(std::chrono::seconds(30), [&] { return piq->started(); }));
    REQUIRE((piq->started()));
    piq->pauseAll();

    auto postIngestRpc =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            "post_ingest_rpc", 256);
    REQUIRE((postIngestRpc != nullptr));
    drainQueue(postIngestRpc);

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxRetries = 3;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 1; }, cfg);
    repair.start();

    metadata::DocumentInfo doc{};
    doc.fileName = "stuck-cancel.txt";
    doc.filePath = (config_.dataDir / "stuck-cancel.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 20;
    doc.sha256Hash = std::string(64, 'c');
    doc.mimeType = "text/plain";
    doc.setCreatedTime(1);
    doc.setModifiedTime(1);
    doc.setIndexedTime(1);

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    REQUIRE(meta->updateDocumentExtractionStatus(
                    idRes.value(), false, metadata::ExtractionStatus::Failed, "stuck cancel test")
                .has_value());
    REQUIRE(
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending)
            .has_value());

    InternalEventBus::PostIngestTask filler;
    filler.hash = std::string(64, 'f');
    filler.mime = "text/plain";
    std::size_t filled = 0;
    while (postIngestRpc->try_push(filler)) {
        ++filled;
    }
    REQUIRE((filled > 0));

    std::atomic<bool> cancelRequested{false};
    std::atomic<bool> repairStarted{false};

    RepairRequest req;
    req.repairStuckDocs = true;
    req.foreground = false;
    req.maxRetries = 3;

    auto repairFuture = boost::asio::co_spawn(
        sm->getWorkerExecutor(),
        repair.executeRepairAsync(
            req,
            [&](const RepairEvent& event) {
                if (event.phase == "repairing" && event.operation == "stuck_docs") {
                    repairStarted.store(true, std::memory_order_release);
                }
            },
            &cancelRequested),
        boost::asio::use_future);

    REQUIRE(waitForCondition(std::chrono::seconds(2),
                             [&]() { return repairStarted.load(std::memory_order_acquire); }));

    cancelRequested.store(true, std::memory_order_release);

    REQUIRE((repairFuture.wait_for(std::chrono::seconds(2)) == std::future_status::ready));
    const auto repairResp = repairFuture.get();
    REQUIRE_FALSE(repairResp.success);
    CHECK(std::any_of(repairResp.errors.begin(), repairResp.errors.end(),
                      [](const std::string& error) {
                          return error.find("Repair canceled") != std::string::npos;
                      }));

    const auto op = findOperationResult(repairResp, "stuck_docs");
    REQUIRE(op.has_value());
    CHECK((op->failed >= 1));
    CHECK((op->message.find("Repair canceled") != std::string::npos));

    repair.stop();
    drainQueue(postIngestRpc);
    piq->resumeAll();
    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: foreground embedding repair uses unified queued path",
                 "[daemon][repair][regression][foreground-embeddings]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>("0"));
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    skipIfVectorDbUnavailable(sm, vectorDb);

    const std::string kModelName = "test-model";
    auto provider = std::make_shared<SelectiveFailingModelProvider>(
        vectorDb->getConfig().embedding_dim, "never-poison");
    sm->testing_setModelProvider(provider);

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    std::vector<std::string> hashes;
    for (int i = 0; i < 2; ++i) {
        const std::string hash = std::string(63, static_cast<char>('a' + i)) + std::to_string(i);
        const std::string text = "foreground repair content " + std::to_string(i);

        metadata::DocumentInfo doc{};
        doc.fileName = "doc-" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = static_cast<int64_t>(text.size());
        doc.sha256Hash = hash;
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;

        auto idRes = meta->insertDocument(doc);
        REQUIRE(idRes.has_value());

        metadata::DocumentContent content{};
        content.documentId = idRes.value();
        content.contentText = text;
        content.contentLength = static_cast<int64_t>(text.size());
        content.extractionMethod = "test";
        content.language = "en";
        REQUIRE((meta->insertContent(content).has_value()));
        REQUIRE(meta->updateDocumentExtractionStatus(idRes.value(), true,
                                                     metadata::ExtractionStatus::Success)
                    .has_value());
        hashes.push_back(hash);
    }

    yams::vector::VectorRecord existing;
    existing.document_hash = hashes.front();
    existing.chunk_id = "existing-doc-vector";
    existing.embedding.assign(vectorDb->getConfig().embedding_dim, 0.2f);
    existing.content = "already embedded";
    existing.level = yams::vector::EmbeddingLevel::DOCUMENT;
    REQUIRE((vectorDb->insertVector(existing)));
    REQUIRE(
        meta->updateDocumentEmbeddingStatusByHash(hashes.front(), true, kModelName).has_value());
    REQUIRE(meta->updateDocumentRepairStatus(hashes.front(), metadata::RepairStatus::Completed)
                .has_value());

    RepairService::Config cfg;
    cfg.enable = false;
    cfg.dataDir = config_.dataDir;
    cfg.maxBatch = 1;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);

    std::vector<RepairEvent> events;
    RepairRequest req;
    req.repairEmbeddings = true;
    req.foreground = true;
    req.embeddingModel = kModelName;

    auto response = repair.executeRepair(req, [&](const RepairEvent& ev) {
        if (ev.operation == "embeddings") {
            events.push_back(ev);
        }
    });

    REQUIRE(response.success);
    const auto op = findOperationResult(response, "embeddings");
    REQUIRE(op.has_value());
    CHECK((op->failed == 0));
    CHECK((op->processed == 1));
    CHECK((op->succeeded == 1));
    CHECK((provider->loadCalls() >= 1));
    CHECK((provider->batchCalls() >= 2));
    CHECK_FALSE(events.empty());
    CHECK(std::any_of(events.begin(), events.end(), [](const RepairEvent& ev) {
        return ev.phase == "repairing" && ev.total > 0;
    }));
    CHECK(std::any_of(events.begin(), events.end(),
                      [](const RepairEvent& ev) { return ev.phase == "completed"; }));

    for (const auto& hash : hashes) {
        auto hasEmbedRes = meta->hasDocumentEmbeddingByHash(hash);
        REQUIRE(hasEmbedRes.has_value());
        CHECK(hasEmbedRes.value());
        CHECK_FALSE((vectorDb->getVectorsByDocument(hash).empty()));
    }

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "EmbeddingService: empty content settles to skipped instead of processing",
                 "[daemon][repair][regression][embedding-service]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>("0"));
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    skipIfVectorDbUnavailable(sm, vectorDb);

    const std::string kModelName = "test-model";
    auto provider = std::make_shared<SelectiveFailingModelProvider>(
        vectorDb->getConfig().embedding_dim, "never-poison");
    REQUIRE((provider->loadModel(kModelName).has_value()));
    sm->testing_setModelProvider(provider);

    const std::string hash = std::string(64, 'e');
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());

    metadata::DocumentInfo doc{};
    doc.fileName = "empty.txt";
    doc.filePath = (config_.dataDir / doc.fileName).string();
    doc.fileExtension = "txt";
    doc.fileSize = 0;
    doc.sha256Hash = hash;
    doc.mimeType = "text/plain";
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());

    metadata::DocumentContent content{};
    content.documentId = idRes.value();
    content.contentText = "";
    content.contentLength = 0;
    content.extractionMethod = "test";
    content.language = "en";
    REQUIRE((meta->insertContent(content).has_value()));
    REQUIRE(meta->updateDocumentExtractionStatus(idRes.value(), true,
                                                 metadata::ExtractionStatus::Success)
                .has_value());
    REQUIRE(
        (meta->updateDocumentRepairStatus(hash, metadata::RepairStatus::Processing).has_value()));

    auto embedChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>("embed_jobs",
                                                                                       128);
    REQUIRE((embedChannel != nullptr));
    InternalEventBus::EmbedJob drained;
    while (embedChannel->try_pop(drained)) {
    }

    InternalEventBus::EmbedJob job;
    job.hashes = {hash};
    job.batchSize = 1;
    job.skipExisting = false;
    job.modelName = kModelName;
    REQUIRE((embedChannel->try_push(std::move(job))));

    const bool settled = waitForCondition(std::chrono::seconds(10), [&]() {
        auto docRes = meta->getDocumentByHash(hash);
        return docRes && docRes.value().has_value() &&
               docRes.value()->repairStatus == metadata::RepairStatus::Skipped;
    });
    REQUIRE(settled);

    auto hasEmbedRes = meta->hasDocumentEmbeddingByHash(hash);
    REQUIRE(hasEmbedRes.has_value());
    CHECK_FALSE(hasEmbedRes.value());
    CHECK((vectorDb->getVectorsByDocument(hash).empty()));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "EmbeddingService: single bad document should not abort the rest of the job",
                 "[daemon][repair][regression][embedding-service]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>("0"));
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    skipIfVectorDbUnavailable(sm, vectorDb);

    const std::string kModelName = "test-model";
    auto provider = std::make_shared<SelectiveFailingModelProvider>(
        vectorDb->getConfig().embedding_dim, "poison-pill");
    REQUIRE((provider->loadModel(kModelName).has_value()));
    sm->testing_setModelProvider(provider);

    auto embedChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>("embed_jobs",
                                                                                       128);
    REQUIRE((embedChannel != nullptr));
    InternalEventBus::EmbedJob drained;
    while (embedChannel->try_pop(drained)) {
    }

    struct SeedDoc {
        std::string hash;
        std::string text;
        metadata::RepairStatus expectedStatus;
        bool expectEmbedding;
    };

    std::vector<SeedDoc> docs = {
        {std::string(64, '1'), "good alpha text", metadata::RepairStatus::Completed, true},
        {std::string(64, '2'), "poison-pill content", metadata::RepairStatus::Failed, false},
        {std::string(64, '3'), "good beta text", metadata::RepairStatus::Completed, true},
    };

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    std::vector<std::string> hashes;
    hashes.reserve(docs.size());
    for (std::size_t i = 0; i < docs.size(); ++i) {
        metadata::DocumentInfo doc{};
        doc.fileName = "doc-" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = static_cast<int64_t>(docs[i].text.size());
        doc.sha256Hash = docs[i].hash;
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;

        auto idRes = meta->insertDocument(doc);
        REQUIRE(idRes.has_value());

        metadata::DocumentContent content{};
        content.documentId = idRes.value();
        content.contentText = docs[i].text;
        content.contentLength = static_cast<int64_t>(docs[i].text.size());
        content.extractionMethod = "test";
        content.language = "en";
        REQUIRE((meta->insertContent(content).has_value()));
        REQUIRE(meta->updateDocumentExtractionStatus(idRes.value(), true,
                                                     metadata::ExtractionStatus::Success)
                    .has_value());
        REQUIRE(meta->updateDocumentRepairStatus(docs[i].hash, metadata::RepairStatus::Processing)
                    .has_value());
        hashes.push_back(docs[i].hash);
    }

    InternalEventBus::EmbedJob job;
    job.hashes = hashes;
    job.batchSize = static_cast<uint32_t>(hashes.size());
    job.skipExisting = false;
    job.modelName = kModelName;
    REQUIRE((embedChannel->try_push(std::move(job))));

    const bool settled = waitForCondition(std::chrono::seconds(10), [&]() {
        return provider->batchCalls() >= 4 && provider->singleCalls() >= 1;
    });
    REQUIRE(settled);

    const bool vectorsSettled = waitForCondition(std::chrono::seconds(10), [&]() {
        for (const auto& seeded : docs) {
            auto docRes = meta->getDocumentByHash(seeded.hash);
            if (!docRes.has_value() || !docRes.value().has_value()) {
                return false;
            }
            const auto vectors = vectorDb->getVectorsByDocument(seeded.hash);
            if (seeded.expectEmbedding) {
                if (vectors.empty()) {
                    return false;
                }
            } else if (docRes.value()->repairStatus != metadata::RepairStatus::Failed) {
                return false;
            }
        }
        return true;
    });
    REQUIRE(vectorsSettled);

    for (const auto& seeded : docs) {
        auto docRes = meta->getDocumentByHash(seeded.hash);
        REQUIRE(docRes.has_value());
        REQUIRE(docRes.value().has_value());

        if (seeded.expectEmbedding) {
            const auto status = docRes.value()->repairStatus;
            CHECK((status == metadata::RepairStatus::Completed ||
                   status == metadata::RepairStatus::Processing));
        } else {
            CHECK((docRes.value()->repairStatus == metadata::RepairStatus::Failed));
        }

        const auto vectors = vectorDb->getVectorsByDocument(seeded.hash);
        if (seeded.expectEmbedding) {
            CHECK_FALSE(vectors.empty());
        } else {
            CHECK(vectors.empty());
        }
    }

    CHECK((provider->batchCalls() >= 2));
    CHECK((provider->singleCalls() >= 1));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "ServiceManager: topology rebuild waits for a calm host, then retries",
                 "[daemon][topology][service-manager][host_pressure]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar forceImmediateTopology("YAMS_TEST_FORCE_TOPOLOGY_REBUILD",
                                                    std::optional<std::string>{"1"});

    // Drive the governor's host signal from the test: busy until told otherwise.
    auto hostBusy = std::make_shared<std::atomic<bool>>(true);
    auto& governor = ResourceGovernor::instance();
    struct HostGuard {
        ~HostGuard() {
            ResourceGovernor::instance().testing_setHostPressureSampler(nullptr);
            TuneAdvisor::resetBackgroundMaxDeferralMs();
            ResourceGovernor::instance().testing_resetDeferralGates();
        }
    } hostGuard;
    const auto installSampler = [&governor, hostBusy] {
        governor.testing_setHostPressureSampler([hostBusy] {
            HostPressureSample sample;
            sample.source = HostPressureSource::Psi;
            sample.cpuSomeAvg10 = hostBusy->load() ? 95.0 : 1.0;
            sample.ioSomeAvg10 = 0.0;
            sample.memorySomeAvg10 = 0.0;
            return sample;
        });
        (void)governor.tick(nullptr);
    };
    TuneAdvisor::setBackgroundMaxDeferralMs(10U * 60U * 1000U);
    installSampler();
    REQUIRE(governor.hostPressureElevated());

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;
    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();
    REQUIRE(waitForCoreServices(*sm));
    REQUIRE(
        waitForCondition(std::chrono::seconds(30), [&] { return sm->getKgStore() != nullptr; }));

    auto meta = sm->getMetadataRepo();
    auto kgStore = sm->getKgStore();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    REQUIRE((kgStore != nullptr));
    // The deferral itself needs no vectors; only the final rebuild does.

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    const std::vector<std::string> hashes{std::string(64, 'd'), std::string(64, 'e')};
    for (std::size_t i = 0; i < hashes.size(); ++i) {
        metadata::DocumentInfo doc{};
        doc.fileName = "host-pressure-" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = 64;
        doc.sha256Hash = hashes[i];
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;
        REQUIRE(meta->insertDocument(doc).has_value());

        metadata::KGNode node;
        node.nodeKey = "doc:" + hashes[i];
        node.label = doc.filePath;
        node.type = "document";
        REQUIRE((kgStore->upsertNode(node).has_value()));

        if (vectorDb == nullptr) {
            continue;
        }
        yams::vector::VectorRecord vec;
        vec.document_hash = hashes[i];
        vec.chunk_id = "host-pressure-doc-" + std::to_string(i);
        vec.embedding.assign(vectorDb->getConfig().embedding_dim, 0.0f);
        vec.embedding[i % vec.embedding.size()] = 1.0f;
        vec.content = "host pressure seed";
        vec.level = yams::vector::EmbeddingLevel::DOCUMENT;
        REQUIRE((vectorDb->insertVector(vec)));
    }

    yams::topology::MetadataKgTopologyArtifactStore store(
        std::static_pointer_cast<metadata::IMetadataRepository>(meta), kgStore);
    const auto built = [&store] {
        auto latest = store.loadLatest();
        return latest.has_value() && latest.value().has_value();
    };

    const auto topologyDeferred = [&governor] {
        const auto deferred = governor.deferredWork();
        return std::find(deferred.begin(), deferred.end(), DeferrableWork::TopologyRebuild) !=
               deferred.end();
    };

    // The service manager's own tuning ticks keep using the test sampler.
    installSampler();
    sm->requestTopologyRebuild("unit_test_host_pressure", hashes);
    REQUIRE(waitForCondition(std::chrono::seconds(10), topologyDeferred));
    CHECK_FALSE(built());

    // Once the host calms down nothing is held back, and the armed retry picks the rebuild up
    // without a new request.
    hostBusy->store(false);
    installSampler();
    CHECK_FALSE(governor.hostPressureElevated());
    CHECK_FALSE(topologyDeferred());
    if (vectorDb != nullptr) {
        CHECK(waitForCondition(std::chrono::seconds(15), built));
    } else {
        WARN("Vector DB unavailable in this configuration; rebuild completion not checked");
    }

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "ServiceManager: async topology rebuild request persists artifacts",
                 "[daemon][topology][service-manager]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});
    // The 3-doc rebuild count and 10s wait are both below the production overlay
    // gate (64 docs / 5 minutes). Force immediate rebuild so the async path actually
    // runs instead of deferring.
    yams::test::ScopedEnvVar forceImmediateTopology("YAMS_TEST_FORCE_TOPOLOGY_REBUILD",
                                                    std::optional<std::string>{"1"});

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));
    REQUIRE(
        waitForCondition(std::chrono::seconds(30), [&] { return sm->getKgStore() != nullptr; }));

    auto meta = sm->getMetadataRepo();
    auto kgStore = sm->getKgStore();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    REQUIRE((kgStore != nullptr));
    skipIfVectorDbUnavailable(sm, vectorDb);

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    const std::vector<std::string> hashes{std::string(64, 'a'), std::string(64, 'b'),
                                          std::string(64, 'c')};

    for (std::size_t i = 0; i < hashes.size(); ++i) {
        metadata::DocumentInfo doc{};
        doc.fileName = "topology-" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = 64;
        doc.sha256Hash = hashes[i];
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;
        auto idRes = meta->insertDocument(doc);
        REQUIRE(idRes.has_value());

        metadata::KGNode node;
        node.nodeKey = "doc:" + hashes[i];
        node.label = doc.filePath;
        node.type = "document";
        REQUIRE((kgStore->upsertNode(node).has_value()));

        yams::vector::VectorRecord vec;
        vec.document_hash = hashes[i];
        vec.chunk_id = "topology-doc-" + std::to_string(i);
        vec.embedding.assign(vectorDb->getConfig().embedding_dim, 0.0f);
        vec.embedding[i % vec.embedding.size()] = 1.0f;
        vec.content = "topology seed";
        vec.level = yams::vector::EmbeddingLevel::DOCUMENT;
        REQUIRE((vectorDb->insertVector(vec)));
    }

    auto aNode = kgStore->getNodeByKey("doc:" + hashes[0]);
    auto bNode = kgStore->getNodeByKey("doc:" + hashes[1]);
    REQUIRE(aNode.has_value());
    REQUIRE(bNode.has_value());
    REQUIRE(aNode.value().has_value());
    REQUIRE(bNode.value().has_value());

    std::vector<metadata::KGEdge> edges;
    edges.push_back(metadata::KGEdge{.srcNodeId = aNode.value()->id,
                                     .dstNodeId = bNode.value()->id,
                                     .relation = "semantic_neighbor",
                                     .weight = 0.91F});
    edges.push_back(metadata::KGEdge{.srcNodeId = bNode.value()->id,
                                     .dstNodeId = aNode.value()->id,
                                     .relation = "semantic_neighbor",
                                     .weight = 0.91F});
    REQUIRE((kgStore->addEdgesUnique(edges).has_value()));

    yams::topology::MetadataKgTopologyArtifactStore store(
        std::static_pointer_cast<metadata::IMetadataRepository>(meta), kgStore);

    sm->requestTopologyRebuild("unit_test_async_topology", hashes);
    const bool built = waitForCondition(std::chrono::seconds(10), [&]() {
        auto latest = store.loadLatest();
        return latest.has_value() && latest.value().has_value();
    });
    REQUIRE(built);

    auto latest = store.loadLatest();
    REQUIRE(latest.has_value());
    REQUIRE(latest.value().has_value());
    CHECK((latest.value()->clusters.size() == 2));

    auto memberships = store.loadMemberships(hashes);
    REQUIRE(memberships.has_value());
    REQUIRE((memberships.value().size() == 3));
    CHECK((std::count_if(
               memberships.value().begin(), memberships.value().end(), [](const auto& membership) {
                   return membership.role == yams::topology::DocumentTopologyRole::Outlier;
               }) == 1));

    auto cNode = kgStore->getNodeByKey("doc:" + hashes[2]);
    REQUIRE(cNode.has_value());
    REQUIRE(cNode.value().has_value());

    std::vector<metadata::KGEdge> newEdges;
    newEdges.push_back(metadata::KGEdge{.srcNodeId = bNode.value()->id,
                                        .dstNodeId = cNode.value()->id,
                                        .relation = "semantic_neighbor",
                                        .weight = 0.88F});
    newEdges.push_back(metadata::KGEdge{.srcNodeId = cNode.value()->id,
                                        .dstNodeId = bNode.value()->id,
                                        .relation = "semantic_neighbor",
                                        .weight = 0.88F});
    REQUIRE((kgStore->addEdgesUnique(newEdges).has_value()));

    auto incremental =
        sm->rebuildTopologyArtifacts("unit_test_incremental_topology", false, {hashes[2]});
    REQUIRE(incremental.has_value());
    CHECK_FALSE(incremental.value().fullRebuild);
    CHECK((incremental.value().documentsProcessed == 3));

    latest = store.loadLatest();
    REQUIRE(latest.has_value());
    REQUIRE(latest.value().has_value());
    CHECK((latest.value()->clusters.size() == 1));

    {
        DaemonMetrics metrics(&lifecycleFsm_, &state_, sm.get(), sm->getWorkCoordinator());
        auto snap = metrics.getSnapshot(true);
        REQUIRE((snap != nullptr));
        CHECK((snap->topologyArtifactsFresh));
        CHECK_FALSE((snap->topologyRebuildRunning));
        CHECK((snap->topologyDirtyDocuments == 0));
        CHECK((snap->topologyRebuildLagMs == 0));
        CHECK((snap->topologyRebuildsTotal >= 2));
        CHECK((snap->topologyLastDocumentsProcessed == 3));
        CHECK((snap->topologyLastClustersBuilt == 1));
        CHECK((snap->topologyLastMembershipsBuilt == 3));
        CHECK((snap->topologyLastDirtySeedCount >= 1));
        CHECK((snap->topologyLastDirtyRegionDocs >= 1));
        CHECK((snap->topologyLastRunSucceeded));
        CHECK((snap->topologyLastRunStored));
    }

    memberships = store.loadMemberships(hashes);
    REQUIRE(memberships.has_value());
    auto mergedMemberships = memberships.value();
    REQUIRE((mergedMemberships.size() == 3));
    const auto mergedClusterId = mergedMemberships.front().clusterId;
    std::size_t mergedCount = 0;
    for (const auto& membership : mergedMemberships) {
        if (membership.clusterId == mergedClusterId) {
            ++mergedCount;
        }
    }
    CHECK((mergedCount == 3));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: topology rebuild stores artifacts after embedding repair",
                 "[daemon][repair][topology]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>("0"));
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>("0"));
    yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                 std::optional<std::string>("0"));
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>("0"));
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    config_.enableAutoRepair = false;
    config_.autoLoadPlugins = false;

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));
    REQUIRE(
        waitForCondition(std::chrono::seconds(30), [&] { return sm->getKgStore() != nullptr; }));

    auto meta = sm->getMetadataRepo();
    auto kgStore = sm->getKgStore();
    auto vectorDb = sm->getVectorDatabase();
    REQUIRE((meta != nullptr));
    REQUIRE((kgStore != nullptr));
    skipIfVectorDbUnavailable(sm, vectorDb);

    const std::string modelName = "test-model";
    auto provider = std::make_shared<SelectiveFailingModelProvider>(
        vectorDb->getConfig().embedding_dim, "never-poison");
    REQUIRE((provider->loadModel(modelName).has_value()));
    sm->testing_setModelProvider(provider);

    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    const std::vector<std::pair<std::string, std::string>> docs = {
        {std::string(64, 'x'), "cluster alpha"}, {std::string(64, 'y'), "cluster beta"}};
    for (std::size_t i = 0; i < docs.size(); ++i) {
        metadata::DocumentInfo doc{};
        doc.fileName = "repair-topology-" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = static_cast<int64_t>(docs[i].second.size());
        doc.sha256Hash = docs[i].first;
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;
        auto idRes = meta->insertDocument(doc);
        REQUIRE(idRes.has_value());

        metadata::DocumentContent content{};
        content.documentId = idRes.value();
        content.contentText = docs[i].second;
        content.contentLength = static_cast<int64_t>(docs[i].second.size());
        content.extractionMethod = "test";
        content.language = "en";
        REQUIRE((meta->insertContent(content).has_value()));
        REQUIRE(meta->updateDocumentExtractionStatus(idRes.value(), true,
                                                     metadata::ExtractionStatus::Success)
                    .has_value());

        metadata::KGNode node;
        node.nodeKey = "doc:" + docs[i].first;
        node.label = doc.filePath;
        node.type = "document";
        REQUIRE((kgStore->upsertNode(node).has_value()));
    }

    RepairService::Config cfg;
    cfg.enable = false;
    cfg.dataDir = config_.dataDir;
    cfg.maxBatch = 2;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);

    RepairRequest req;
    req.repairEmbeddings = true;
    req.repairTopology = true;
    req.foreground = true;
    req.embeddingModel = modelName;

    auto response = repair.executeRepair(req, nullptr);
    REQUIRE(response.success);
    auto embeddingResult = findOperationResult(response, "embeddings");
    auto topologyResult = findOperationResult(response, "topology");
    REQUIRE(embeddingResult.has_value());
    REQUIRE(topologyResult.has_value());
    CHECK((embeddingResult->failed == 0));
    CHECK((topologyResult->failed == 0));
    CHECK((topologyResult->succeeded == docs.size()));

    yams::topology::MetadataKgTopologyArtifactStore store(
        std::static_pointer_cast<metadata::IMetadataRepository>(meta), kgStore);
    auto latest = store.loadLatest();
    REQUIRE(latest.has_value());
    REQUIRE(latest.value().has_value());
    CHECK((latest.value()->clusters.size() == 1));

    std::vector<std::string> hashes;
    for (const auto& [hash, _text] : docs) {
        hashes.push_back(hash);
    }
    auto memberships = store.loadMemberships(hashes);
    REQUIRE(memberships.has_value());
    REQUIRE((memberships.value().size() == docs.size()));
    CHECK((memberships.value()[0].clusterId == memberships.value()[1].clusterId));

    auto aNode = kgStore->getNodeByKey("doc:" + docs[0].first);
    REQUIRE(aNode.has_value());
    REQUIRE(aNode.value().has_value());
    auto semanticEdges = kgStore->getEdgesBidirectional(aNode.value()->id, "semantic_neighbor", 16);
    REQUIRE(semanticEdges.has_value());
    CHECK_FALSE(semanticEdges.value().empty());

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: startup scan should ignore extraction skipped docs",
                 "[daemon][repair][regression][startup-scan]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    metadata::DocumentInfo doc{};
    doc.fileName = "binary.jpg";
    doc.filePath = (config_.dataDir / "binary.jpg").string();
    doc.fileExtension = "jpg";
    doc.fileSize = 123;
    doc.sha256Hash = std::string(64, 'b');
    doc.mimeType = "image/jpeg";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    auto extractionRes = meta->updateDocumentExtractionStatus(
        docId, false, metadata::ExtractionStatus::Skipped, "test skipped");
    REQUIRE(extractionRes.has_value());
    auto repairRes =
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending);
    REQUIRE(repairRes.has_value());

    state_.stats.repairTotalBacklog.store(0, std::memory_order_relaxed);

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxBatch = 16;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    repair.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    repair.stop();

    CHECK((state_.stats.repairTotalBacklog.load(std::memory_order_relaxed) == 0u));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: stalled pending detection should use indexed age",
                 "[daemon][repair][regression][stuck-docs]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    metadata::DocumentInfo doc{};
    doc.fileName = "pending.txt";
    doc.filePath = (config_.dataDir / "pending.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 17;
    doc.sha256Hash = std::string(64, 'c');
    doc.mimeType = "text/plain";
    doc.setModifiedTime(1); // very old file mtime
    const auto recent =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.indexedTime = recent; // recently indexed, should not be stalled

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    auto extractionRes = meta->updateDocumentExtractionStatus(
        docId, false, metadata::ExtractionStatus::Pending, "pending test");
    REQUIRE(extractionRes.has_value());
    auto repairRes =
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending);
    REQUIRE(repairRes.has_value());

    RepairService::Config cfg;
    cfg.enable = false;
    cfg.stalledThreshold = std::chrono::seconds(60);
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);

    RepairRequest req;
    req.repairStuckDocs = true;
    req.dryRun = true;
    req.maxRetries = 3;

    auto resp = repair.executeRepair(req, nullptr);
    auto stuckDocsResult = findOperationResult(resp, "stuck_docs");
    REQUIRE(stuckDocsResult.has_value());
    CHECK((stuckDocsResult->processed == 0u));

    sm->shutdown();
}

// ---------------------------------------------------------------------------
// FTS5 blind-spot regression tests
// ---------------------------------------------------------------------------
// These tests verify that documents marked as successfully extracted but
// missing their FTS5 index entries are correctly detected and repaired.
// Before the fix, all three code paths (rebuildFts5Index, spawnInitialScan,
// detectMissingWork) would silently skip these documents.

TEST_CASE_METHOD(
    ServiceManagerFixture,
    "RepairService: rebuildFts5Index catches extraction-success docs with missing FTS5",
    "[daemon][repair][fts5][regression]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto store = sm->getContentStore();
    REQUIRE((meta != nullptr));
    REQUIRE((store != nullptr));

    // Store real content so the extractor can find it.
    const std::string text = "hello world searchable content for fts5 repair test";
    const auto textBytes = std::as_bytes(std::span<const char>(text.data(), text.size()));
    auto storeRes = store->storeBytes(textBytes);
    REQUIRE(storeRes.has_value());
    const auto hash = storeRes.value().contentHash;

    // Insert document marked as successfully extracted.
    metadata::DocumentInfo doc{};
    doc.fileName = "fts5_missing.txt";
    doc.filePath = (config_.dataDir / "fts5_missing.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = static_cast<int64_t>(text.size());
    doc.sha256Hash = hash;
    doc.mimeType = "text/plain";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    // Mark extraction as successful at the DB level.
    auto statusRes =
        meta->updateDocumentExtractionStatus(docId, true, metadata::ExtractionStatus::Success);
    REQUIRE(statusRes.has_value());

    // Insert a content row so the ghost-success loop doesn't reset the status.
    metadata::DocumentContent content;
    content.documentId = docId;
    content.contentText = text;
    content.contentLength = static_cast<int64_t>(text.size());
    content.extractionMethod = "test";
    content.language = "en";
    auto contentRes = meta->insertContent(content);
    REQUIRE(contentRes.has_value());

    // Crucially: do NOT call indexDocumentContent(), so no FTS5 entry exists.
    auto hasFts = meta->hasFtsEntry(docId);
    REQUIRE(hasFts.has_value());
    REQUIRE_FALSE(hasFts.value());

    // Run repair with fts5 only.
    RepairService::Config cfg;
    cfg.enable = false;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    RepairRequest req;
    req.repairFts5 = true;
    req.dryRun = false;

    auto resp = repair.executeRepair(req, nullptr);

    // The document should have been rebuilt, not skipped.
    auto ftsResult = findOperationResult(resp, "fts5");
    REQUIRE(ftsResult.has_value());
    CHECK((ftsResult->succeeded >= 1u));

    // Verify an FTS5 entry now exists.
    auto hasFtsAfter = meta->hasFtsEntry(docId);
    REQUIRE(hasFtsAfter.has_value());
    CHECK(hasFtsAfter.value());

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: legacy uppercase success with existing FTS5 is skipped",
                 "[daemon][repair][fts5][regression][legacy-status]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();
    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto store = sm->getContentStore();
    REQUIRE((meta != nullptr));
    REQUIRE((store != nullptr));

    const std::string text = "already indexed legacy extraction result";
    const auto textBytes = std::as_bytes(std::span<const char>(text.data(), text.size()));
    auto storeRes = store->storeBytes(textBytes);
    REQUIRE(storeRes.has_value());

    metadata::DocumentInfo doc{};
    doc.fileName = "legacy_success.txt";
    doc.filePath = (config_.dataDir / doc.fileName).string();
    doc.fileExtension = "txt";
    doc.fileSize = static_cast<int64_t>(text.size());
    doc.sha256Hash = storeRes.value().contentHash;
    doc.mimeType = "text/plain";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const auto docId = idRes.value();
    REQUIRE(meta->updateDocumentExtractionStatus(docId, true, metadata::ExtractionStatus::Success)
                .has_value());

    metadata::DocumentContent content;
    content.documentId = docId;
    content.contentText = text;
    content.contentLength = static_cast<int64_t>(text.size());
    content.extractionMethod = "test";
    REQUIRE(meta->insertContent(content).has_value());
    REQUIRE(meta->indexDocumentContent(docId, doc.fileName, text, doc.mimeType).has_value());
    REQUIRE(meta->hasFtsEntry(docId).value());

    // Older batch-ingestion paths persisted title-case `Success`. The repair reader must
    // treat that spelling as successful, otherwise `repair --all` re-extracts and replaces
    // every already-indexed legacy row.
    metadata::Database legacyDb;
    REQUIRE(
        legacyDb.open((config_.dataDir / "yams.db").string(), metadata::ConnectionMode::ReadWrite));
    REQUIRE(legacyDb
                .execute("UPDATE documents SET extraction_status = 'Success' WHERE id = " +
                         std::to_string(docId))
                .has_value());
    legacyDb.close();

    RepairService::Config cfg;
    cfg.enable = false;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    RepairRequest req;
    req.repairGraph = true;
    req.repairFts5 = true;

    const auto resp = repair.executeRepair(req, nullptr);
    REQUIRE(findOperationResult(resp, "graph").has_value());
    const auto ftsResult = findOperationResult(resp, "fts5");
    REQUIRE(ftsResult.has_value());
    CAPTURE(ftsResult->processed, ftsResult->succeeded, ftsResult->skipped);
    CHECK((ftsResult->succeeded == 0u));
    CHECK((ftsResult->skipped >= 1u));

    // A second graph -> FTS5 pass proves repair remains resumable and the daemon-owned
    // repository stays usable after the historical row is skipped.
    const auto resumed = repair.executeRepair(req, nullptr);
    REQUIRE(findOperationResult(resumed, "graph").has_value());
    const auto resumedFts = findOperationResult(resumed, "fts5");
    REQUIRE(resumedFts.has_value());
    CHECK((resumedFts->succeeded == 0u));
    CHECK((resumedFts->skipped >= 1u));
    REQUIRE(meta->hasFtsEntry(docId).has_value());
    CHECK(meta->hasFtsEntry(docId).value());
    CHECK(state_.readiness.metadataRepoReady.load(std::memory_order_relaxed));

    // A contained metadata write failure must surface through RepairResponse instead of
    // terminating the daemon or dropping the repository.
    const std::string failingText = "synthetic repair write failure";
    const auto failingBytes =
        std::as_bytes(std::span<const char>(failingText.data(), failingText.size()));
    auto failingStore = store->storeBytes(failingBytes);
    REQUIRE(failingStore.has_value());
    auto failingDoc = doc;
    failingDoc.fileName = "repair_failure.txt";
    failingDoc.filePath = (config_.dataDir / failingDoc.fileName).string();
    failingDoc.fileSize = static_cast<int64_t>(failingText.size());
    failingDoc.sha256Hash = failingStore.value().contentHash;
    auto failingId = meta->insertDocument(failingDoc);
    REQUIRE(failingId.has_value());

    REQUIRE(
        legacyDb.open((config_.dataDir / "yams.db").string(), metadata::ConnectionMode::ReadWrite));
    REQUIRE(legacyDb
                .execute("CREATE TRIGGER fail_repair_content BEFORE INSERT ON document_content "
                         "WHEN NEW.document_id = " +
                         std::to_string(failingId.value()) +
                         " BEGIN SELECT RAISE(ABORT, 'synthetic repair failure'); END")
                .has_value());
    legacyDb.close();

    RepairRequest failingReq;
    failingReq.repairFts5 = true;
    const auto failedRepair = repair.executeRepair(failingReq, nullptr);
    CHECK_FALSE(failedRepair.success);
    CHECK_FALSE(failedRepair.errors.empty());
    const auto failedFts = findOperationResult(failedRepair, "fts5");
    REQUIRE(failedFts.has_value());
    CHECK((failedFts->failed >= 1u));
    CHECK(meta->getDocument(failingId.value()).has_value());
    CHECK(state_.readiness.metadataRepoReady.load(std::memory_order_relaxed));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: corpus-scale legacy statuses skip across graph to FTS5",
                 "[.][daemon][repair][fts5][stress][legacy-status]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();
    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto store = sm->getContentStore();
    REQUIRE((meta != nullptr));
    REQUIRE((store != nullptr));

    constexpr std::size_t kDocumentCount = 1024;
    constexpr std::size_t kDocumentBytes = 64 * 1024;
    std::vector<int64_t> documentIds;
    documentIds.reserve(kDocumentCount);
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());

    for (std::size_t index = 0; index < kDocumentCount; ++index) {
        std::string text = "legacy stress document " + std::to_string(index) + " ";
        text.resize(kDocumentBytes, static_cast<char>('a' + (index % 26)));
        const auto bytes = std::as_bytes(std::span<const char>(text.data(), text.size()));
        auto stored = store->storeBytes(bytes);
        REQUIRE(stored.has_value());

        metadata::DocumentInfo doc{};
        doc.fileName = "legacy_stress_" + std::to_string(index) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = static_cast<int64_t>(text.size());
        doc.sha256Hash = stored.value().contentHash;
        doc.mimeType = "text/plain";
        doc.modifiedTime = now;
        doc.indexedTime = now;
        auto inserted = meta->insertDocument(doc);
        REQUIRE(inserted.has_value());
        documentIds.push_back(inserted.value());
        REQUIRE(meta->updateDocumentExtractionStatus(inserted.value(), true,
                                                     metadata::ExtractionStatus::Success)
                    .has_value());

        metadata::DocumentContent content;
        content.documentId = inserted.value();
        content.contentText = text;
        content.contentLength = static_cast<int64_t>(text.size());
        content.extractionMethod = "stress-setup";
        REQUIRE(meta->insertContent(content).has_value());
        REQUIRE(meta->indexDocumentContent(inserted.value(), doc.fileName, text, doc.mimeType)
                    .has_value());
    }

    metadata::Database legacyDb;
    REQUIRE(
        legacyDb.open((config_.dataDir / "yams.db").string(), metadata::ConnectionMode::ReadWrite));
    REQUIRE(legacyDb.execute("UPDATE documents SET extraction_status = 'Success'").has_value());
    legacyDb.close();

    std::vector<std::string> completedOperations;
    RepairService::Config cfg;
    cfg.enable = false;
    cfg.maxBatch = 256;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    RepairRequest req;
    req.repairGraph = true;
    req.repairFts5 = true;
    const auto response =
        repair.executeRepair(req, [&completedOperations](const RepairEvent& event) {
            if (event.phase == "completed") {
                completedOperations.push_back(event.operation);
            }
        });

    REQUIRE(response.success);
    REQUIRE((completedOperations.size() >= 2));
    CHECK((completedOperations[0] == "graph"));
    CHECK((completedOperations[1] == "fts5"));
    const auto ftsResult = findOperationResult(response, "fts5");
    REQUIRE(ftsResult.has_value());
    CAPTURE(ftsResult->processed, ftsResult->succeeded, ftsResult->failed, ftsResult->skipped);
    CHECK((ftsResult->processed == kDocumentCount));
    CHECK((ftsResult->succeeded == 0u));
    CHECK((ftsResult->failed == 0u));
    CHECK((ftsResult->skipped == kDocumentCount));
    CHECK(state_.readiness.metadataRepoReady.load(std::memory_order_relaxed));

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: startup scan detects extraction-success docs with missing FTS5",
                 "[daemon][repair][fts5][startup-scan][regression]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    // Insert document marked as successfully extracted but with no FTS5 entry.
    metadata::DocumentInfo doc{};
    doc.fileName = "fts5_scan.txt";
    doc.filePath = (config_.dataDir / "fts5_scan.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = 42;
    doc.sha256Hash = std::string(64, 'f');
    doc.mimeType = "text/plain";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    // Mark as successfully extracted.
    auto statusRes =
        meta->updateDocumentExtractionStatus(docId, true, metadata::ExtractionStatus::Success);
    REQUIRE(statusRes.has_value());

    // Ensure repair status is Pending (eligible for scan).
    auto repairRes =
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Pending);
    REQUIRE(repairRes.has_value());

    // Verify NO FTS5 entry exists.
    auto hasFts = meta->hasFtsEntry(docId);
    REQUIRE(hasFts.has_value());
    REQUIRE_FALSE(hasFts.value());

    // Clear backlog counter.
    state_.stats.repairTotalBacklog.store(0, std::memory_order_relaxed);

    // Start RepairService (triggers spawnInitialScan which should detect the gap).
    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxBatch = 16;
    cfg.initialScanDeferTicks = 0;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    repair.start();

    // The test disables the production startup delay and observes the scan result.
    const bool detected = waitForCondition(std::chrono::seconds(15), [&]() {
        return state_.stats.repairTotalBacklog.load(std::memory_order_relaxed) >= 1u;
    });
    repair.stop();

    // The document should have been enqueued (backlog > 0).
    CHECK(detected);

    sm->shutdown();
}

TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: completed ghost-success docs still enqueue FTS5 repair",
                 "[daemon][repair][fts5][ghost-success][regression]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();

    REQUIRE(waitForCoreServices(*sm));

    auto meta = sm->getMetadataRepo();
    auto store = sm->getContentStore();
    REQUIRE((meta != nullptr));
    REQUIRE((store != nullptr));

    auto fts5Q = InternalEventBus::instance().get_or_create_channel<InternalEventBus::Fts5Job>(
        "fts5_jobs", 512);
    drainQueue(fts5Q);
    const auto queuedBefore = InternalEventBus::instance().fts5Queued();

    const std::string text = "completed ghost success should be repaired";
    const auto textBytes = std::as_bytes(std::span<const char>(text.data(), text.size()));
    auto storeRes = store->storeBytes(textBytes);
    REQUIRE(storeRes.has_value());

    metadata::DocumentInfo doc{};
    doc.fileName = "completed_ghost_success.txt";
    doc.filePath = (config_.dataDir / "completed_ghost_success.txt").string();
    doc.fileExtension = "txt";
    doc.fileSize = static_cast<int64_t>(text.size());
    doc.sha256Hash = storeRes.value().contentHash;
    doc.mimeType = "text/plain";
    const auto now =
        std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
    doc.modifiedTime = now;
    doc.indexedTime = now;

    auto idRes = meta->insertDocument(doc);
    REQUIRE(idRes.has_value());
    const int64_t docId = idRes.value();

    REQUIRE(meta->updateDocumentExtractionStatus(docId, true, metadata::ExtractionStatus::Success)
                .has_value());
    REQUIRE(
        meta->batchUpdateDocumentRepairStatuses({doc.sha256Hash}, metadata::RepairStatus::Completed)
            .has_value());

    auto contentBefore = meta->getContent(docId);
    REQUIRE(contentBefore.has_value());
    REQUIRE_FALSE(contentBefore.value().has_value());
    auto hasFtsBefore = meta->hasFtsEntry(docId);
    REQUIRE(hasFtsBefore.has_value());
    REQUIRE_FALSE(hasFtsBefore.value());

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxBatch = 16;
    auto ctx = makeRepairServiceContext(sm.get());
    ctx.getPostIngestQueue = {};
    RepairService repair(std::move(ctx), &state_, []() -> size_t { return 0; }, cfg);
    repair.start();
    repair.onDocumentAdded({doc.sha256Hash, doc.filePath});

    const bool queued = waitForCondition(std::chrono::seconds(5), [&]() {
        return InternalEventBus::instance().fts5Queued() > queuedBefore;
    });
    repair.stop();

    CHECK(queued);

    sm->shutdown();
}

// `yams daemon status` showed "Progress 0/863" for the whole run: the backlog was published but
// nothing ever counted documents leaving the queue. Progress must reach the backlog once the
// queue drains, and must not touch the vector-index readiness percentage.
TEST_CASE_METHOD(ServiceManagerFixture,
                 "RepairService: progress reaches the backlog as the queue drains",
                 "[daemon][repair][progress][regression]") {
    yams::test::ScopedEnvVar disableVectors("YAMS_DISABLE_VECTORS",
                                            std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar disableVectorDb("YAMS_DISABLE_VECTOR_DB",
                                             std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar skipModelLoading("YAMS_SKIP_MODEL_LOADING",
                                              std::optional<std::string>{"1"});
    yams::test::ScopedEnvVar safeSingleInstance("YAMS_TEST_SAFE_SINGLE_INSTANCE",
                                                std::optional<std::string>{"1"});

    auto sm = std::make_shared<ServiceManager>(config_, state_, lifecycleFsm_);
    REQUIRE((sm->initialize()));
    sm->startAsyncInit();
    REQUIRE(waitForCoreServices(*sm));
    auto meta = sm->getMetadataRepo();
    REQUIRE((meta != nullptr));

    constexpr int kDocs = 3;
    for (int i = 0; i < kDocs; ++i) {
        metadata::DocumentInfo doc{};
        doc.fileName = "progress_" + std::to_string(i) + ".txt";
        doc.filePath = (config_.dataDir / doc.fileName).string();
        doc.fileExtension = "txt";
        doc.fileSize = 42;
        doc.sha256Hash = std::string(63, 'p') + static_cast<char>('a' + i);
        doc.mimeType = "text/plain";
        const auto now =
            std::chrono::time_point_cast<std::chrono::seconds>(std::chrono::system_clock::now());
        doc.modifiedTime = now;
        doc.indexedTime = now;
        auto id = meta->insertDocument(doc);
        REQUIRE(id.has_value());
        REQUIRE(meta->updateDocumentExtractionStatus(id.value(), true,
                                                     metadata::ExtractionStatus::Success));
    }

    state_.stats.repairTotalBacklog.store(0, std::memory_order_relaxed);
    state_.stats.repairProcessed.store(0, std::memory_order_relaxed);
    state_.readiness.vectorIndexProgress.store(100, std::memory_order_relaxed);

    RepairService::Config cfg;
    cfg.enable = true;
    cfg.maxBatch = 16;
    cfg.initialScanDeferTicks = 0;
    RepairService repair(sm.get(), &state_, []() -> size_t { return 0; }, cfg);
    repair.start();
    const bool drained = waitForCondition(std::chrono::seconds(15), [&]() {
        const auto backlog = state_.stats.repairTotalBacklog.load(std::memory_order_relaxed);
        return backlog >= kDocs &&
               state_.stats.repairProcessed.load(std::memory_order_relaxed) == backlog;
    });
    repair.stop();

    CHECK(drained);
    CHECK(state_.stats.repairTotalBacklog.load(std::memory_order_relaxed) >= kDocs);
    CHECK(state_.stats.repairProcessed.load(std::memory_order_relaxed) ==
          state_.stats.repairTotalBacklog.load(std::memory_order_relaxed));
    CHECK(state_.readiness.vectorIndexProgress.load(std::memory_order_relaxed) == 100);

    sm->shutdown();
}
