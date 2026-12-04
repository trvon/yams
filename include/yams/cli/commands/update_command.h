#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yams/cli/command.h>
#include <yams/core/types.h>
#include <yams/metadata/metadata_repository.h>

namespace yams {
namespace api {
class IContentStore; // Forward declaration
}
namespace daemon {
struct UpdateDocumentRequest;
struct UpdateDocumentResponse;
} // namespace daemon
} // namespace yams

namespace yams::cli {

using yams::Result;

// Parse one or more `--metadata` / `--expect-meta` arguments into ordered (key, value) pairs.
// Supports repeatable flags (`-m k1=v1 -m k2=v2`) and comma-separated pairs (`-m "k1=v1,k2=v2"`),
// splitting on `,` only when the following segment starts with a valid non-empty key
// (`[A-Za-z0-9_.:/-]+`) followed by `=`. Commas inside free-text values are preserved.
Result<std::vector<std::pair<std::string, std::string>>>
parseUpdateMetadataArgs(const std::vector<std::string>& rawArgs,
                        std::string_view flagName = "--metadata");

class UpdateCommand : public ICommand {
public:
    // Constructors for testing
    UpdateCommand() = default;
    UpdateCommand(std::shared_ptr<metadata::MetadataRepository> metadataRepo,
                  std::shared_ptr<api::IContentStore> contentStore)
        : metadataRepo_(metadataRepo), contentStore_(contentStore) {}

    // ICommand interface
    std::string getName() const override;
    std::string getDescription() const override;
    void registerCommand(CLI::App& app, YamsCLI* cli) override;
    Result<void> execute() override;
    // Async path to avoid blocking the client pipeline
    boost::asio::awaitable<Result<void>> executeAsync() override;

    // Testing interface
    void setHash(const std::string& hash) { hash_ = hash; }
    void setKey(const std::string& key) { metadata_.push_back(key + "="); }
    void setValue(const std::string& value) {
        if (!metadata_.empty() && metadata_.back().back() == '=') {
            metadata_.back() += value;
        }
    }
    void parseArguments(const std::vector<std::string>& args);

private:
    Result<yams::daemon::UpdateDocumentRequest> buildUpdateDocumentRequest() const;
    Result<void> renderUpdateResponse(const yams::daemon::UpdateDocumentResponse& resp) const;
    Result<void> executeLocal();
    void emitConflictJsonIfNeeded(const Error& err) const;
    YamsCLI* cli_ = nullptr;
    std::string hash_;
    std::string name_;
    std::vector<std::string> metadata_;
    std::vector<std::string> expect_metadata_;
    std::vector<std::string> add_tags_;
    std::vector<std::string> remove_tags_;
    bool verbose_ = false;
    bool latest_ = false;
    bool oldest_ = false;
    bool noSession_ = false;
    std::string format_ = "text";

    // Dependencies for testing
    std::shared_ptr<metadata::MetadataRepository> metadataRepo_;
    std::shared_ptr<api::IContentStore> contentStore_;

    Result<std::string> resolveNameToHashSmart(const std::string& name);
};

// Factory function
std::unique_ptr<ICommand> createUpdateCommand();

} // namespace yams::cli
