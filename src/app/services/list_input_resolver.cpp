#include <yams/app/services/list_input_resolver.hpp>
#include <yams/app/services/services.hpp>

#include <algorithm>
#include <filesystem>

namespace yams::app::services {

ResolvedListInput resolveNameToPatternIfLocalFile(const std::string& name) {
    ResolvedListInput out;
    out.pattern = name;
    if (name.empty())
        return out;

    const bool hasWildcards = name.find_first_of("*?") != std::string::npos;
    if (hasWildcards) {
        auto normalized = utils::normalizeLookupPath(name);
        if (normalized.changed) {
            out.pattern = normalized.normalized;
        }
        out.kind = ResolvedListInputKind::Pattern;
        return out;
    }

    namespace fs = std::filesystem;
    std::error_code ec;
    fs::path rawPath{name};
    if (!fs::exists(rawPath, ec)) {
        out.kind = ResolvedListInputKind::HistoricalPath;
        if (rawPath.is_absolute()) {
            auto normalized = utils::normalizeLookupPath(name);
            if (normalized.changed) {
                out.pattern = normalized.normalized;
            }
        } else {
            // Preserve relative logical names (e.g. "r19/swarm12/x") without prepending cwd.
            std::string logical = name;
            std::replace(logical.begin(), logical.end(), '\\', '/');
            while (logical.size() > 2 && logical[0] == '.' && logical[1] == '/') {
                logical.erase(0, 2);
            }
            out.pattern = std::move(logical);
        }
        return out;
    }

    auto normalized = utils::normalizeLookupPath(name);
    if (normalized.changed) {
        out.pattern = normalized.normalized;
    }

    fs::path p{out.pattern};
    fs::path abs = fs::weakly_canonical(p, ec);
    if (ec) {
        std::error_code ec2;
        fs::path tmp = fs::absolute(p, ec2);
        abs = ec2 ? p : tmp;
    }
    out.absPath = abs.string();

    if (fs::is_directory(p, ec)) {
        out.kind = ResolvedListInputKind::LocalDirectory;
        out.isLocalDirectory = true;
        out.pattern = abs.string();
        return out;
    }

    if (fs::is_regular_file(p, ec)) {
        out.kind = ResolvedListInputKind::LocalFile;
        out.isLocalFile = true;
        out.pattern = abs.string();
        return out;
    }

    out.kind = ResolvedListInputKind::HistoricalPath;
    out.pattern = abs.string();
    return out;
}

} // namespace yams::app::services
