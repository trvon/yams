// Copyright (c) 2025-2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#if !defined(__wasi__)
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#endif
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
