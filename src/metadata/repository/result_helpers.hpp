// Copyright (c) 2025-2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

/**
 * @file result_helpers.hpp
 * @brief Forwarding header for <yams/core/result_helpers.hpp>.
 *
 * Retained for compatibility with existing metadata repository callers and tests
 * that reference `yams::metadata::repository::*`.
 */

#include <yams/core/result_helpers.hpp>

namespace yams::metadata::repository {

using yams::and_then;
using yams::combine;
using yams::from_optional;
using yams::or_else;
using yams::scope_exit;
using yams::ScopeGuard;
using yams::to_optional;
using yams::transform;
using yams::value_or;

} // namespace yams::metadata::repository
