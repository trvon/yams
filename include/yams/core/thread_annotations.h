// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#pragma once

#include <version>

/**
 * @file thread_annotations.h
 * @brief State which mutex protects what, so Clang rejects access without the lock.
 *
 * The macros expand only for Clang with libc++, whose std::mutex carries the annotations the
 * analysis needs; with libstdc++ and MSVC they are empty. The macOS builds enforce them. Before
 * version 21, libc++ annotates std::mutex only when _LIBCPP_ENABLE_THREAD_SAFETY_ANNOTATIONS is
 * defined; meson.build defines it.
 *
 * The analysis follows std::lock_guard and std::scoped_lock. It does not follow std::unique_lock
 * or std::shared_lock: a guarded member read under one of those is reported as unlocked, so
 * annotate a member only when its users take lock_guard or scoped_lock.
 */
#if defined(__clang__) && defined(_LIBCPP_VERSION) &&                                              \
    (_LIBCPP_VERSION >= 210000 || defined(_LIBCPP_ENABLE_THREAD_SAFETY_ANNOTATIONS))
#define YAMS_THREAD_ANNOTATION(x) __attribute__((x))
#else
#define YAMS_THREAD_ANNOTATION(x)
#endif

/// The member may be used only while holding `mutex`.
#define YAMS_GUARDED_BY(mutex) YAMS_THREAD_ANNOTATION(guarded_by(mutex))
/// Callers must already hold `mutex`.
#define YAMS_REQUIRES(mutex) YAMS_THREAD_ANNOTATION(requires_capability(mutex))
/// Callers must not hold `mutex`: the function takes it.
#define YAMS_EXCLUDES(mutex) YAMS_THREAD_ANNOTATION(locks_excluded(mutex))
/// Skip the analysis for one function. Say why at the use.
#define YAMS_NO_THREAD_SAFETY_ANALYSIS YAMS_THREAD_ANNOTATION(no_thread_safety_analysis)
