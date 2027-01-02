#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
#
# Run TLC on every TLA+ model configuration in formal/tla and compare the
# outcome with the expected one. Fails on any unexpected result.
#
# Usage: scripts/formal/check-tla.sh [--exclude <config-name> ...] [config-name ...]
#   config-name  e.g. DaemonReadiness_new (default: all listed below)
#   --exclude    skip the given config-name (repeatable)
#
# Environment:
#   TLA_TOOLS_JAR   use this tla2tools.jar instead of the cached download
#   TLA_CACHE_DIR   download cache (default: ${XDG_CACHE_HOME:-$HOME/.cache}/yams/tla)
#   JAVA            java binary (default: java on PATH)
#   TLC_WORKERS     TLC -workers value (default: auto)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TLA_DIR="$REPO_ROOT/formal/tla"

TLA_VERSION="1.7.4"
TLA_URL="https://github.com/tlaplus/tlaplus/releases/download/v${TLA_VERSION}/tla2tools.jar"
TLA_SHA256="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"

JAVA="${JAVA:-java}"
TLC_WORKERS="${TLC_WORKERS:-auto}"

# config name, expected outcome: pass | invariant:<Name> | property | deadlock
CHECKS="
DaemonReadiness_new pass
DaemonReadiness_daemonfix pass
DaemonReadiness_clientfix pass
DaemonReadiness_old invariant:GetNeverNotFound
DaemonReadiness_witness invariant:NoAddEarly
DaemonReadiness_ipclate invariant:GetNeverNotFound
ClientIoReset_new_wp pass
ClientIoReset_new_rp pass
ClientIoReset_new_wp_load pass
ClientIoReset_new_rp_load pass
ClientIoReset_lockfirst_wp_load pass
ClientIoReset_lockfirst_rp_load property
ClientIoReset_old_wp deadlock
ClientIoReset_old_rp deadlock
MailboxBridgeSync_new pass
MailboxBridgeSync_noecho invariant:NoEchoUpload
MailboxBridgeSync_noheadfallback property
TrustRevocationRing_new pass
TrustRevocationRing_nonmonotonic invariant:RevocationMonotonic
TrustRevocationRing_untrustedflags invariant:NoUnauthorizedWrite
TrustRevocationRing_noreadergate invariant:NoReaderOnPersonal
StorageGcReplace_new pass
StorageGcReplace_nonatomicreplace invariant:NoBlockResurrection
StorageGcReplace_nostalegen invariant:NoStaleTxCommit
StorageGcReplace_uncheckedsidecar invariant:NoStaleWalReplay
GovernorShutdownDrain_new pass
GovernorShutdownDrain_nostopdrain invariant:NoWorkAfterStopReturns
GovernorShutdownDrain_noyield invariant:NoBatchUnderCriticalPressure
MobileSyncPairing_new pass
MobileSyncPairing_nosascheck invariant:NoUnconfirmedConfirm
MobileSyncPairing_noexpirycheck invariant:NoExpiredJoin
SearchEnginePipeline_new pass
SearchEnginePipeline_nofiltercheck invariant:NoFilteredDocReturned
SearchEnginePipeline_nofallback invariant:DegradedStillReturns
SearchEnginePipeline_rerankinject invariant:NoFilteredDocReturned
PostIngestPipeline_new pass
PostIngestPipeline_tornroute invariant:NoTornRouteRead
PostIngestPipeline_lostwake property
PostIngestPipeline_nogovernor invariant:NoDispatchUnderCritical
PostIngestPipeline_nostopdrain invariant:NoWorkAfterStopReturns
SqliteWriteLane_new pass
SqliteWriteLane_nocascheck invariant:CasLinearizability
SqliteWriteLane_partialcommit invariant:BatchAtomicity
SqliteWriteLane_nostopdrain invariant:NoActiveWorkAfterStop
RepairPipeline_new pass
RepairPipeline_nogate invariant:GateMutex
RepairPipeline_nopressure invariant:NoMaintenanceUnderPressure
RepairPipeline_nostopdrain invariant:NoWorkAfterStopReturns
EmbeddingPipeline_new pass
EmbeddingPipeline_nocap invariant:BoundedInFlight
EmbeddingPipeline_nogovernor invariant:NoDispatchUnderCritical
EmbeddingPipeline_nostopdrain invariant:NoWorkAfterShutdownReturns
IpcSessionLifecycle_new pass
IpcSessionLifecycle_noleasecleanup invariant:ContextMatchesInflight
IpcSessionLifecycle_nocloseguard invariant:NoWriteAfterClose
IpcSessionLifecycle_nocancelabort invariant:NoEmitAfterAbort
AsioConnectionLifecycle_new pass
AsioConnectionLifecycle_no_stream_refcount invariant:StreamTimeoutPreserved
AsioConnectionLifecycle_no_readloop_guard invariant:NoReadLoopFutureRace
StorageDurability_wal_pack pass
StorageDurability_tick_barrier pass
StorageDurability_naive_writeback invariant:NoSilentLossOfAcked
StorageDurability_gc_no_yamsdb invariant:NoSilentLossOfAcked
P2pSessionProtocol_new pass
P2pSessionProtocol_notofudefer invariant:NoTofuBeforePrefixVerified
P2pSessionProtocol_querytofu invariant:NoQueryForUnpinnedOrQuarantined
P2pSessionProtocol_nobootstrapgate invariant:NoBootstrapWithoutOperatorAndZero
P2pSessionProtocol_nohistorycheck invariant:NoApplyOnForkedHistory
McpSessionDispatch_new pass
McpSessionDispatch_nodoubleguard invariant:AtMostOneResponse
McpSessionDispatch_notimercancel invariant:NoLeakedTimer
McpSessionDispatch_tlsprogress invariant:NoProgressCrossTalk
McpSessionDispatch_nostopdrain invariant:NoWorkAfterStopReturns
SqliteConnectionPool_new pass
SqliteConnectionPool_noreserve invariant:CapacityBound
SqliteConnectionPool_nostalecheck invariant:NoStalePublished
SqliteConnectionPool_nomaintjoin invariant:NoWorkAfterShutdownReturns
SqliteConnectionPool_nocacheguard invariant:NoReturnToClosedCache
RefCountGcStore_new pass
RefCountGcStore_noreverify invariant:NoDanglingPublishedManifest
RefCountGcStore_nofreshreverify invariant:NoDanglingPublishedManifest
RefCountGcStore_splitremove invariant:NoDanglingPublishedManifest
RefCountGcStore_nogclock invariant:NoLiveBlockEvictedByGc
RefCountGcStore_nosanitize invariant:NoUnsanitizedMetadata
RefCountGcStore_nodrain invariant:WriterDrainComplete
MemorySyncRecovery_new pass
MemorySyncRecovery_notampercheck invariant:NoUnverifiedControlArtifact
MemorySyncRecovery_nomemohash invariant:NoTamperedSweepWinner
MemorySyncRecovery_notrustgate invariant:NoRevokedOrReaderWriteAccepted
MemorySyncRecovery_nocancelguard invariant:NoConflictingCommittedState
CliClientPoolOwnership_new pass
CliClientPoolOwnership_norcstate invariant:NoUseAfterFreeOnPoolReplace
CliClientPoolOwnership_nousecheck invariant:NoPruneWhileInUse
CliClientPoolOwnership_nodoubleclear invariant:NoDoubleReleaseOrNegativeBusy
CliClientPoolOwnership_idlepoll invariant:NoIdleBusySpin
VectorIndexLinearizability_new pass
VectorIndexLinearizability_noreadcheck invariant:NoStalePqResult
VectorIndexLinearizability_nodirtyclear invariant:ReadyDirtyDisjoint
VectorIndexLinearizability_nounlockfinalize invariant:NoUseAfterFreeFinalize
VectorIndexLinearizability_nostructcheck invariant:NoAppendAfterStructuralMutation
IpcProtoCodec_new pass
IpcProtoCodec_norollback invariant:NoPartialBufferOnEncodeError
IpcProtoCodec_nosanitize invariant:NoInvalidUtf8OnWire
IpcProtoCodec_nosizecheck invariant:NoOversizePayloadAccepted
IpcProtoCodec_badtable invariant:DecodeMatchesEncodedVariant
TopologyCodecSafety_new pass
TopologyCodecSafety_nocountcheck invariant:NoCountOverflowAlloc
TopologyCodecSafety_nostringbounds invariant:NoOobStringRef
TopologyCodecSafety_noratiocheck invariant:NoDecompressBomb
TopologyCodecSafety_nob64check invariant:NoInvalidBase64Accepted
McpToolRegistry_new pass
McpToolRegistry_nodupcheck invariant:NoDuplicateDescriptor
McpToolRegistry_noemptyguard invariant:NoEmptyHandlerAfterReRegister
McpToolRegistry_nounknownerr invariant:UnknownToolReturnsError
McpToolRegistry_nocacheinval invariant:CacheConsistency
TuneAdvisorEnvSnapshot_new pass
TuneAdvisorEnvSnapshot_nostateorder invariant:NoUninitializedRead
TuneAdvisorEnvSnapshot_nostaleempty invariant:NoStaleEmptyFlag
TuneAdvisorEnvSnapshot_noatomicref invariant:NoUseAfterFreeRead
TuneAdvisorEnvSnapshot_norefreshmono invariant:MonotonicRefreshGeneration
ConfigSnapshotAtomicity_new pass
ConfigSnapshotAtomicity_noatomicwrite invariant:AtomicVisibility
ConfigSnapshotAtomicity_nopoststat invariant:NoStatReadCacheSkew
ConfigSnapshotAtomicity_noinvalidate invariant:NoStaleCacheAfterWrite
ConfigSnapshotAtomicity_crashpartial invariant:CrashSafeDisk
DaemonMetricsSnapshot_new pass
DaemonMetricsSnapshot_neg_torn_read invariant:NoTornSnapshot
DaemonMetricsSnapshot_neg_lifetime_regression invariant:LifetimeMonotonic
DaemonMetricsSnapshot_neg_stale_retry invariant:RetryAfterMatchesStale
DaemonMetricsSnapshot_neg_dangling_drain invariant:NoDanglingOffStrand
RepairGovernedScan_new pass
RepairGovernedScan_neg_multi_host_gate invariant:HostGateOncePerRun
RepairGovernedScan_neg_work_unadmitted invariant:AdmittedBeforeWork
RepairGovernedScan_neg_silent_halt invariant:HaltImpliesFailure
RepairGovernedScan_neg_unflushed_exit invariant:FlushConservation
P2pWatermarkRepair_new pass
P2pWatermarkRepair_neg_rollback_bypass invariant:NoRollbackBypass
P2pWatermarkRepair_neg_auto_advance invariant:NoUnauthenticatedEpochAdvance
P2pWatermarkRepair_neg_manifest_skew invariant:EpochTripleAligned
P2pWatermarkRepair_neg_no_archive invariant:RetiredEpochsArchived
P2pWatermarkRepair_neg_unsurfaced invariant:DivergenceSurfacedToRepair
P2pSelfRehydration_new pass
P2pSelfRehydration_allowfirstcontact invariant:NoFirstContactRollback
P2pSelfRehydration_skipprefixcheck invariant:NoForkRehydration
P2pSelfRehydration_skipsigcheck invariant:NoForgedSelfOps
P2pSelfRehydration_selfquarantine invariant:NeverSelfQuarantine
"

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

resolve_jar() {
  if [ -n "${TLA_TOOLS_JAR:-}" ]; then
    JAR="$TLA_TOOLS_JAR"
  else
    local cache="${TLA_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/yams/tla}"
    JAR="$cache/tla2tools-$TLA_VERSION.jar"
    if [ ! -f "$JAR" ]; then
      mkdir -p "$cache"
      echo "downloading tla2tools.jar $TLA_VERSION" >&2
      curl -fsSL -o "$JAR.part" "$TLA_URL"
      mv "$JAR.part" "$JAR"
    fi
  fi
  local got
  got="$(sha256_of "$JAR")"
  if [ "$got" != "$TLA_SHA256" ]; then
    echo "error: $JAR: sha256 $got, expected $TLA_SHA256" >&2
    exit 2
  fi
}

# Classify TLC output: pass | invariant:<Name> | property | deadlock | error
classify() {
  local log="$1" inv
  inv="$(sed -n 's/^Error: Invariant \([A-Za-z0-9_]*\) is violated.*/\1/p' "$log" | head -1)"
  if [ -n "$inv" ]; then
    echo "invariant:$inv"
  elif grep -q '^Error: Temporal properties were violated' "$log"; then
    echo "property"
  elif grep -q '^Error: Deadlock reached' "$log"; then
    echo "deadlock"
  elif grep -q '^Model checking completed. No error has been found' "$log"; then
    echo "pass"
  else
    echo "error"
  fi
}

run_one() {
  local cfg="$1" expected="$2" module log meta got stats
  module="${cfg%%_*}"
  log="$WORK/$cfg.log"
  meta="$WORK/$cfg.states"
  (cd "$TLA_DIR" && "$JAVA" -XX:+UseParallelGC -cp "$JAR" tlc2.TLC \
     -workers "$TLC_WORKERS" -metadir "$meta" -config "$cfg.cfg" "$module.tla") \
     >"$log" 2>&1 || true
  rm -rf "$meta"
  got="$(classify "$log")"
  stats="$(sed -n \
    -e 's/^\([0-9]*\) states generated, \([0-9]*\) distinct states found.*/\1 generated, \2 distinct,/p' \
    -e 's/^The depth of the complete state graph search is \([0-9]*\).*/depth \1,/p' \
    -e 's/^Finished in \([^ ]*\( [^ ]*s\)\{0,1\}\) at.*/\1/p' "$log" | tr '\n' ' ')"
  if [ "$got" = "$expected" ]; then
    printf 'ok    %-32s %-28s %s\n' "$cfg" "$got" "$stats"
  else
    printf 'FAIL  %-32s got %s, expected %s (log: %s)\n' "$cfg" "$got" "$expected" "$log"
    FAILED=$((FAILED + 1))
  fi
}

main() {
  if ! command -v "$JAVA" >/dev/null 2>&1; then
    echo "error: java not found (set JAVA)" >&2
    exit 2
  fi
  local -a wants=()
  local -a excludes=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --exclude)
        if [ "$#" -lt 2 ]; then
          echo "error: --exclude requires a config name" >&2
          exit 2
        fi
        excludes+=("$2")
        shift 2
        ;;
      --exclude=*)
        excludes+=("${1#--exclude=}")
        shift
        ;;
      --)
        shift
        while [ "$#" -gt 0 ]; do
          wants+=("$1")
          shift
        done
        ;;
      -*)
        echo "error: unknown option: $1" >&2
        exit 2
        ;;
      *)
        wants+=("$1")
        shift
        ;;
    esac
  done

  resolve_jar
  WORK="$(mktemp -d "${TMPDIR:-/tmp}/yams-tlc.XXXXXX")"
  FAILED=0
  local name expected item found skip
  while read -r name expected; do
    [ -n "$name" ] || continue
    if [ "${#wants[@]}" -gt 0 ]; then
      found=0
      for item in "${wants[@]}"; do
        [ "$item" = "$name" ] && found=1
      done
      [ "$found" -eq 1 ] || continue
    fi
    if [ "${#excludes[@]}" -gt 0 ]; then
      skip=0
      for item in "${excludes[@]}"; do
        [ "$item" = "$name" ] && skip=1
      done
      [ "$skip" -eq 0 ] || continue
    fi
    run_one "$name" "$expected"
  done <<EOF
$CHECKS
EOF
  if [ "$FAILED" -gt 0 ]; then
    echo "$FAILED check(s) failed; logs in $WORK" >&2
    exit 1
  fi
  rm -rf "$WORK"
}

main "$@"
