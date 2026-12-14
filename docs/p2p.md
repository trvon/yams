# P2P corpus sync

YAMS reconciles a corpus between daemons over TCP with TLS 1.3 mutual identity.
Direct transport is the default mode and needs no shared filesystem, object store,
VPN, or relay.

## Configure each daemon

Add `[memory_sync]` to each daemon's `config.toml`:

```toml
[memory_sync]
enabled = true
corpus_scope = "shared"
transport = "direct"
listen = "0.0.0.0:9721"
node_id = "123e4567-e89b-42d3-a456-426614174000"
corpus_id = "team-memory"
corpus_epoch = 1
mode = "persistent"
allow_first_contact = false
writer_auth_required = true
writer_auth_manifest = "/absolute/path/to/writers.json"
```

Requirements:

- Use a distinct, persistent UUID for `node_id` on each daemon; keep the node ID
  and data directory across restarts.
- Use the same `corpus_id` and positive `corpus_epoch` on intended peers.
- Direct transport requires a writer-authentication manifest containing the local
  Ed25519 private key and every trusted writer public key for that corpus epoch.
- Manifest and public-key files must be regular files owned by the daemon user
  without group/other write bits (protected owner-only write DACL on Windows).
- When `identity_key` is omitted, direct transport reuses the manifest's local
  private key for TLS identity; otherwise an owner-only key is created or loaded.

Generate keys and a node ID:

```bash
uuidgen | tr '[:upper:]' '[:lower:]'
openssl genpkey -algorithm ED25519 -out writer-private.pem
openssl pkey -in writer-private.pem -pubout -out writer-public.pem
chmod 600 writer-private.pem
chmod go-w writer-public.pem
```

Manifest format (`writers.json`, relative key paths resolve from the manifest directory):

```json
{
  "schema_version": 1,
  "corpus_id": "team-memory",
  "corpus_epoch": 1,
  "local_key": {
    "writer_id": "123e4567-e89b-42d3-a456-426614174000",
    "key_id": "node-a-v1",
    "private_key_path": "writer-private.pem"
  },
  "trusted_writers": [
    {
      "writer_id": "123e4567-e89b-42d3-a456-426614174000",
      "key_id": "node-a-v1",
      "public_key_path": "writer-public.pem"
    },
    {
      "writer_id": "223e4567-e89b-42d3-a456-426614174000",
      "key_id": "node-b-v1",
      "public_key_path": "peer-writer-public.pem"
    }
  ]
}
```

### Upgrade from unsigned direct history

Startup fails closed if `data_dir/p2p/op-store` lacks `authenticated-store-v1.json`.
Preserve the old store for audit, distribute new writer manifests, increment
`corpus_epoch`, move the old `op-store` out of `data_dir`, and bootstrap a fresh
authenticated store. Do not copy or locally re-sign old envelopes.

The trust-schema upgrade also clears legacy `pinned_by_operator` bits. Re-run
`yams p2p enroll` or `yams p2p pair` for each verified peer.

## Pair or enroll peers

Unknown inbound peers are rejected by default before any delta exchange.

### Signed pairing URI / QR (recommended)

On the inviting node, print a signed pairing URI and terminal QR code:

```bash
yams p2p pair --host 192.0.2.10 --port 9721 --role writer --ttl 1800
```

Options: `--ring <name>`, `--role writer|reader`, `--ttl 60..86400`, `--mailbox <url>`,
`--no-qr`, `--json`.

On the joining node, enroll and connect using that URI:

```bash
yams p2p pair "yams://..."
```

Pass `-y` / `--yes` to skip interactive confirmation.

### Manual enrollment

Exchange `node_id` and `spki_pin` out of band, enroll on both nodes, then connect:

```bash
yams p2p identity --json
yams p2p enroll <peer-node-id> <peer-sha256-spki-pin>
yams p2p connect "host.example:9721?pin=<peer-sha256-spki-pin>&remember=true"
```

Pass `remember=false` for a one-shot sync. Manage peers and sync state:

```bash
yams p2p peers --json
yams p2p disconnect <peer-node-id>   # stop automatic reconnect
yams p2p forget <peer-node-id>       # remove pinned identity for key rotation
yams p2p pause                       # pause memory sync in config.toml
yams p2p resume                      # resume memory sync in config.toml
```

Setting `allow_first_contact = true` restores legacy TOFU with a startup warning;
TOFU pins never authorize cold bootstrap until promoted with `yams p2p enroll`.

## Protocol v4 guarantees and limits

- Full mesh: with three nodes, connect every pair. A node sends only its own
  incremental operations and does not relay a third node's deltas.
- Exact version match: v3 and v4 do not interoperate; upgrade enrolled peers together.
- Bounded authenticated windows: each handshake freezes a per-writer commitment
  and exchanges one bounded window. History forks, gaps, forged frontiers, or
  invalid signatures durably quarantine that writer until `corpus_epoch` is replaced.
- Cold bootstrap: a durably empty enrolled node receives a witness-signed winner
  snapshot at the handshake frontier, promoted via a durable journal. Same-session
  TOFU, non-empty targets, and quarantined sources fail closed.
- Durable deletes: local deletes write a persistent outbox intent before publishing
  signed tombstones; outbox entries clear only after tombstone durability.
- Bounded pools and deadlines: pre-auth TLS handshakes and authenticated sessions
  use separate bounded pools, and each connection has one absolute I/O deadline.
- Topology backfill: documents publish first, then embeddings, then knowledge-graph
  nodes/edges on a repeating sweep. A node never re-applies its own topology.

## Status and verification

```bash
yams daemon status -d
yams p2p status --json
```

`yams p2p status` reports local telemetry, not global convergence:

| Field | Meaning |
|---|---|
| `apply_cycles` / `apply_failed_cycles` | Inbound apply cycles and stage hard failures (separate from `failed_cycles`) |
| `deferred`, `deferred_<stage>` | Records waiting on missing prerequisites (retried each cycle; logged after 10m) |
| `publish_skipped_cycles` / `publish_failed_cycles` | Outbound publishes preempted by delete outbox or failed |
| `inbound_sessions` / `outbound_sessions` | Accepted and initiated peer sessions (with failure counts and last reason) |
| `quarantined_writers` | Writers durably quarantined for contradicting authenticated commitments |

Verify end-to-end replication after adding a unique file on each node:

```bash
yams add ./unique-note.txt
yams search "unique phrase"
yams grep -F "unique phrase" --no-live
yams list --format json
yams cat <sha256>
yams get <sha256> --extract -o ./retrieved.txt
```

## Optional shared-store S3/R2 transport

`shared-store` exchanges deltas through an S3-compatible bucket instead of direct
TCP. Backend ACLs are the trust boundary; use a dedicated bucket/prefix.

```toml
[memory_sync]
enabled = true
corpus_scope = "shared"
transport = "shared-store"
backend = "s3"
path = "s3://my-memory-bucket/yams-memory"
node_id = "123e4567-e89b-42d3-a456-426614174000"
corpus_id = "team-memory"
corpus_epoch = 1
mode = "persistent"

[storage.s3]
url = "s3://my-memory-bucket/yams-memory"
endpoint = "<account-id>.r2.cloudflarestorage.com"
region = "auto"
use_path_style = false
fallback_policy = "strict"
```

Supply credentials via environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
optional `AWS_SESSION_TOKEN`). For local MinIO, set `endpoint = "http://host:port"`
and `use_path_style = true`.

Validate locally with MinIO or a disposable R2 bucket:

```bash
python3 tests/benchmarks/xplan/runner.py run p2p_memory_sync_local --arm s3-persistent
```

```bash
BUCKET="yams-memory-smoke-$(date +%Y%m%d%H%M%S)"
wrangler r2 bucket create "$BUCKET"
S3_TEST_BUCKET="$BUCKET" S3_TEST_ENDPOINT="<account-id>.r2.cloudflarestorage.com" \
  S3_TEST_USE_PATH_STYLE=0 AWS_REGION="auto" scripts/dev/run_s3_plugin_smoke.sh build/debug
wrangler r2 bucket delete "$BUCKET"
```

## Fuzz direct protocol controls

Direct-P2P fuzzers run production parsers and handlers over `FrameSource`
(`src/daemon/p2p/p2p_frame_source.h`):

| Target | Surface | Oracle |
|---|---|---|
| `p2p_json` | Control-frame JSON | Nesting bound and round-trip |
| `p2p_connstr` | Connection strings, SPKI pins | Idempotent normalization; changed key never re-pinned |
| `p2p_protocol` | Single handshake frames | Parser coverage |
| `p2p_handshake` | Hello/window/history validators and acceptor | Bound TLS peer and trust check |
| `p2p_delta` | Delta/bootstrap frames under fuzzed limits | Parser coverage |
| `p2p_delta_stream` | Batch, session, and cold-bootstrap receive | Counts and wire bytes stay within budget |
| `p2p_inbound` | Inbound session through registry update | Completed session pins TLS peer |
| `topology_codec` | Persisted topology snapshots | Lossless binary round-trip |

Run locally with Clang libFuzzer or AFL++:

```bash
CC=clang CXX=clang++ meson setup build/fuzz -Dbuild-fuzzers=true -Dbuild-tests=false
meson compile -C build/fuzz
tools/fuzzing/generate_corpus.sh
tools/fuzzing/fuzz.sh local p2p_handshake -max_total_time=120
# AFL++:
tools/fuzzing/fuzz.sh build && AFL_FUZZ_SECONDS=60 tools/fuzzing/fuzz.sh fuzz p2p_protocol
```

`.forgejo/workflows/fuzz-smoke.yml` runs every target for 60s on Forgejo (not GitHub
runners). Remaining fuzz gaps: TLS itself, initiator handshake/delta paths, and
authenticated writer sequences.

## Troubleshooting

```bash
yams daemon status -d
yams p2p status --json
yams p2p peers --json
yams daemon log
```

Common rejection causes: corpus or epoch mismatch, duplicate `node_id`, unexpected
SPKI pin, unreachable listen address, or S3 credentials scoped to the wrong bucket.
