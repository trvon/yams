---
name: yams
description: Code indexing, exact/semantic search, graph-assisted code navigation, and project memory
license: GPL-3.0
compatibility: opencode
metadata:
  tools: cli, mcp
  categories: search, indexing, memory, knowledge-graph
---

# YAMS Skill (agent.md)

## Quick Reference

```bash
# Status & Health
yams status                    # Check daemon and index status
yams daemon start              # Start background daemon
yams doctor                    # Diagnose issues

# Indexing
yams add <file>                # Index single file
yams add . -r --include "*.py" # Index directory recursively
yams watch                     # Auto-index on file changes

# Search (use grep first, search for semantic)
yams grep "pattern" --cwd .    # Code pattern search scoped to current project
yams grep -e "--flag" --cwd .  # Explicit pattern for leading '-' text
yams grep -g "*.cpp" "TODO"   # rg-style glob filtering
yams grep --minimal "TODO"     # Compact grep-style output
yams search "query"            # Semantic/hybrid search

# Hydrate/export a selected search result (supports --version N and --format raw|text|json)
yams cat --hash <hash>          # Inspect saved content on stdout
yams cat <name> --version 2     # Inspect a specific 1-based version
yams get --hash <hash> -o <path> # Export only when a file copy is needed

# Versioning, Diff & Snapshots
yams list <name> --format json           # Full version history for a logical name/path
yams diff <name>                         # Unified diff: previous -> latest version
yams diff <name> --from 1 --to 3 --stats # Unified diff / stats between explicit versions
yams diff <hashA> <hashB>                # Diff two hashes (supports 6+ char prefixes)
yams diff <snapA> <snapB> --format json  # Merkle snapshot-to-snapshot diff
yams list --snapshot-id <id>             # List files in a snapshot (--compare-to <id2> for diff)
yams list --changes --change-window 1h --compact # Recent changes in a window (--sort size|hash)

# Graph
yams graph --explore <file>    # KG-backed current-file snippets and incident edges
yams graph --name <file>       # Related documents of a file
yams graph --list-types        # List node types with counts
yams graph --relations         # List relation types with counts
yams graph --search "pattern"  # Search nodes by label
yams graph link <src> <dst> -r <rel> [--ns <ns>] [--note "..."] --json # Typed provenance edge (supports, contradicts, supersedes, implements, reviews, cites)
yams graph ingest --file g.json --json      # Upsert external nodes/edges (properties.ns)
yams graph remove --ns <ns> [--relation r] [--include-foreign-edges]  # Remove one caller namespace
# graph owns path/tree/topology inspection; retired tree is not top-level

# Agent storage & scratchpad state (Collections + CAS + TTL + Metadata + Tags)
yams list --format json --latest-per-name        # 1 live head row per key (includes full metadata object, excludes expired TTL rows)
yams list -c <collection> --latest-per-name --no-truncate              # Collection-scoped list without 21-char name truncation
yams list --show-metadata -m "status=open" -m "task=<slug>"            # Filter by metadata (AND by default; --match-any-metadata for OR)
yams list --metadata-values "intent,status,pbi"                        # Inspect unique metadata values with counts
yams add - --name "slice:auth" -c <collection> --if-not-exists --verify --ttl 15m --global --format json --metadata "owner=agent-1"
yams add - --name "board/r16" --expect-hash <prev|none> --global --sync --hash-only           # Optimistic CAS ref
yams update --hash <h> --expect-meta status=open --metadata "status=corroborated"             # Atomic state flip
yams update --name "board/r16" --latest --tags verified --remove-tags draft --format json     # Fast tag transition
```

## Agent Memory Workflow

**YAMS is the single source of truth for agent memory and work item.**

### Required Metadata (Task Tracking)

Attach metadata to every `yams add`.

- `task` - short task slug (e.g., `list-json-refresh`)
- `phase` - `start` | `checkpoint` | `complete`
- `owner` - agent or author
- `source` - `code` | `note` | `decision` | `research`

### Index Project Files

```bash
# Index specific file types
yams add . -r --include "*.ts,*.tsx,*.js"

# Index with exclusions
yams add . -r --include "*.py" --exclude "venv/**,__pycache__/**"

# Index with metadata for tracking
yams add src/ -r --metadata "task=list-json-refresh,phase=checkpoint,owner=codex,source=code"
```

### Auto-Index with Watch

```bash
yams watch                     # Start watching current directory
yams watch --interval 2000     # Custom interval (ms)
yams watch --stop              # Stop watching
```

### Verify Indexing

```bash
yams status                    # Shows indexed file count
yams list --limit 10           # Recent indexed files
```

## Search Patterns

### Decision Tree

1. **Code patterns** → `yams grep` (fast, regex/literal; use `--cwd .` for repo scoping)
2. **Semantic/concept** → `yams search` (embeddings/hybrid)
3. **Selected-file context** → `yams graph --explore` from a search/grep hit; for callers and related tests, use scoped grep or LSP
4. **Path/tree/topology inspection** → use `yams graph`, not retired top-level `tree`
5. **No results from grep** → Try `yams search`, then follow `graph_explore_hint` when present
6. **Saved memory content** → search/list discovers candidates; `yams cat --hash <hash>` hydrates the selected artifact

Search, list, and grep snippets are routing context, not the complete saved
memory. Hydrate the most relevant one to three note/decision/research/evidence
hits before using them. For code hits, prefer graph narrowing plus a targeted
local read instead of reading every result in full.

### grep (Code Search)

```bash
# Exact pattern
yams grep "function authenticate"

# Regex pattern
yams grep "async.*await.*fetch"

# With context lines
yams grep "TODO" -A 2 -B 2

# Filter by extension
yams grep "import" --ext py

# rg-style glob filter (repeatable)
yams grep -g "src/**/*.cpp" "TODO"

# Compact grep-style output (default is richer agent context)
yams grep --minimal "TODO" -g "src/**/*.cpp"

# Scope to current working directory or an explicit directory
yams grep "TODO" --cwd .
yams grep "TODO" --cwd src/daemon

# Literal text (no regex)
yams grep "user?.name" -F

# Per-file match cap: --limit is an alias for -m/--max-count, not global
# Use search/list --limit for global result caps.
yams grep "TODO" -m 5

# Pattern starts with '-': use -- or explicit -e/--regexp
yams grep -- "--tags|foo" --include="docs/**/*.md"
yams grep --regexp "--tags|foo" -g "docs/**/*.md"
```

### search (Semantic Search)

```bash
# Concept search
yams search "error handling patterns"

# Hybrid search (default)
yams search "authentication flow" --type hybrid

# Limit results
yams search "database connection" --limit 5

# Filter by file type
yams search "API endpoint" --ext ts
```

### search (Metadata-Only)

```bash
# Force metadata/FTS path for structured metadata
yams search "task=example-task" --type keyword --limit 10

# Unique task selection (avoid collisions)
yams search "task=example-task" --type keyword --limit 20
# 2) List all used task values with counts

# Tag filters (tags are stored as metadata keys: tag:<name>)
yams search "plan" --type keyword --tags plan --limit 10
yams search "tagged logic" --type keyword --tags plan --limit 20
```

## Agent Storage

### Store Research

```bash
# Index documentation
curl -s "https://docs.example.com/api" | yams add - --name "api-docs.md" \
  --metadata "task=docs-cache,phase=checkpoint,owner=codex,source=research"

# Store with metadata
yams add notes.md --metadata "task=research-auth,phase=checkpoint,owner=codex,source=research"
```

### Store Decisions

```bash
# Pipe decision record
echo "## Decision: Use JWT for auth

### Context
Need stateless authentication for microservices.

### Decision
JWT with RS256, 15min expiry, refresh tokens.

### Rationale
Stateless, scalable, industry standard.
" | yams add - --name "decision-jwt-auth.md" \
  --metadata "task=auth-decision,phase=checkpoint,owner=codex,source=decision"
```

### Retrieve Knowledge

```bash
# Discover related decisions; results emit an exact cat command.
yams search "authentication decision" --limit 10

# Hydrate a selected saved-memory artifact before relying on it.
yams cat --hash <hash-from-result>

# Export only when a filesystem copy is needed.
yams get --hash <hash-from-result> -o <path>

# Find by exact metadata.
yams list --format json --show-metadata \
  --metadata "owner=codex" --metadata "task=example-task" \
  --metadata "source=decision" --limit 10

# Metadata + tags are separate in JSON output
yams list --format json --show-metadata \
  | jq '.documents[] | {name,metadata,tags}'
```

For CLI workflows, `cat` is the inspection/hydration hop and `get -o` is the
export hop. For MCP workflows, chain `search` to `get` with
`include_content: true`, as shown below.

### Versioning, History & Unified Diff

Use `diff` instead of `cat`ting two full versions when you only need what changed:

```bash
# Inspect version history for a logical name or path
yams list "board/audit-r1" --format json

# Fetch a specific 1-based version (raw bytes, extracted text, or JSON)
yams cat "board/audit-r1" --version 2 --format raw
yams get "board/audit-r1" --version 2 -o /tmp/board-v2.md

# Unified diff between versions (defaults to previous -> latest)
yams diff "board/audit-r1"
yams diff "board/audit-r1" --from 1 --to 3 -U 3
yams diff "board/audit-r1" --from 1 --to 3 --stats
yams diff "board/audit-r1" --from 1 --to 3 --json

# Unified diff between any two hashes (6+ char prefixes supported)
yams diff <hashA> <hashB>

# Snapshot-to-snapshot Merkle diff and snapshot file inspection
yams add ./dir -r --snapshot-id snap-1 --sync
yams diff snap-1 snap-2 --format tree          # or --format flat|json, --stats, --include/--exclude, --type
yams list --snapshot-id snap-1
yams list path/to/file.cpp --snapshot-id snap-1 --compare-to snap-2

# Fast list discovery & sorting
yams list --changes --change-window 1h --compact
yams list --sort size --limit 10 --compact     # --sort name|size|hash, --reverse
```

## Multi-Agent Scratchpad State (CAS + TTL)

Keep YAMS's CAS blob store immutable for evidence while using SQLite `BEGIN IMMEDIATE` preconditions for race-free multi-agent coordination:

### 1. Atomic Slice Leases (Prevent Cold-Start Herds)
```bash
# Fails with Conflict (returning current_hash + owner) if another agent holds an unexpired lease.
# Expired leases (expires_at <= now) are atomically superseded.
printf 'owner=agent-1 slice=auth-csrf\n' | yams add - \
  --name "slice:auth-csrf" --if-not-exists --ttl 15m --global \
  --metadata "project=app,task=audit-r1,phase=start,owner=agent-1,source=note,status=open"
```
On `Conflict`, do not overwrite — immediately claim an unclaimed slice. Note: `--if-not-exists` is an alias for `--expect-hash none` and is mutually exclusive with `--expect-hash`.

### 2. Optimistic CAS Mutable Refs (Single-Page Finding Board)
```bash
# 1) Read current board head (latest live version)
HEAD=$(yams list --latest-per-name --format json --show-metadata \
  --metadata "task=audit-r1" | jq -r '.documents[] | select(.name=="board/audit-r1") | .hash')

# 2) Update atomically (use --expect-hash none when creating the first board)
printf '%s\n' "$UPDATED_BOARD" | yams add - \
  --name "board/audit-r1" --expect-hash "${HEAD:-none}" --global \
  --metadata "project=app,task=audit-r1,phase=checkpoint,owner=agent-1,source=note,status=open"
```
Every prior board version remains immutable in CAS. On `Conflict`, re-read the new head hash, merge your row, and retry.

### 3. Atomic Metadata State Transitions (Stop Pile-Ons)
```bash
# Flip a finding from open -> corroborated atomically (fails with Conflict if already flipped)
yams update --hash <finding-hash> \
  --expect-meta status=open \
  --metadata "status=corroborated" \
  --metadata "corroborators=2" \
  --metadata "corroborated_by=agent-2"

# Update tags by logical name (--latest resolves over daemon IPC) or hash
yams update --name "board/audit-r1" --latest \
  --tags verified --remove-tags draft --format json

# Peers list only open findings instead of re-probing already-confirmed ones
yams list --latest-per-name --format json --show-metadata \
  --metadata "task=audit-r1" --metadata "status=open"
```
Rule of thumb: enforce a **2-agent corroboration cap** (1 discoverer + 1 corroborator -> flip to `status=corroborated` and move on).

### 4. Ephemeral Heartbeats & Outage Notes (`--ttl` + `--latest-per-name`)
```bash
# Transient status expires automatically and never pollutes long-term lists
printf 'target=28787 state=recovering\n' | yams add - \
  --name "status:target-28787" --ttl 15m --global \
  --metadata "task=audit-r1,phase=checkpoint,owner=agent-1,source=note"

# Collapse repeated checkpoints to 1 live head row per key (expired rows auto-excluded)
yams list --latest-per-name --format json --show-metadata --metadata "task=audit-r1"
```

## Session Management

### Create Work Sessions

```bash
# Start named session
yams session start --name "feature-auth"

# List sessions
yams session ls

# Switch session
yams session use "feature-auth"

# Show current session
yams session show --json
```

### Session Scope

```bash
# Add files to session scope
yams session add --path "src/auth/**"

# Warm session cache (faster searches)
yams session warm --limit 100

# Search within session
yams search "login" --session
```

### Session Lifecycle

```bash
# Save session state
yams session save

# Load previous session
yams session load --name "feature-auth"

# Clear session cache
yams session clear

# End session
yams session close
```

## Graph Queries

Use search/grep to select a concrete file before graph exploration. Run from the
repository root: explore scopes to the current working directory, not a detected
repository root. Use `--global` only for an intentional cross-project query.

### Agent Graph Context

```bash
# Follow a selected file, not a broad concept or ambiguous basename.
yams graph --explore src/auth/login.ts --max-files 3

# Preserve the absolute result path when projects contain the same relative path.
yams graph --explore /path/to/repo/src/auth/login.ts --max-files 3 --json
```

- Search/grep may emit `graph_explore_hint`. Verify that its target names the
  selected file; a display-relative path is not proof of project identity.
  Hints for files outside the current directory include `--global`; execute
  these only when intentionally following that cross-project result.
- Explore resolves existing KG labels/aliases, then hydrates bounded spans from
  current local files. It does not automatically select neighboring files from
  relationships or provide a complete definition/caller/test analysis.
- Whole-file path/document versions share one hydration context per local path.
  Distinct segments and explicit spans retain their identities; relationships
  from contributing file nodes remain subject to the relationship budget.
  Candidate lookup is bounded, not an exhaustive inventory of matching nodes.
- Inspect `warnings`, file modes, and `truncated`. `--max-files` limits snippet
  files; entry labels and relationship metadata also contribute to output size.
  A snippet is not a full-file read or an indexed snapshot.
- An existing file can have no matching KG node. Empty output does not establish
  that the file, symbol, or caller is absent. Use a targeted local read/grep.
- Unreadable local source cannot be hydrated by explore. Use `yams cat --hash`
  when an indexed snapshot is needed, and keep snapshot versus working-tree
  provenance explicit. Do not repair or reindex just to make a lookup succeed.

### Raw Graph Structure

```bash
# List available node types and relation types
yams graph --list-types
yams graph --relations

# Search nodes by label pattern (wildcards: * any chars, ? single char)
yams graph --search "*Controller*"
yams graph --search "auth*"
yams graph --search "handle?Request"

# List document nodes whose paths are under the current directory
yams graph --list-type document --scope-cwd --limit 50
```

### File Relationships

Automatic code-symbol extraction was removed in v0.20. Symbolic node/edge types
can still exist in custom-ingested graphs or surviving records; their presence
does not prove current automatic extraction or up-to-date references. For callers
or blast radius, use `yams grep "<symbol>" --cwd .` and verify with local reads/LSP.

```bash
# Related documents (semantic neighbours, versions, renames) by path or hash.
# A relative --name resolves against the current directory; --limit caps the list.
yams graph --name src/auth/login.ts --depth 2 --limit 20 --json
yams graph <hash> --json

# Raw nodes and edges of the same document; DOT output needs this form
yams graph --node-key doc:<hash> --depth 1 --limit 50 --format dot > graph.dot
```

Common relations: `contains`, `has_version`, `semantic_neighbor`, plus extracted entity relations.

### Topology Navigation

```bash
# Find subsystem clusters and their medoid/bridge/core files
yams graph --topology-snapshots
yams graph --topology-clusters
yams graph --cluster <cluster-id>
```

Use topology when entering an unfamiliar subsystem. Start with medoids for representative files, bridges for cross-subsystem coupling, and core files for local implementation detail.

## MCP Integration

YAMS exposes tools via Model Context Protocol for programmatic access.

### Start MCP Server

```bash
yams serve                     # Start MCP server (quiet mode)
yams serve --verbose           # With logging
```

### Available MCP Tools (Code Mode)

The MCP server exposes a small composite tool surface.

| Tool | Purpose |
|------|---------|
| `query` | Read-only pipeline: `search`, `grep`, `list`, `get`, `file_history`, `diff`, `list_collections`, `list_snapshots`, `graph`, `suggest_context`, `semantic_dedupe`, `status`, `stats`, `doctor`, `download_jobs`, `describe` |
| `execute` | Write batch: `add` (supports `expect_hash` / `if_not_exists` CAS), `update`, `delete`, `restore`, `download`, `graph_ingest`, `graph_remove` |
| `session` | Session lifecycle: `start`, `stop`, `pin`, `unpin`, `watch` (extensions enabled) |
| `mcp.echo` | Echo utility |

Notes:

- `query` and `execute` accept arrays (`steps` / `operations`) and run them in order.
- Each `query.steps[i]` result is available to later steps via `$prev` (e.g., `$prev.results[0].hash`).
- Use `describe` to discover the live parameter schema for any operation (derived directly from the tool registry).
- `get` supports `version` (1-based) and `use_session`/`session`; `list` supports `sort_by`, `sort_order`, `changes`, `change_window`, `since`, `metadata_filters`, and type/extension filters; `diff` supports hash pairs (`hash_a`, `hash_b`) and document versions (`name`, `from_version`, `to_version`, `max_bytes`, `context_lines`).

Example (pipeline: search -> get):

```json
{
  "name": "query",
  "arguments": {
    "steps": [
      {"op": "search", "params": {"query": "auth middleware", "limit": 1}},
      {"op": "get", "params": {"hash": "$prev.results[0].hash", "include_content": true}}
    ]
  }
}
```

### MCP Configuration

```json
{
  "mcpServers": {
    "yams": {
      "command": "yams",
      "args": ["serve"]
    }
  }
}
```

### MCP Environment Toggles

| Variable | Effect |
|----------|--------|
| `YAMS_DISABLE_EXTENSIONS=1` | Disable YAMS extensions (removes `session`, disables some methods like `logging/setLevel`) |
| `YAMS_DAEMON_SOCKET=/path.sock` | Override daemon socket path used by MCP server |

## Troubleshooting

```bash
# Check daemon status
yams daemon status -d

# View daemon logs
yams daemon log -n 50

# Full diagnostic
yams doctor

# Repair index
yams doctor repair --all

# Fix embedding dimensions (stops daemon safely when recreating vectors.db)
yams doctor --fix-config-dims
yams doctor --recreate-vectors --stop-daemon
```

## Environment Variables

| Variable | Purpose |
|----------|---------|
| `YAMS_DATA_DIR` | Storage directory |
| `YAMS_DAEMON_SOCKET` | Daemon socket path override |
| `YAMS_LOG_LEVEL` | Logging verbosity |
| `YAMS_SESSION_CURRENT` | Default session |
