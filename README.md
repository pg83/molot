# molot

Distributed executor for IX build graphs, dispatched through [gorn](https://github.com/pg83/gorn).

IX emits a full build graph — nodes with `in_dir`, `out_dir`, commands, pool — and passes it to a local executor (`assemble`). **molot** dispatches each node as a separate gorn task. The worker's `molot exec` downloads inputs through `molot store`, runs the commands inside a mount namespace, and uploads the output directory through `molot store` as a zstd-compressed tarball.

Node uid becomes the gorn task GUID, so S3 objects are content-addressed by build input hash. Re-dispatching an already-built node is an instant no-op (gorn's built-in `HEAD result.json` idempotency check).

## Usage

```sh
export GORN_API=http://gorn-control:7878
export S3_BUCKET=ix-artifacts
export S3_ENDPOINT=http://minio:9000
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export MOLOT_STORE_ENDPOINT=http://127.0.0.1:8064
export IX_PACKAGE_CACHE=http://127.0.0.1:8064

# Produce a graph from IX, pipe into molot:
cd path/to/ix && IX_DUMP_GRAPH=1 IX_FLAGS='stalix=' ./ix build lib/c | molot

# Continue independent branches after failures (default is fail-fast):
cd path/to/ix && IX_DUMP_GRAPH=1 IX_FLAGS='stalix=' ./ix build set/ci | IX_KEEP_GOING=yes molot
```

Molot exits with status 2 as soon as the first direct node failure is
reported. Already-running remote gorn tasks may finish and populate the
content-addressed cache, but Molot stops waiting for the rest of the graph.
Set `IX_KEEP_GOING=yes` to keep traversing independent branches and report all
failures plus nodes broken by failed dependencies.

If a dependency download returns HTTP 404 or the build command is missing
or invalid, `molot exec` exits with status 1. Gorn completes the task.
Transport errors, store failures and transient process creation errors
such as resource exhaustion retain status 100 for infrastructure retries.

Set `MOLOT_DUMP=1` to print the task JSON sent to Gorn.

## Internal artifact store

```sh
S3_BUCKET=molot S3_ENDPOINT=http://minio:9000 \
  AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  molot store --listen 127.0.0.1:8064 \
    --index-bucket molot --index-key complete --index-ttl "$INDEX_REFRESH_INTERVAL"
```

The listen address and the index bucket/key/refresh interval must be supplied
explicitly. `--listen` repeats: one process serves every given address (e.g.
loopback for workers and the mesh address for clients in another network
namespace); the same holds for `molot cache`. `MOLOT_STORE_INDEX_BUCKET` and `MOLOT_STORE_INDEX_KEY` can supply
the corresponding flags. They have no defaults.

Store serves the same read API as cache:

- `POST /v1/resolve`: JSON UID list in, available UID list out.
- `POST /v2/resolve`: the same request, a UID-to-MD5 object out. The value is
  empty when an object has no usable single-part ETag.
- `GET /v1/blob/<uid>`: the raw archive.

Store resolve is authoritative: it checks the loaded `complete` index and a
local positive cache, then HEAD-checks every unknown UID in MinIO. Only actual
404s count as absent. Positive results are cached in memory; loading a new
index clears the entire positive cache. Negative results are not cached.
Both resolve versions enqueue the complete requested UID list for the same
MinIO `queue/` statistics writer used by cache, including missing UIDs.

GET streams the archive from S3, independently of the index.

`PUT /v1/blob/<uid>` reads the request body into memory and writes it to S3
using a seekable reader so S3 retries can replay it. Success is `204`, after
S3 confirms the write.

The graph executor uses authoritative resolve at startup, then trusts its
answer and successful worker completion. It performs no per-node S3 HEADs.
If every resolve endpoint fails, it aborts rather than treating all UIDs as
missing. Configure `MOLOT_RESOLVE` / `IX_PACKAGE_CACHE` with **store** endpoints.
`MOLOT_STORE_ENDPOINT` / `--store-endpoint` explicitly sets the worker's store
URL and is forwarded to Gorn tasks. Workers use HTTP GET/PUT for artifacts;
S3 remains in use for the coordinator's run metadata and Gorn's task results.

## External package cache

Serve the external package cache:

```sh
S3_BUCKET=molot S3_ENDPOINT=http://minio:9000 \
  AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
  molot cache --listen 0.0.0.0:8054
```

`POST /v1/resolve` accepts a JSON list of node uids and returns the
sub-list present in `s3://cix/complete`. Both resolve versions use only that
index, fetched as one object and cached in memory for 30 seconds.

`GET /v1/blob/<uid>` serves only UIDs in the index: an unlisted UID returns
`404`, while an indexed UID is streamed from
`s3://$S3_BUCKET/molot/<uid>/result.zstd`.

Every resolve request's uid list is also queued to a single writer
goroutine which flushes whatever has accumulated as a jsonline chunk to
`s3://$S3_BUCKET/queue/<unix-ts>-<host>-<rand>` (one JSON-encoded uid
per line). `molot stats` — meant to run periodically as a singleton job
— folds all chunks into `s3://$S3_BUCKET/stats`, a JSON dict of
`uid -> last-use unix timestamp`, then deletes the consumed chunks.
Lab's complete job uses these statistics for retention and rebuilds the index.

## Environment

| Variable | Required | Purpose |
|---|---|---|
| `GORN_API` | yes | URL of `gorn control` (`--api` for each `gorn ignite`) |
| `S3_BUCKET` | yes (coordinator/services) | S3 bucket for run metadata and artifacts |
| `S3_ENDPOINT` | yes (coordinator/services) | S3 endpoint URL |
| `AWS_ACCESS_KEY_ID` | yes (coordinator/services) | S3 access key |
| `AWS_SECRET_ACCESS_KEY` | yes (coordinator/services) | S3 secret key |
| `AWS_REGION` | no | default `us-east-1` |
| `MOLOT_GORN` | no | path to `gorn` binary; default `gorn` |
| `MOLOT_DUMP` | no | if set, prints each node's wrap script to stderr before dispatching |
| `MOLOT_QUIET` | no | if set, don't stream per-node `gorn ignite` stdout/stderr; only dump them if a node fails |
| `MOLOT_RESOLVE` | yes (executor) | Authoritative `molot store` endpoints. Falls back to `IX_PACKAGE_CACHE` when unset. Same list via `--resolve`. |
| `MOLOT_STORE_ENDPOINT` | yes (executor/worker) | Explicit HTTP(S) store URL as seen from workers; no default. Same setting via `--store-endpoint` on the coordinator. |
| `IX_KEEP_GOING` | no | exact value `yes` continues independent graph branches after failures; anything else is fail-fast |

## Graph format

Same JSON as `ix/pkgs/bin/assemble/as.go` consumes:

```jsonc
{
  "nodes": [
    {
      "uid": "…",                          // content hash; used as gorn GUID
      "in_dir":  ["/ix/store/<uid>-…"],    // dependency store paths
      "out_dir": ["/ix/store/<uid>-…"],    // exactly one
      "cmd": [
        { "args": ["/path/to/prog", …], "stdin": "…", "env": { "PATH": "…", "out": "…" } }
      ],
      "pool": "threads|network|misc|slot|full"
    }
  ],
  "targets": ["/ix/store/<uid>-…/touch"],
  "pools": { "threads": N, "network": 16, "misc": 4, "slot": 4, "full": 1 }
}
```

`pools` is currently ignored — gorn's endpoint serialization is the only throttle.

## Worker requirements

Designed for stalix endpoints. The kernel must permit unprivileged user
and network namespaces and overlayfs with `userxattr` (Linux 5.11+).
Gorn uses `/bin/unshare` before Molot mounts the store overlay. For each
offline command Molot creates fresh user and network namespaces directly
and maps the worker's effective UID and GID to 0. Bare command names use
the graph's `PATH` when supplied. For absolute interpreter paths such as
`#!/bin/sh`, Molot redirects the realm's links into the package being
rebuilt to a private bind mount of its installed tools. The output
directory still starts empty.

The graph **must** be generated with `IX_FLAGS='stalix='` so IX omits the `confine`/`tmpfs` wrapping around build cmds. Nested user namespaces (molot's outer ns + confine's inner ns) hit EACCES when overlayfs whiteouts are created from the inner ns; stripping the wrap at graph-gen time sidesteps that. molot itself mounts tmpfs on `/ix/build` inside its ns so `${tmp}` paths still resolve.

Workers access artifacts through the explicitly configured store endpoint.

## See also

- [`CLAUDE.md`](CLAUDE.md) — rules and invariants for working in this repo
- [gorn](https://github.com/pg83/gorn) — the queue/dispatch layer
- [ix](https://github.com/stal-ix/ix) — the source of build graphs
