# hakocluster

In-process dispatcher over N `hakodb` instances sharing identical data
(kept so by `socket_sync`): **reads fan out** across replicas,
**writes route** to a single designated writer. Manual failover moves
the writer (`promote` returns an epoch; re-promote is idempotent, and
the fence stays the read-only flags). There is no automatic failover:
promotion is always operator-driven.

Scope: cluster, mesh, and replica only. Multidb routing and non-Hako
engines are out of scope — named databases hold Hako clusters, and
other engines are reached through their own drivers, never as members.

Non-unix builds stay green: peering compiles out, so N > 1 fails closed
and N = 1 works as a degenerate single-node cluster.

```sh
# adds the current compatible published release
cargo add hakocluster
```

## Operations and health

`instance_count()` reports the member count and `writer_index()` identifies
the current writer. `read_counts()` exposes reads served per member, useful
for checking fan-out distribution. `peer_count()` reports live socket
peerings: check it after open instead of assuming that a successful open
means the mesh is fully connected.

The lag guard is **explicit-call-only**. Call `refresh_health()` periodically
from the deployer's own tick; without a caller it never ejects a lagging
replica. The returned rows contain `index`, `lag_versions`, and `healthy`.
The writer is always healthy. Replicas past `max_replica_lag_versions` are
ejected from fan-out and re-admitted at half that lag (hysteresis). When the
cluster is hosted through hakobackend, its server drives this tick for its
cluster databases and also refreshes health on demand.

`promote(index)` changes the writer and returns the new epoch. Serialize
concurrent promote calls at the caller: writer and epoch updates are separate
atomics in the library. The epoch only orders promotions inside this process;
it is not persisted or transmitted and **is not a fencing token**. The actual
fence is the read-only state applied to non-writers. Promote is
operator-driven, never automatic.

## Multidatabase: named clusters in one process

`Databases` holds N named clusters behind exact-name lookup — no
default database (a silent default would route writes somewhere the
operator did not choose). Each database meshes under
`sock_root/{name}` (the mesh boundary); bad/duplicate/empty
declarations, or any per-db open failure, refuse the whole registry.

```rust
let dbs = Databases::open(vec![
    DbSpec { name: "billing".into(), paths: vec!["/data/b1".into()], config: ClusterConfig::default() },
    DbSpec { name: "analytics".into(), paths: vec!["/data/a1".into(), "/data/a2".into()], config: ClusterConfig::default() },
], "/run/hc".into())?;
let billing = dbs.get("billing").expect("unknown name");
```

C ABI: `hk_databases_open(config_json)` (`{"sock_root":"…","databases":[{"name","paths","config"}]}`),
`hk_db_get` (fresh `HK_Cluster` handle over the same cluster),
`hk_databases_names`, `hk_databases_close`. Members are Hako data
dirs only.

## Sync tailer: one box to other boxes

A cluster can derive one extra (+1) member whose only extra job is
bridging outward, so serving members never touch cross-box latency.
The tailer meshes locally like every member but never serves fan-out
reads, is never promotable, and stays read-only.

Cargo features (opt-in, default build stays socket-only):

```toml
[dependencies]
hakocluster = { git = "https://github.com/hakodb/hakocluster", features = ["tailer-mesh"] }  # join a LAN mesh room
# hakocluster = { git = "https://github.com/hakodb/hakocluster", features = ["tailer-cloud"] } # join a hub, or host this box's room
```

```rust
let mut cfg = ClusterConfig::default();
cfg.tailer_mesh = Some(TailerMesh { name: "box-a".into(), room_key: "…".into(), port: 17891 });
// or: cfg.tailer_cloud = Some(TailerCloud { client_id, auth_token, mode: TailerCloudMode::Client { room_name, room_key, server_url } });
// or server mode: TailerCloudMode::Server { room_name, room_key, bind_addr }
let cluster = Cluster::open_with_config(&["/data/a", "/data/b"], cfg)?;
```

Rules, all fail-closed at open: mesh and cloud are exclusive; knobs
without their cargo feature refuse; any tailer off-unix refuses. C ABI
takes the same shape as JSON (`tailer_mesh` / `tailer_cloud` objects
in the open config; malformed shapes fail parse).

## Non-Rust consumers (go, pascal, ...)

The C ABI (`src/ffi.rs`, header `target/<profile>/hakocluster.h`,
cbindgen-generated every build) speaks JSON across the
boundary — docs and queries cross as UTF-8 strings, never as structs.
Binaries per tag live on the [releases page](../../releases): windows
`.dll`, linux `.so` per glibc family, macos `.dylib`, each bundled with
the header and `tests/ffi_smoke.c` (the consumer contract — build and
run it against your download first).

```go
// cgo sketch (see ffi_smoke.c for the full contract)
/*
#cgo LDFLAGS: -lhakocluster
#include "hakocluster.h"
*/
import "C"

// h := C.hk_cluster_open(C.CString(`["/data/a","/data/b"]`), C.CString("/run/hc"))
// js := C.hk_cluster_get(h, cc("b"), cc("k1")); defer C.hk_cluster_string_free(js)
```

```pascal
{ fpc sketch }
function hk_cluster_open(paths_json, sock_dir: PChar): Pointer; cdecl; external 'hakocluster';
procedure hk_cluster_string_free(p: PChar); cdecl; external 'hakocluster';
// h := hk_cluster_open('["/data/a","/data/b"]', '/run/hc');
```

N > 1 needs a unix host (socket peering); elsewhere open refuses N > 1
and N = 1 works as a single-node cluster. `stagger:"c"`
(ManualRotation) additionally requires `"durability":"manual"`.

### The query grammar (the server's contract)

`hk_cluster_query` takes the **server's** query JSON, key for key — a
query written for the server's HTTP API works here unchanged:

```json
{
  "collection": "b",
  "filters": [{"field": "g", "op": "eq", "value": "g1"}],
  "or_groups": [[{"field": "v", "op": ">", "value": 1}]],
  "not_groups": [[{"field": "v", "op": "eq", "value": 2}]],
  "not_or_groups": [[{"field": "v", "op": "eq", "value": 3}]],
  "elem_match": [{"field": "tags", "filters": [{"field": "", "op": "eq", "value": "x"}]}],
  "fields": ["g"],
  "order_by": [{"field": "g", "direction": "asc"}],
  "limit": 20,
  "offset": 0,
  "start_after": "g1",
  "end_before": "g9"
}
```

| key | meaning |
|---|---|
| `collection` | the collection (required) |
| `filters` | the filters — `{field, op, value}` |
| `where` | the legacy single filter (the same shape) |
| `or_groups` / `not_groups` / `not_or_groups` | the filter groups |
| `elem_match` | the elemMatch clauses |
| `fields` | the projection |
| `order_by` | `[{field, direction}]` (`asc`/`desc`, default `asc`) |
| `limit` / `offset` | the paging |
| `start_at` / `start_after` / `end_at` / `end_before` | the cursor bounds |

The operators are the server's set: `==`/`eq`, `!=`/`ne`, `>`, `<`, `>=`,
`<=`, `array-contains`, `array-contains-any`, `in`, `match`,
`match-prefix`, `contains`, `starts-with`, `not-in`, `array-all-eq`,
`between`, `is-null`, `is-not-null`, `exists`, `like`, `ends-with`,
`array-contains-all`, `array-all`.

**A key the grammar does not implement is refused by name** — loud, never
a silently wrong answer:

```c
hk_cluster_query(h, "{\"collection\":\"c\",\"select\":[\"v\"]}");  // -> null
hk_cluster_last_error(h);  // -> "unsupported query key 'select'"
```

The camelCase aliases the server accepts (`orderBy`, `startAt`, …) work
too, and the result is the server's shape:
`[{"id":"…","doc":{…}},…]`.

## API guidance: query and write paths

Consumers should not have to guess which execution or write entry point to use. The core exposes one canonical executor plus advisory-deprecated wrappers and several materialization lanes with different costs.

### Execution lanes

| Lane | Returns | Use when |
|---|---|---|
| canonical executor (`hk_query_execute_ex` / SDK default) | JSON documents for an application | ordinary API calls |
| JSON egress (`hk_query_execute_json`) | JSON from pinned bytes, no owned document | wire/egress output |
| handles (`hk_query_execute_to_handles`) | borrowed document handles | engine throughput, caller reads selected fields |
| raw (`hk_query_execute_raw`) | pinned storage bytes | index-satisfied scans, zero decode |
| aggregation / explain | aggregate values or plan report | tuning and aggregate-only queries |

Do not compare a JSON-document lane with an engine-only lane and call it the same benchmark. Mark lanes without an equivalent in another engine as not applicable.

### In this repository

- canonical executor and append-only ABI contract
- batch writes and sync feature flags
- index readiness and quiescence for consumers

### Further reading

- Core decision table: https://github.com/hakodb/hakodb/blob/main/docs/ffi-query-lanes.md
- Manual C ABI chapter: https://hakodb.github.io/manual/sdk-c-abi.html
