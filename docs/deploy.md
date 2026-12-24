# Deploying sandboxd

sandboxd is a single static binary per node. It drives VM lifecycle through
the cocoon CLI and needs a template image with silkd baked in.

## Prerequisites

- Linux with KVM (`/dev/kvm`)
- [cocoon](https://github.com/cocoonstack/cocoon) **v0.6.9 or newer** installed
  and working (`cocoon vm run` boots a Cloud Hypervisor VM). sandboxd logs a
  warning at startup when the detected cocoon is below v0.6.9 (a master build
  is judged by the newest tag it reports, and a version that is not a plain
  `vX.Y.Z` is assumed current); changing volumes on a running claim needs v0.7.2,
  a pool's `reader` needs v0.7.3, `POST /v1/sandboxes/{id}/balloon` needs
  the `cocoon vm balloon` of v0.7.9, `POST /v1/sandboxes/{id}/resize` needs
  the `cocoon vm resize` of v0.8.1, a [Windows template](#windows-templates)
  needs the `cocoon vm run --windows` of v0.8.3, and a claim's
  [`cpu_weight`](sandboxd-api.md#put-v1sandboxesidcpu-weight) needs the
  `cocoon vm cgroup` of v0.8.5
- A silkd-baked template image, e.g. `ghcr.io/cocoonstack/sandbox/rt:24.04`
  (pull via cocoon, or `cocoon image import` a tar). The image carries the boot
  artifact (`/boot/vmlinuz-sandbox`, `/boot/initrd.img-sandbox`), so the host
  needs neither file. A `template` is cocoon's image ref verbatim: after
  `cocoon image pull ghcr.io/cocoonstack/sandbox/rt:24.04` it is that whole
  ref. The short `rt:24.04` in later examples names an image imported with
  `cocoon image import rt:24.04`

Prebuilt static linux/amd64 and linux/arm64 binaries (`sandboxd`,
`sandboxd.dbg`, `sandbox-mcp`, `silkd`, with `checksums.txt`) and the windows/amd64
`silkd.exe` ship with every
[GitHub release](https://github.com/cocoonstack/sandbox/releases); the boot
artifact and the `base`/`rt`/`python`/`python-rt`/`node`/`node-rt` images are
multi-arch manifests (`browser`, `android`, `e2b-rt` and `e2b-ci` remain
amd64-only). Build from source with `make sandboxd` (produces
`dist/sandboxd`); either way `sandboxd -version` reports what you are running.

`base` is layered, for builds. `rt` is `base` squashed to one layer and is the
default template in the examples; `python-rt` and `node-rt` are the squashed
flavors.

## Upgrading

Roll the guest images with the daemon: a guest image from another release can
read a different lane file. The note below names the release it starts from;
it does not apply to a release you already run.

From v0.1.31, the `balloon` config block is gone: a config that still has it
fails to load, so the node does not start and a reload fails. Remove the block
on every node before the roll. Claims that v0.1.30 inflated stay inflated,
both running idle claims and idle-hibernated ones, whose snapshots carry the
target. To deflate the running ones, remove the block on v0.1.30 with a config
[reload](#reloading-the-config), not a restart: the next sweep then deflates
them. Then roll. After the roll, restore every claim whose balloon target is
still above its default; `cocoon vm inspect` reports both as `balloon.target`
and `balloon.default`. That covers claims that were hibernated when the block
came off, which keep the inflated target when they wake, and running claims
the reload did not deflate, such as one moved onto a v0.1.30 node without the
block. Send each [`POST /v1/sandboxes/{id}/balloon`](sandboxd-api.md#post-v1sandboxesidballoon)
with its `default` as `target`, waking a hibernated one first. That call now needs a
`target` body: an empty `POST`, which v0.1.30 answered 202, answers 400.

## Configuration

sandboxd reads one JSON file (`-config`, default
`/etc/sandboxd/config.json`):

```json
{
  "listen": ":7777",
  "data_dir": "/var/lib/sandboxd",
  "cocoon_bin": "cocoon",
  "restore_mode": "mmap",
  "no_direct_io": true,
  "advertise_addr": "10.0.0.5:7777",
  "bridges": ["br0"],
  "volumes": [
    {"name": "imagenet", "path": "/srv/datasets/imagenet.img"},
    {"name": "weights-llama", "path": "/srv/datasets/llama.img", "directio": "on"},
    {"name": "acme-corpus", "path": "/srv/datasets/acme.img", "tenants": ["acme"]}
  ],
  "api_token": "…",
  "mesh": {
    "node_id": "node-a",
    "bind": "10.0.0.5:7946",
    "join": ["10.0.0.5:7946", "10.0.0.6:7946"],
    "cluster_key": "MDEyMzQ1Njc4OWFiY2RlZg=="
  },
  "pools": [
    {"template": "ghcr.io/cocoonstack/sandbox/rt:24.04", "net": "none",   "size": "small", "warm": 4},
    {"template": "ghcr.io/cocoonstack/sandbox/rt:24.04", "net": "egress", "size": "small", "warm": 2}
  ]
}
```

As written the `egress` pool's guests reach nothing: on a bridge lane the NIC
is locked default-deny and the proxy door is bound only for a claim that has a
policy. Give the pool an [`egress`](egress.md) block before expecting traffic;
a tenant's claim of it needs an `egress_class` on the tenant as well and gets
the intersection of the two.

| field | default | meaning |
|---|---|---|
| `listen` | `:7777` | control- and data-plane HTTP listener |
| `data_dir` | `/var/lib/sandboxd` | golden snapshot exports, the claims journal, the usage/audit journals (`usage.jsonl`, `audit.jsonl`, each rotated at 1 GiB with one `.1` backup), and `checkpoints/` by default |
| `cocoon_bin` | `cocoon` | cocoon CLI binary |
| `restore_mode` | unset | clone and wake-restore memory mode: `copy`, `ondemand`, or `mmap`; use `mmap` for dense pools |
| `no_direct_io` | false | use buffered writable disks for Cloud Hypervisor cold boots and clones; recommended for dense ephemeral pools to avoid direct-I/O CoW journal contention |
| `sync_claims` | false | fsync `claims.json` and its directory on every commit (claim, release, renew, hibernate, wake, fork, archive, reap), about 0.3 ms each on NVMe; without it a host power loss can leave an empty journal, which fails the next start's reconcile until the file is removed, after which hibernate snapshots are reaped as orphans and archive checkpoints stay stranded. Off by default; turn it on when running claims must come back from a power loss (see `vmm_restart`). It does not cover `usage.jsonl`, whose last lines a power loss can still drop |
| `cocoond_socket` | unset | `cocoon daemon`'s read-only API socket (by default `<cocoon run_dir>/cocoond.sock`); set, the node detects VMM exits from its event stream and polls only as a 60 s backstop. See [dead VMMs](#dead-vmms-and-host-restarts) |
| `vmm_restart` | `cold` | what the node does with a running claim whose VMM exited outside a transition (a VMM crash, or a host restart that took it): `cold` cold-boots the claim's own VM from its disk under the same sandbox id and token (guest memory, processes, and the instance-metadata document are lost), `none` keeps the claim listed as `failed` for the caller to release or wake. Egress-lane and volume claims, a VM record gone from cocoon, and a VMM that exits more than 3 times in 10 minutes are marked `failed` under either value. See [dead VMMs](#dead-vmms-and-host-restarts) |
| `no_balloon` | false | boot pool and template VMs without the virtio-balloon (cocoon otherwise returns 25% of guest memory to the host); clones inherit it from the golden. A guest that thrashes before deflate-on-OOM fires — a 16G build tier running a large typecheck — needs its whole memory |
| `no_rx_splice` | false | copy bytes bound for a guest's unix socket (egress downloads, silkd relay uploads such as file writes) through a pooled 256 KiB user-space buffer instead of kernel `splice`. Set it on GCE nodes whose gVNIC runs the DQO-QPL queue format (`dmesg` prints `Driver is running with DQO QPL queue format`, e.g. n4): there the kernel refuses to splice received pages into a guest's unix socket (`skb_splice_from_iter` returns `EIO`) and the transfer is cut short. Costs about 0.2–0.45 CPU cores per GiB/s into guests, and every open egress tunnel and silkd relay holds its 256 KiB buffer until it closes: a claim with both of its doors full of busy tunnels holds 512 × 256 KiB, 128 MiB, and the node has no total cap on these buffers; throughput and latency are unchanged. Restart only |
| `advertise_addr` | = `listen` | internal HTTP host:port for peer traffic and preview forwarding; also used by clients when `client_advertise` is unset. Must be routable when `listen` is a wildcard; a node with `mesh` set refuses to load while it names an unspecified host |
| `client_advertise` | unset | client-facing HTTP(S) origin for this node, e.g. `https://node-a.sandbox.example.com`; published in owner, redirect, and peer responses. No path, query, fragment, or userinfo |
| `bridges` / `networks` | unset | egress-lane attachment: a list of host bridge devices, or a list of CNI conflist names. Mutually exclusive; with neither set the node serves only the no-network lane. A Linux bridge holds at most 1024 ports (kernel `BR_MAX_PORTS`), so an N-entry list raises the node's egress ceiling to N×1024 — VMs spread over the list by a stable hash of the VM name, so size it with headroom (the spread is statistical, not exact). `bridges` keeps the raw TAP-on-bridge attachment (taps in the root netns, no per-VM network namespace or CNI plugin execution); `networks` runs the CNI chain per VM. [Guarded egress](egress.md) on the egress lane (an egress-lane pool policy or any `egress_classes` entry) needs `bridges` and rejects a CNI network at load; none-lane pool policies ride the proxy on either |
| `windows_templates` | unset | templates whose cocoon image boots a Windows guest: `["win:11"]`. Restart only, and part of the [cluster digest](cluster.md#cluster-invariant-config). See [Windows templates](#windows-templates) |
| `volumes` | unset | node-local catalog of operator-managed dataset images: `[ {"name":"imagenet","path":"/srv/datasets/imagenet.img","directio":"off","tenants":["acme"]}, {"name":"scratch-db","path":"/srv/datasets/scratch.img","writable":true} ]`. Names match `^[a-z][a-z0-9_-]{0,19}$` and cannot start with `cocoon-`; paths are absolute; `directio` is `on`, `off`, or `auto` and defaults to `off` for both read-only and writable entries. `tenants` is an optional [access list](sandboxd-api.md#volume-access-lists); a listed name the tenant set does not hold grants nothing and logs a warning at boot (the [tenant API](sandboxd-api.md#tenants-v1tenants) may add it later). `writable` (default `false`) lets a claim request `mode: "rw"` on that entry — see [Dataset volumes](#dataset-volumes). The catalog is intentionally not part of the cluster digest |
| `volume_roots` | unset | absolute directories that bound [runtime registration](sandboxd-api.md#put-v1volumesname): the registered path, once cleaned, must equal a root or sit under one, or the PUT returns 400. The check is lexical: `..` is resolved but symlinks are not followed, so a symlink under a root can point outside it. Static `volumes` entries are not checked. A saved registration outside the roots prevents startup. Unregister it before narrowing the roots, or widen the roots to include it. Keep `data_dir` outside every root. Unset or an empty list accepts any absolute path |
| `secrets` | unset | credentials the egress proxy injects by name: `[{"name": "gh", "header": "Authorization", "value_env": "GH_TOKEN"}]`. A pool or egress-class rule references the name (on a claim where both apply, only the pool rule's secret is injected); the value comes from the claim's `guest: false` env, then the node's environment, never this file. Without `value_env` the secret's name is the env to read, and only claims supply it. See [egress](egress.md#claim-env-and-secrets). Prefer a claim's own `guest: false` entry over `value_env`: a node value is shared by every claim of the cell, long-lived, and stored in the node's environment file |
| `host_env_memory_only` | `false` | keep claims' `guest: false` env values in memory only: `claims.json` and the [archive and replica rows](#shared-archive-registry) store such an entry without its value and mark it `missing`, and a hibernating claim drops its values. A missing entry injects nothing and blocks the node's value for its secret until the control plane sends it again with `PATCH` ([claim env](sandboxd-api.md#getputpatch-v1sandboxesidenv)). A live move carries the values to its target. Turn it on on every node of the cell, and only when the control plane sends missing entries again. The first start with it on rewrites `claims.json` without the values; an archive row written before keeps its values until the row is next written. Restart only |
| `egress_internal_allow` | unset | CIDR prefixes re-admitted through the egress proxy's SSRF guard, node-wide (every pool and tenant); `prefix:port,port` scopes an entry to those ports, a bare prefix admits every port. Prefer the port form. Prefixes, not a permit-private switch — the guest bridges are themselves ULA/RFC1918. See [egress](egress.md) |
| `egress_upstream` | unset | per-claim upstream proxies: `{"claim_env": "EGRESS_UPSTREAM", "allow": ["res.example.com", "10.1.0.0/16"]}`. A claim's `guest: false` entry under `claim_env` (`http://` or `socks5://`, optional `user:pass@`, or `direct`) routes its egress through that upstream, which must be on `allow` (host names, IPs, CIDR prefixes). See [upstream proxies](egress.md#upstream-proxies) |
| `egress_conn_rate` | unset | caps the new upstream connections each claim's proxy opens: `{"per_second": 30, "burst": 600}`, a token bucket per claim; a reused keep-alive connection and a connection to an internal IP address (the SSRF guard decides those) cost nothing, while a host name costs a token even when it resolves to one `egress_internal_allow` re-admits. A connection past it gets 429 (SOCKS5: not allowed) and an audit `decision` of `rate_limited`. A claim's bucket starts full at its first connection, and again when a reload changes `per_second` or `burst`. Unset leaves the rate unlimited |
| `egress_usage_bytes` | `false` | append an `egress_bytes` usage event with the payload bytes of every allowed egress tunnel or request when it ends, and with the IP bytes of every allowed flow of the [advanced network mode](advanced-network.md); one extra usage-journal write per connection or flow, plus one per interval with `egress_usage_interval_seconds` |
| `egress_usage_events` | `false` | append an `egress` usage event for every decision of the egress proxy (`allow`, `deny` and `rate_limited`), with the host as `ref`, the injected secret names in `secret`, and the `upstream`; one usage-journal write per decision. The event does not name its decision, so an allow and a deny to one host can be indistinguishable; only the audit journal's `egress` record carries `decision`. Off, the usage journal holds no `egress` event: an allowed connection's host, upstream and bytes are on its `egress_bytes` events (with `egress_usage_bytes`), and every decision is on the audit journal (with `audit_log`). A tun flow never writes one. Reloadable: applies to the next decision of every claim |
| `egress_usage_interval_seconds` | 0 | with `egress_usage_bytes`, also append an `egress_bytes` event at this interval for each allowed tunnel, request or tun flow that lasts longer, with the bytes since its previous event, so the events of one connection sum to the single event 0 writes ([details](egress.md#byte-usage)); tun flows are checked every 10 s. Set without `egress_usage_bytes`, or negative, the config does not load. Applies to claims armed after a reload |
| `tun` | absent | turns on the [advanced network mode](advanced-network.md#configuration): the overlay subnet, the VXLAN socket, the exits and per-claim limits |
| `egress_ca` | unset | [HTTPS-interception](egress.md#https-interception) PKI: `root_cert` (the cell's root baked into intercepted guests; may bundle old+new roots during rotation) plus this node's `intermediate_cert`/`intermediate_key` from `sandboxd ca issue-intermediate`. Required when any pool rule sets `intercept` |
| `api_token` | unset | the root credential: when set, guards the node-level endpoints (Bearer) with full access, including release-by-id cleanup. Unset, every node-level endpoint answers any caller with root authority, so set it on every node a client other than root can reach. Per-sandbox tokens guard ordinary sandbox-scoped calls. Shared within a [cell](cluster.md#cells); restart only |
| `api_token_next` | unset | a second root credential for a [rolling rotation](#rotating-api_token-and-operator_token): the node accepts it exactly as it accepts `api_token`, and the audit `caller` stays `root`. Peer calls still send `api_token`. Needs `api_token`; must differ from `api_token`, `operator_token` and `operator_token_next`; a tenant token must differ from it (the tenant file is checked at boot, every tenant write is checked). Not part of the cluster digest; restart only |
| `operator_token` | unset | a second node credential for a public control plane: root's authority on the claim lifecycle (claim without `volumes`, list, read by id, stats per claim and for the node, release, hibernate, wake, renew, balloon, resize, env, port relay, exec, owner and adoption), the tenant API, `GET /v1/info` and `GET /v1/peers`, and `403` everywhere else, including a claim that names `volumes` or `cpu_weight`. It reaches every claim's data: it reads any claim's token by id (recorded as op `token` with `audit_log` on) and execs in any claim. Through the tenant API it holds every tenant's authority: it can mint or re-key any tenant and act as it, including volume claims that tenant may make and fork, checkpoint and preview with a claim token. It holds no node or cluster configuration power: it cannot change pools, config, drain, cordon, moves, volumes, tun, egress limits, CPU weights or instance metadata, or read usage, metrics or checkpoint blobs. Needs `api_token` and must differ from it; a tenant token must differ from it (the tenant file is checked at boot, every tenant write is checked). Shared within a cell like `api_token`, and covered by the cluster digest when set and `mesh.cluster_key` is set; restart only |
| `operator_token_next` | unset | a second operator credential for a [rolling rotation](#rotating-api_token-and-operator_token): the node accepts it exactly as it accepts `operator_token`, on the same routes, and the audit `caller` stays `operator`. Needs `operator_token`; must differ from `api_token`, `api_token_next` and `operator_token`; a tenant token must differ from it (the tenant file is checked at boot, every tenant write is checked). Not part of the cluster digest; restart only |
| `meta_store` | unset | `{"kind": "pg", "dsn_env": "SANDBOXD_PG_DSN"}`: keep the tenant set in the [cell's](cluster.md#cells) PostgreSQL database instead of each node's `tenants.json` (see [shared tenant database](#shared-tenant-database)). `dsn_env` names the node env holding the connection string. An optional `cell` also keeps the API-applied pool set there, one per cell, instead of in each node's `pools.json` (see [shared pool set](#shared-pool-set)); without it pool targets stay per node. An optional `usage: true` also lands this node's usage journal in one shared table and serves [`GET /v1/usage`](sandboxd-api.md#get-v1usage) from it (see [shared usage table](#shared-usage-table)). An optional `usage_retention_hours` (needs `usage`; unset keeps every row) makes the node delete its own rows of that table older than that many hours, once an hour (see [retention](#shared-usage-table)). Needs `api_token`. Restart only |
| `max_fork_count` | 16 | children a single `fork` may create; each is a full-RAM VM, so this bounds one request's memory blast radius to the node's capacity |
| `refill_concurrency` | 0 (auto) | concurrent VM provisioning budget, shared by warm-pool refills, fork clones, and the reap/hibernate/reconcile engine batches; the batches never take the last quarter of it (at least one slot), so a mass expiry or idle sweep cannot stop refills. 0 sizes it from the node: `NumCPU*2/3` clamped to [4, 256] — a 384-core node gets 256; small nodes keep a floor of 4 |
| `release_delay_seconds` | 0 | seconds a released VM waits in the removal queue before `cocoon vm rm`. The claim is dropped and journaled and its egress listener closed at release; the VM removal, the volume hold release and the egress tap unlock run on the first reap tick (5 s) after the delay, on the `refill_concurrency` budget like every other batch teardown, so a burst of releases does not compete with the claims still running. Until then the VM holds its memory and its volume reservations without counting as a claim. 0 removes inline |
| `preview_listen` | (off) | address for a preview HTTP server that serves guest ports under signed URLs; needs `preview_secret` |
| `preview_secret` | — | HMAC secret signing preview tokens, shared within a [cell](cluster.md#cells). Restart only |
| `preview_advertise` | = `preview_listen` | the browser-facing preview base URL, minted into every preview URL, so it must name a routable host (a wildcard `preview_listen` needs it set explicitly); nodes behind one TLS proxy may share it, while signed tokens route internally through each owner's `advertise_addr` |
| `checkpoint_dir` | `<data_dir>/checkpoints` | where checkpoints and promoted templates live. Point it at a shared FUSE mount (JuiceFS over object storage, NFS) and every node sharing the mount can branch every checkpoint — records are generation-addressed with `meta.json` as the atomic commit pointer, so no cross-node locking is required of the filesystem. A re-publish retains its superseded export generation for at least ~1h and until a following hourly sweep so an in-flight clone that resolved the old metadata can finish; budget the current generation plus every generation retained across that grace-and-sweep window. An explicit delete can make a concurrent clone fail visibly. One contract on any shared root (mount or bucket): a template key has a single writer — promotes go to the sandbox's owner node, and operators must not race promotes of one name from different nodes (checkpoint ids are node-generated and never collide). Abandoned staging (`*.tmp`) is removed only once it is older than an hour, at startup and on the hourly generation sweep, so a publish in flight on another node of a shared root survives; the `meta.json` commit pointer is fsynced with its directory |
| `checkpoint_store` | dir | checkpoint, archive and replica wake image, and promoted-template backend (all live in one store root, id-namespaced ck_/ar_/tp_; listing checkpoints reads only the ck_ records): `{"kind": "s3", "s3": {"bucket": "…", "prefix": "ck/", "endpoint": "…", "region": "…", "force_path_style": true}}` stores checkpoints in object storage (any node claims any checkpoint, no shared mount needed). Credentials come from the standard AWS chain (env/IAM role), never this file. Holes and all-zero chunks are never uploaded, and a fetch recreates the file at its full size and writes only the present chunks, so a mostly-empty disk costs its data, not its size, on the wire and on the fetching node. Consecutive captures of one claim upload only the chunks that changed (the first capture after a wake uploads everything again when no other live record of that claim remains, because the wake deletes the record it restored from). sandboxd never deletes a chunk or a manifest from the bucket; [Reclaiming S3 storage](#reclaiming-s3-storage) has the key layout and the operator's job. A publish or fetch is aborted after 30 minutes. Each publish in flight holds up to (`upload_concurrency` + `publish_concurrency`) × 16 MiB of chunk buffers, 192 MiB at the defaults ([S3 transfer concurrency](#s3-transfer-concurrency)), and sandboxd does not cap concurrent checkpoints or promotes, so the layer above it limits how many a tenant starts. Do not put an expiry lifecycle rule on the prefix: it would delete chunks a live record still names. Budget storage for every generation and chunk until your reclaim runs. When caching a new generation, each node prunes other cached generations of that record unused for at least an hour. The periodic generation sweep drops a node's cache of a record once the record is gone from the bucket and the cache is unused for at least an hour. Absent = the dir backend at `checkpoint_dir` |
| `checkpoint_ttl_hours` | 0 (keep forever) | ages out checkpoints older than this; the sweep runs hourly and at startup. Explicit deletes never wait for it. Must be nonzero and match fleet-wide when `checkpoint_peer_heal` is on ([why](cluster.md#delete-is-eventual-not-a-fleet-wide-revocation)) |
| `checkpoint_peer_heal` | false | on a cluster, lets a node pull a checkpoint it lacks from a peer — found via a live probe, not gossip — rather than failing the branch; see [placement lifecycle](cluster.md#checkpoints-on-a-cluster). Three requirements, all enforced at config load: a nonempty `api_token` (the blob transfer between peers authenticates with it; without one the raw record stream would be open), `mesh.cluster_key` set (the pull presents the fleet `api_token` to an address learned from the peer probe, so the gossip layer carrying that address must itself be authenticated), and `checkpoint_ttl_hours` nonzero. A shared checkpoint store (`checkpoint_store` kind `s3`) ignores this setting — every node already resolves every checkpoint directly, so there is nothing to heal |
| `warm_max` (pool entry) | 0 (static) | turns on the demand-adaptive watermark for that pool: the warm target rises from `warm` toward `warm_max` while claims arrive faster than the measured provision lead covers, and decays back over ~a minute of silence. The pool follows the target down: warm VMs above it are destroyed once the count has stayed above it for a full decay period, so a burst does not leave the pool parked at its high-water mark |
| `warmup` (pool entry) | unset | argv run in the golden VM after readiness and before its snapshot, so the files it touches are page-cache-resident in every clone, and again in every clone before it joins the warm pool, so those pages are already faulted into the restored VM when the first command runs — e.g. `["node", "-e", "0"]` on a Node flavor. It runs under the engine's 2-minute command timeout in silkd's base environment (`PATH`, `TERM`, and the guest image's proxy variables wherever nothing routes directly — the none lane and the locked bridge egress lane — with the proxy not yet serving, since a door pre-bound at refill only starts serving at claim); a non-zero exit or a timeout fails the golden build, so the pool stays unfilled until the config is fixed. Config-owned like `egress`: `PUT /v1/pools` rejects it, and a golden built with a different warmup is rebuilt. The build then waits up to 30 s for the guest's systemd to finish starting, because a snapshot taken during boot makes every clone run the queued jobs before silkd answers. |
| `capture_trim` (pool entry) | `false` | Trim the guest's copy-on-write disk before a promote or checkpoint of this pool's sandboxes (and of the clones of a template promoted from it), so the record carries only live data: blocks a build deleted — a `COPY` step's archive, a `RUN` step's caches — are no longer captured. sandboxd mounts the disk init resolved from `cocoon.cow` a second time at `/run/sandboxd-trim` through silkd as root, runs `fstrim` and unmounts, under the capture's transition lock (about 15 ms on a warm clone). A failed trim is logged and the capture proceeds, larger. A hibernated or archived sandbox is captured untrimmed. Config-owned like `egress`: `PUT /v1/pools` rejects it |
| `reader` (pool entry) | `false` | Serve read-only file calls on this pool's hibernated or archived claims from a warm VM of the same pool instead of waking them; needs `warm` of at least 1 and a cocoon whose `vm disk attach` takes `--from-snapshot` and `--from-dir`. See [Reading sleeping claims](#reading-sleeping-claims-without-waking-them). Config-owned like `capture_trim`: `PUT /v1/pools` rejects it |
| `egress_classes` | unset | named tenant egress layers: `[{"name": "desk", "egress": {…}, "egress_upstream_env": "DESK_UPSTREAM"}]`. A tenant names one with `egress_class` through the [tenant API](sandboxd-api.md#tenants-v1tenants) and its claims take that policy intersected with the pool's. `egress` is required; `intercept` stays a pool-rule flag. Reloadable: a class's policy reaches live claims on their next request. A class removed while tenants still name it leaves them with no egress and is logged at load and at reload |
| `egress_upstream_env` (pool or egress class entry) | unset | names a node environment variable holding the default upstream proxy URL for the pool's or class's claims (class before pool, a claim's own entry before both); needs `egress_upstream`, and the URL must be on its `allow`. Read and checked at every load, the boot and each reload. Config-owned like `egress`: `PUT /v1/pools` rejects it |
| `replicate_seconds` (pool entry) | 0 (off) | snapshot every running claim of this pool to the checkpoint store this often and point the claim's registry row at the snapshot, so another node restores the claim, memory and processes included, when this node is lost (see [running claims across node loss](cluster.md#running-claims-across-node-loss)). Each round pauses the guest for the length of a memory and disk capture. A restore loses what ran after the last committed replica: [the bound](cluster.md#running-claims-across-node-loss). The claim's row carries no retention deadline while it runs. Requires `archive_failover` and a `none`-lane pool, both checked at config load; a claim with volumes is skipped. Config-owned like `egress`: `PUT /v1/pools` rejects it. Restart only: a claim is replicated by its pool's setting from the moment it is claimed, so a reload that changes it is refused (a pool restarted with 0 starts retiring its replicas while the registry remains enabled; see [Disabling archive failover](#disabling-archive-failover)) |
| `storage` (pool entry) | unset (cocoon's default, 10G) | size of the copy-on-write disk the pool's golden is cold-booted with, in cocoon's own `--storage` spelling (`"40G"`, `"40GiB"`, `"40Gi"`: Docker/Kubernetes units, all binary) and passed to it verbatim; every clone, fork, checkpoint branch and promoted template of the pool inherits it. At least cocoon's default of 10G; on an S3 `checkpoint_store`, and in a transfer between peers, the files of one checkpoint, archive or replica total at most 1 TiB. Equal sizes spelled differently build the same golden; a changed size rebuilds the golden on the next build, and claims already out keep their disk until a [resize](sandboxd-api.md#post-v1sandboxesidresize) grows it. Config-owned like `egress`: `PUT /v1/pools` rejects it |
| `tun` (pool entry) | `false` | turns the [advanced network mode](advanced-network.md#configuration) on for the pool's claims; needs the node's `tun` block and the `none` lane. Config-owned like `egress`: `PUT /v1/pools` rejects it |
| `max_claims` | 0 (unlimited) | node-wide cap on live claims (to take no new claims, [cordon](sandboxd-api.md#post-v1cordon) the node); claim/fork/branch requests beyond it answer 429 ([admission refusals](sandboxd-api.md#admission-refusals)) |
| `max_running` | 0 (off) | node-wide cap on claims that hold a VM: not hibernated, not archived, not failed, with a wake in flight counted; claim, fork, branch, wake and resize beyond it answer 429 and leave the claim as it was ([admission refusals](sandboxd-api.md#admission-refusals)). Hibernated and archived claims hold no slot, so `max_claims` can follow disk while this follows RAM and CPU. Warm and reader VMs are not counted: keep `max_running` × the largest size plus every pool's warm target × its size, plus one VM of its pool's size per sleeping claim with an open [reader](#reading-sleeping-claims-without-waking-them) session (a reader stays up 30 s after its last session closes), within the node's RAM. A reader takes a warm VM that refill replaces, so read sessions add VMs until refill parks, as it does past [`memory_limit`](#configuration). A hibernated claim's wake cannot move to another node, so its 429 stays until a running claim sleeps or goes; with `archive_failover`, an archived claim's refused wake [moves to a peer with room](cluster.md#waking-an-archived-claim-on-a-full-node). `sandboxd_wakes_refused_total` counts the refusals. Lowering the cap stops nothing that runs. A [reload](#reloading-the-config) applies a change |
| `move_concurrency` | 2 | node-wide cap on [live moves](cluster.md#moving-a-running-claim) in flight, counting moves this node sends and reservations it holds for moves to it; a move past it answers 429. Moves need `meta_store` with a `cell`, for the move record, and `mesh.cluster_key`, but not `archive_failover` or an S3 `checkpoint_store`: a node that sets this without them refuses to load, and one that leaves it unset without them cannot move (409). A move also needs a cocoon with live migration (v0.7.7 or newer; a master build is judged by the newest tag it reports), the Cloud Hypervisor fork at `35b098c65260` or newer (a VM started before the upgrade cannot move), a run dir that supports reflink such as XFS, nodes of the same CPU model, and the same path strings in cocoon's `root_dir` and `run_dir` on both nodes ([same paths](cluster.md#moving-a-running-claim)). Lowering the cap stops no move in flight. A [reload](#reloading-the-config) applies a change |
| `audit_log` | false | append every relayed frame that opens an RPC — its op + addressing fields, never payloads — to `<data_dir>/audit.jsonl`; continuation `data`, `data_end`, `stdin`, and `stdin_close` frames pass through unrecorded. The file is size-rotated with one `.1` backup. Records are `{t, id, op}` plus whichever addressing fields the op carries (`argv`, `path`, `dest`, `from`, `to`, `url`, `session`, `port`), plus `method` (`GET`, `CONNECT`, `SOCKS5`, …), `decision` (`allow`, `deny`, `rate_limited`), `secret` (the ref name, never its value), `upstream` (the [upstream proxy](egress.md#upstream-proxies)'s `host:port`, when one carried it), `tenant`, and on an allowed connection `src_addr` and `dst_addr` (the node-side and destination `ip:port` of the upstream TCP connection, the tunnel target through an upstream proxy) on `egress` records, which a relayed frame cannot set; preview accesses record as op `preview`, one per request; a tenant change records as op `tenants` with the `added`, `changed` and `removed` names, never a token; a config reload records as op `config_reload` with `changed`, a runtime volume change as op `volumes` with `added` or `removed`, and each ended flow of the [advanced network mode](advanced-network.md) as op `tun_flow` with `path` (`tun`), `tenant`, `proto` (`tcp`, `udp`, `icmp`), `dst_addr`, `decision` (`allow`, `deny`), `sent` and `received` bytes, `start`, `end` and the exit `profile`; a guest DNS-relay query records as op `dns` ([fields](egress.md#name-resolution-dns)), a cordon and its lift as ops `cordon` and `uncordon`, and a guest-port relay as op `port` with `port`. An opening frame whose first line exceeds 4 KiB records as op `oversized` with no addressing fields. A record a root, operator or sandbox-token request caused carries `caller` (`root`, `operator` or `claim`), which a relayed frame cannot set; an operator's read of a claim token by id records as op `token` |
| `disk_reserve` | unset | `{"free": "100G", "dirs": ["/srv/sbx/run"]}`: while the filesystem of any listed directory (default `data_dir`) has less than `free` available, checked every 2 s, the node refuses new claims, forks, checkpoint claims, wakes of hibernated or archived sandboxes, resizes, hibernates, checkpoint captures and promotes with 429, and parks refill; the idle sweep and a lease-end archive leave their sandboxes running, the sweep retrying on its next tick and the archive no sooner than a minute later; `/v1/info` reports it as at capacity and the mesh sees no pools on it. Running sandboxes keep running. On an XFS project quota the free space is the project's. List cocoon's `run_dir` when it sits on another filesystem, since the copy-on-write disks grow there. Size `free` to at least two sandboxes' worst-case growth (copy-on-write disk plus memory file each) and keep the refusal above your disk alert's warning level, so the warning comes first: on a 640G project with 40G disks and 8G memory files, `100G` refuses at 84% used |
| `memory_limit` | unset | `{"anon": "300G", "psi_some_avg10": 40}`, either key alone: while anon, `AnonPages` plus used swap (`SwapTotal` minus `SwapFree`) less `SwapCached`, the swapped pages already back in memory, in `/proc/meminfo`, is above `anon`, or the `some avg10` of `/proc/pressure/memory` is above `psi_some_avg10`, checked every 2 s, the node refuses new claims, forks and checkpoint claims with 429 and parks refill; `/v1/info` reports it as at capacity and the mesh sees no pools on it, so a warm or pool redirect skips it; a template or volume held only there still redirects to it and answers 429. Hibernates, checkpoints and archives go on, and running sandboxes keep running. Wakes of its own claims go on too, except an archived claim's on a node with `archive_failover`: that wake is [handed to a peer with room](cluster.md#waking-an-archived-claim-on-a-full-node), and one no peer adopts wakes here anyway; a squeezed peer does not adopt it. Guest memory is a private file mapping, so page cache and clean guest pages are reclaimable and only anon is what a hibernate has to free. Both signals are node-wide; anon leaves out explicit hugepages and counts swapped shmem as anon. A signal the node cannot read, such as PSI on a kernel without it, logs an error and is ignored. PSI also counts a task stalled by its own cgroup limit and weighs by busy CPUs, so on a mostly idle node a few throttled tasks in one small cgroup can cross it: 16 tasks under a 64M `MemoryHigh` reached 75 on an idle 384-CPU host with memory to spare. Treat `anon` as the main limit, and set `psi_some_avg10` only where no workload runs under a tight memory cgroup. Size `anon` so the running guests' further growth still fits under physical memory |
| `idle_hibernate_seconds` | 0 (off) | node-wide idle policy for unpooled claims (template/checkpoint claims): a none-lane claim is hibernated once it has had no open data-plane connection (relay, buffered exec, preview), no egress request in flight and no [advanced-network](advanced-network.md) packet carried for this long; the clock restarts when the last connection closes, so a long command is never cut short. The next call that reaches the guest wakes it transparently. Per-pool `idle_hibernate_seconds` does the same for that pool's claims; pooled keys ignore the node-wide value, and egress pools reject it because they cannot resume safely. Opt in deliberately: a wake costs latency and the snapshot, so callers with their own idle logic must not pay twice. A clean restart keeps each claim's idle clock from the shutdown flush, so claims already idle past the limit hibernate at the first sweep; after a crash the clock starts again at the restart |
| `archive_after_seconds` | 0 (off) | tier below hibernation: a hibernated claim idle this long is checkpointed to the store and its local VM dropped, freeing the node entirely; the next call that reaches the guest restores it transparently (a checkpoint restore's latency) with a fresh lease of the length the claim was granted (the server default of 5m when it asked for none); a lease moves only when a client calls [`/renew`](sandboxd-api.md#post-v1sandboxesidrenew). Keep `idle_hibernate_seconds` under the leases your claims use, or a woken sandbox that idles again is destroyed by the reap before it can hibernate, its archive already consumed by the wake; one still in use when its lease ends is destroyed the same way, unless it claimed `on_expire: archive`, which archives at the lease end whatever this setting. A call that wakes a hibernated claim past its lease, before the export, starts that fresh lease too. Requires `idle_hibernate_seconds > 0` and must exceed it. Node-wide for unpooled keys; per-pool overrides for that pool |
| `archive_delete_after_seconds` | 0 (keep) | purge an archived claim's store checkpoint this long after it was archived; the claim is then gone for good. On S3, chunks and manifests remain until [offline reclamation](#reclaiming-s3-storage). On archive this retention window replaces the live claim deadline; 0 clears the deadline so the archive is kept forever. An [evacuation](cluster.md#evacuating-a-node) keeps a longer live deadline, and a claim of a pool without an archive tier, whose `on_expire` is not `archive`, keeps its deadline until its first wake. Same node-wide/per-pool split |
| `archive_failover` | false | let another node adopt this node's archived claims once its node lease expires, and the running claims of pools with `replicate_seconds`: each archive and replication round also writes a row (token SHA-256, owner, epoch, checkpoint id, retention deadline, and the claim record with its env, `guest: false` values included, in plaintext, unless `host_env_memory_only` is on) to the shared PostgreSQL, and a `Lookup` that reaches any node takes the claim over there (see [archived claims across node loss](cluster.md#archived-claims-across-node-loss)). Requires `meta_store` with a `cell` (rows are scoped by it, so meshes sharing one database never adopt from each other), a `checkpoint_store` of kind `s3` and a `mesh` with a `cluster_key` (a hand-off presents the claim's token, or the root `api_token` for a claim whose token this node has not seen, to an address learned from gossip), all checked at config load. The node also renews a lease row every 5 s (see [node lease](cluster.md#node-lease)). With the meta store down, archives, wakes, releases and env writes of archived claims, and env writes and renews of hibernated replicated claims, fail and retry, and replicated claims stop being served once the lease is overdue (see [running claims](cluster.md#running-claims-across-node-loss)); other running claims never touch it. Restart only |
| `mesh` | unset | join a cluster ([Clusters](cluster.md)); unset = single node |
| `pools[]` | — | warm pools, keyed by `(template, net, size)`. `warm` defaults to 4 only when both `warm` and `warm_max` are omitted; an explicit `warm: 0` is kept, so `warm: 0` under a `warm_max` starts the pool empty and grows it on demand, and `warm: 0` alone registers the key with no warm VMs (`PUT /v1/pools` never defaults `warm`); `net` is `none` (the default) or `egress`; `size` is a tier, below (default `small`). Retune online without a restart via [`PUT /v1/pools`](sandboxd-api.md#put-v1pools) — omitted pools drain, and their goldens are deleted once they are idle (`warm: 0` keeps the golden). This is the **first-boot seed**: once a node takes a `PUT /v1/pools`, the applied set persists to `<data_dir>/pools.json` and overrides this section on every later boot (a startup log notes it); delete `pools.json` to return to config-owned pools. With a `meta_store` `cell`, the cell's set overrides it instead (see [shared pool set](#shared-pool-set)). Egress stays config-owned either way. A template re-pulled or re-imported under the same ref is picked up within a minute: the pool rebuilds its golden while claims keep getting the old image's warm VMs, and once the new golden lands and the warm set is back at target, each new warm VM retires one old VM. See [state ownership](cluster.md#state-ownership) |

Size tiers (free-form CPU/memory is deliberately not accepted — it would
fragment the warm pools):

| size | CPU | memory |
|---|---|---|
| `small` | 1 | 512M |
| `medium` | 2 | 1G |
| `medium-4g` | 2 | 4G |
| `large` | 4 | 4G |
| `xlarge` | 4 | 8G |
| `2xlarge` | 8 | 16G |

### Reading sleeping claims without waking them

A client that only lists or reads files (a UI showing an idle agent's
workspace, a tool collecting results) would otherwise wake the claim and
hold its memory until the next idle hibernate, and for an archived claim
fetch the whole checkpoint first. With `reader` set on the claim's pool,
`fs_stat`, `fs_list`, `fs_read` and `fs_pull` on a hibernated or archived
claim are served from a reader instead; anything else on the connection wakes
the claim as before ([API](sandboxd-api.md#get-v1sandboxesidagent)).

```json
{
  "pools": [
    {"template": "rt:24.04", "warm": 4, "reader": true, "idle_hibernate_seconds": 600}
  ]
}
```

It needs Cloud Hypervisor and a cocoon whose `vm disk attach` takes
`--from-snapshot` and `--from-dir` (v0.7.3 or newer). Leave `reader` off
with an older cocoon: there every read spends a warm VM
on an attach that fails, then wakes the claim. An archive exported by an older
cocoon, whose `snapshot.json` has no `disk_attach_files`, wakes before any VM is
taken. A checkpoint branch belongs to its parent's pool and reads like any of
its claims. A claim of a promoted template has a reader only when a pool with
`reader` is configured under the template's key; promote refuses a pooled key,
so until then its reads wake it.
`reader` is reloadable like `capture_trim`; turning it off leaves open reader
connections to finish, and the next connection wakes the claim.

A reader is a warm VM of the claim's own pool whose golden was built from the
image the claim was made from, so it boots the claim's image with the claim's
layers, and it has no NIC (egress-lane claims never hibernate). A claim records
the content id of the image it booted, the digest cocoon reports for the VM it
started (the id `cocoon image list` shows): a clone carries the one of the
export it was cloned from (a golden, a promoted template or a checkpoint), the
image that export's VM first booted, and a cold boot the one its ref resolved
to at boot. A fork records the digest of the image its clone booted, like any
clone, and the id travels with the claim through an archive, a replica
and a live move. Once the template is re-pulled under the same ref and the pool
has rebuilt its golden, the warm VMs boot the new image, so a claim of the
previous image finds no reader and its read wakes it, on its own image. Taking
a reader removes a VM from the pool until the refill replaces it, and a pool
with no warm VM of the claim's image never cold-boots one: the call wakes the
claim. Only the claim's own token reaches its reader. The guest's own kernel does the parsing,
as it does for the claim:

- a hibernated claim's copy-on-write disk is copied by cocoon (`vm disk attach
  --from-snapshot`) into the reader VM and hot-attached read-write; cocoon uses
  a reflink where the filesystem has them, copies only that disk, never the
  memory image, and removes the copy with the VM. The claim's transition lock is
  held for the copy so a wake cannot consume the snapshot meanwhile;
- an archived claim's record is fetched only for `snapshot.json` and the files
  its `disk_attach_files` lists, into the reader's own directory under
  `data_dir` (the dir backend copies them out of the record and leaves zero blocks as
  holes, even from a mount such as JuiceFS that reports none, the s3 backend
  downloads only the chunks those files name, holes stay holes), then attached with `--from-dir`. The fetched files
  are deleted once cocoon has its copy, and nothing lands in the store's shared
  fetch cache;
- the reader mounts the attached disk writable, so the guest replays the ext4
  journal onto the copy and never onto the original, and mounts read-only the
  layers named by its own `cocoon.layers=` kernel parameter. It assembles a
  read-only overlay at `/view` and starts the claim's own `silkd`
  (`/usr/local/bin/silkd`) chrooted into it on guest vsock port 2051. Paths and
  symlinks resolve inside the claim's filesystem, and a write fails at the
  read-only overlay.

The pool's image must offer `mount`, `chroot`, `env`, `mkdir`, `test` and `sync` and
boot a kernel that mounts erofs, ext4 and overlayfs, which the shipped images
do. The claim's image must ship `silkd` at `/usr/local/bin/silkd`, as the
shipped Linux images do; the android image does not, so its claims always wake.
A missing silkd is detected right after the view is mounted, so such a claim
pays one reader VM, the copy and the mounts before its call wakes it, never a
probe timeout. A reader is kept for 30 s after its last connection, then its VM
is destroyed. A wake waits for a reader only while cocoon copies the disk:
milliseconds with a reflink, the time to copy the whole disk without one. A
reader serves only the sleep it was built from: a later hibernate or archive
gets a fresh one. The claim's own code runs in its reader with root, as it did
in the claim, and a reader is never shared, so the claim's bytes never reach a
shared VM or the host kernel.

Whenever a reader cannot be built (no warm VM of the claim's image in its pool,
a claim that records no image, a failed attach, an archive without
`disk_attach_files`, an image without `silkd` at that path), the call wakes the
claim as it does without the feature. While the disk reserve is low the wake is
refused too, so the read fails with an `error` frame. With the feature on for the pool, every
hibernate of its claims runs a guest `sync` right before the pause, and a reader
shows the disk as of that `sync`: a write the guest makes in the instant between
the `sync` and the pause is visible only after a wake. A hibernate whose `sync`
fails or times out is marked not reader-safe, as is any sleep that began before
the pool had `reader`, as is a claim adopted from a replica, and its reads wake the claim as without the feature.
A claim that records no image wakes too: one journaled by a sandboxd that did not record images, or one whose VM cocoon reported without an image digest.

### Dataset volumes

Running claims can add or remove mounted and attach-only catalog entries in
read-only or writable mode through the
[GET, PUT, and PATCH volume API](sandboxd-api.md#get-v1sandboxesidvolumes)
and both SDKs. Changing a held entry's descriptor requires successful removal
first. The [live volume contract](sandboxd-api.md#put-v1sandboxesidvolumes)
defines admission policy and dirty-marker handling.
The image must already exist on the owner node. Live changes need Cocoon v0.7.2
or newer; the journal, hold and recovery rules are in
[partial failure and recovery](sandboxd-api.md#partial-failure-and-recovery),
and a VMM exit in [live volumes](live-volumes.md).

`e2e/cmd/volumesmoke -live` (`VOLUME_LIVE=1` for `scripts/sandboxd-e2e.sh`)
exercises GET, repeated full-set PUT, PATCH add and remove, and clearing a new
claim.

Each catalog path must name a disk image containing a mountable whole-device
filesystem. Keep catalog names bound to the same image while any claim holds
them. Use versioned names such as `dataset-v1` and
`dataset-v2`; sandboxd cannot detect a repointed catalog entry. A read-only
entry's image must stay immutable: do not replace,
truncate, or delete it while attached; publish a new catalog name or path
instead. A missing path produces a startup warning and fails only claims that
request it, allowing images to be distributed after sandboxd starts.

For example, build a whole-device ext4 image directly from a prepared tree,
then make the published file host-read-only:

```bash
truncate -s 200G /srv/datasets/imagenet.img
mkfs.ext4 -F -d /srv/datasets/imagenet-root /srv/datasets/imagenet.img
chmod 0444 /srv/datasets/imagenet.img
```

Use the same dataset identity and access list for a volume name on every node,
then distribute its immutable image to each node that should advertise it.
sandboxd gossips only catalog names; it never copies content or gossips paths or
access lists.

A claim requests up to eight unique names and may set an absolute, clean custom
mount for each; the default is `/volumes/<name>`. Mounts must stay outside the
guest OS directories and cannot duplicate or nest within one claim. Volume
mounts may shadow an existing populated guest directory for that claim's life.

A volume claim may consume an ordinary warm Cloud Hypervisor VM. sandboxd
attaches after the warm pop or provision and mounts before finalizing the
claim, on the [device settle and mount budget](sandboxd-api.md#post-v1claim):
`mode: "ro"` (the default) attaches and mounts read-only; `mode: "rw"` requires the catalog entry's
`writable: true` and attaches and mounts read-write. Setup failure destroys
the VM without quiescing — the claim was never handed out, so no workload
write happened — and a popped warm VM is refilled normally.

A multi-volume claim brings every volume up concurrently: each volume's own
marker→attach→mount order is preserved, but cocoon serializes the hypervisor
attach per VM, so what actually overlaps across volumes is the CLI spawns,
device settles, and guest mounts. A partial failure still fails the whole
claim and destroys the VM without quiescing, so any `rw` volume already
attached keeps its dirty marker — including one the caller never got a handle
to; recovery is the normal `rw` cycle (see
[Writable dataset volumes](#writable-dataset-volumes)).

Warm candidates retain their normal ranking, but a volume claim's candidate
set, promoted-template intersection, and redirect follow the fleet-wide rule
in [cluster](cluster.md#volumes-and-placement).

Catalog `tenants` lists follow the
[access-list rule](sandboxd-api.md#volume-access-lists).
`GET /v1/volumes` reports the caller-visible fleet union and holder count, plus
the answering node's current local availability and whether the entry is
`writable`, without exposing host paths or node addresses. Applied names,
effective mounts, and (for `rw` entries) mode are persisted with the claim.
Such a claim cannot hibernate, fork, checkpoint, or promote; the idle
hibernate sweep leaves it running. Release removes the VM but never deletes
the operator-owned backing image — an `rw` release quiesces (unmounts) first,
below. With `directio=off`, readers share the host page cache; use
`directio=on` when cache interference matters.
A dataset mounted into an egress-lane sandbox can be uploaded wherever that
tenant's egress policy permits, so treat the ACL and egress policy as one access
decision. Operators remain responsible for image distribution and cross-node
ownership. sandboxd tracks local holds and handles live detach through the volume API.

#### Writable dataset volumes

A catalog entry with `writable: true` may be claimed with `mode: "rw"`
(omitted, or `"ro"`, always mounts read-only, even against a writable entry).
`directio` still defaults to `off` for a writable entry — the durability
nuance is that the host page cache sits between the guest's flush and the
device, so `directio=on` is the knob when that gap matters, not just cache
interference.

**Single holder, by operator contract.** A writable name must be attached
from exactly one node — the same weight as "replacing an attached image is
operator error." Nodes advertise only the catalog paths they actually hold,
so every claim for that name, `ro` or `rw`, already funnels to that one node;
running the same writable name from two nodes at once is dataset divergence
that nothing in the protocol detects for you.

**The `<path>.dirty` marker.** Before the first `rw` attach of an image,
sandboxd durably creates a `<path>.dirty` sidecar beside it; a clean `rw`
release removes it. It is a write-ahead record, not a lock: it survives a
killed sandboxd or a dead VMM, so anything short of a clean unmount leaves it
in place. It is operator-visible — `ls` next to the image shows whether it's
mid-write — and travels with the image on shared storage. A leftover marker
is not corruption (a journaling filesystem already makes a hard VM kill
crash-consistent); it means the image needs one `rw` claim, which replays the
journal as a side effect of mounting, followed by a clean release, before it
can serve `ro` again. A `ro` claim against a dirty image is refused rather
than auto-healed: replaying the journal takes the write lock, which conflicts
with concurrent readers.

**Concurrency, for one image name:**

- `rw` ∥ `rw` — refused (409).
- `rw` ∥ `ro`, either order — refused (409): a writer under live readers hands
  every reader torn metadata, since ext4/xfs are not cluster filesystems.
- `ro` ∥ `ro` — allowed.
- Sequential `rw` → release → `ro` is the supported publish/update workflow,
  gated by the dirty marker: a clean writer release clears it and readers
  proceed; a crashed writer leaves it, and `ro` claims are refused until one
  `rw` claim replays and releases cleanly.

**Attach-only claims opt out of the marker, not out of admission.** A volume
claimed with `attach_only` gets the device attached and nothing else, so
sandboxd neither writes nor clears `<path>.dirty` for it — it cannot verify a
mount it did not perform. Everything in this section still applies to the
default, mounting claims, and the exclusion rules above apply to attach-only
claims exactly the same way, which is what keeps other tenants safe. The
operator-visible difference: an image whose attach-only writer released
without unmounting cleanly carries no marker, so the next `ro` claim is
admitted and fails at mount time (500) instead of being refused early (409).
Whoever hands out attach-only `rw` access owns that trade; see
[sandboxd-api](sandboxd-api.md#attach-only-volumes).

### S3-compatible stores (GCS, MinIO)

A non-AWS store needs `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` and
`AWS_RESPONSE_CHECKSUM_VALIDATION=when_required` in the node env: the SDK
otherwise sends CRC32 checksum headers that not every S3-compatible store
accepts. For GCS through its XML API, set `endpoint` to
`https://storage.googleapis.com`, `region` to `auto`, and `force_path_style`
and `unsigned_accept_encoding` to true, and supply an HMAC key of the node's
service account as `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. GCS rewrites
`Accept-Encoding` in transit, so a signature that covers it never verifies;
`unsigned_accept_encoding` keeps that header out of the signature.

### S3 transfer concurrency

Four optional `checkpoint_store.s3` fields bound the requests one transfer
keeps in flight. Zero or absent keeps the default; a negative value is a
config error.

| Field | Default | Bounds |
|---|---|---|
| `upload_concurrency` | 8 | chunk uploads per publish |
| `publish_concurrency` | 4 | files one publish reads and hashes at once |
| `fetch_concurrency` | 8 | chunk downloads per fetch |
| `meta_read_concurrency` | 8 | record and manifest reads per listing or publish |

The limits are per transfer, not per node: two publishes in flight upload up
to twice `upload_concurrency` chunks. The HTTP client keeps up to the largest
of `upload_concurrency`, `fetch_concurrency` and `meta_read_concurrency` (at
least 10) idle connections to the store, so a raised limit reuses its
connections across transfers instead of opening new ones.

### S3 retries and stall bounds

The AWS SDK retries a failed request itself, and never a body it already
returned. sandboxd closes the gaps that leaves:

- A download whose body stops mid-read (`unexpected EOF`, a reset connection)
  is requested again. This covers chunks and the meta and manifest reads.
- A download body that delivers no bytes for `stall_timeout_ms` is abandoned
  and requested again. A body that is slow but keeps flowing is not cut by this
  bound; only the 30-minute fetch bound above ends it.
- A request that gets no response headers within `stall_timeout_ms` fails,
  and the SDK retries it. This covers every call: downloads, uploads,
  listings and deletes. A listing or a delete whose reply is cut mid-body is
  also retried by the SDK.
- On HTTP/2, a connection that delivers nothing for half of `stall_timeout_ms`
  is pinged, and closed when the ping gets no answer in the other half, so a
  retry does not go out on a dead pooled connection.
- A listing page, a delete batch and the wait for a download to start each
  have 5 minutes, SDK retries included. One that stalls mid-reply fails then,
  and the sweep or the call that made it runs again.

Three optional `checkpoint_store.s3` fields set the bounds. Zero or absent
keeps the default; a negative value is a config error.

| Field | Default | Meaning |
|---|---|---|
| `fetch_attempts` | 3 | attempts per download, the first included, each of which the SDK may retry on its own as above; 1 turns this retry off |
| `fetch_retry_backoff_ms` | 200 | wait before retry *n* is *n* times this |
| `stall_timeout_ms` | 30000 | longest wait for response headers, and longest gap between body bytes |

Each retry of a download logs a warning with the object key and the read
error. Three failures are not retried and fail the fetch on the first attempt:
a missing chunk, a local write error, and a body that arrives whole but whose
length or SHA-256 differs from the manifest.

### Reclaiming S3 storage

sandboxd never garbage-collects the S3 `checkpoint_store`. It only adds
objects and, on a delete, removes the record's `meta.json`, labels and lineage
markers; chunks, manifests, stale markers and everything a superseded
record wrote stay in the bucket until an operator job removes them. A re-publish
retains the prior generation's manifest so an in-flight fetch that selected the
old metadata can finish. The `dir` backend is different: it keeps its own local
generation sweep.

**Key layout** (`<prefix>` is the configured prefix, ending in `/`):

| Key | Content |
|---|---|
| `<prefix><id>/meta.json` | The live record, uploaded last as the commit marker. Absent once the record is deleted. Its current generation is `export-` plus the first 16 hex characters of the SHA-256 of the object body. |
| `<prefix><id>/labels.json` | Optional labels, removed with the record. |
| `<prefix>manifests/<id>/<gen>.json` | One JSON manifest per published generation: `lineage` and, per file, `path`, `size` and the present `chunks` (`index`, `sha256`). `<gen>` is `export-<16 hex>`. |
| `<prefix>chunks/<lineage>/<sha256>` | A chunk of up to 16 MiB; a file's last chunk is shorter. A lineage is the dedup scope: it defaults to the record id, and every checkpoint and archive of one claim shares the claim's sandbox id. A chunk is shared by every record of its lineage that names the same digest, and only by those. |
| `<prefix>lineages/<lineage>/<id>` | Zero-byte marker: record `<id>` published into another record's lineage `<lineage>`, written after the manifest and before `meta.json`; a record in its own lineage writes none. A publish into a shared lineage reads only the records these list, so a crash between manifest and marker only costs a missed dedup. It only drives dedup, never chunk liveness. |

**Offline reclamation only.** Stop every sandboxd node using the prefix and
wait for all in-flight publishes, deletes and fetches to finish. Keep the
prefix offline throughout the inventory-and-delete pass. Online reclamation
is not supported: a publish can replace an old chunk after it was listed but
before it is deleted. Object age and the transfer timeout do not close that
window.

From that stable inventory:

1. Read every live `meta.json` and keep the manifest of the generation it
   selects, for checkpoints, wake images and templates.
2. Read all kept manifests and collect their chunk keys, including the
   lineage. If the inventory or a required read fails, stop before deleting.
3. Delete manifests outside that set and chunks no kept manifest references.
   A lineage marker or `labels.json` may be deleted when its record has no
   `meta.json`.

Deletion is idempotent under this offline precondition; a later pass must
build a fresh inventory. Do not use a bucket lifecycle expiry instead: it
would remove chunks a live record still names.

**Cost of not running it.** Storage grows without bound. Every archive wake,
user checkpoint delete and, with replication, every replica round leaves the
superseded record's unique chunks behind. Successive captures of a running
claim share few memory chunks, because most of them change between captures, so
each superseded capture leaves most of its memory image behind; an archive that
took 10,752 MiB as whole files stored about 912 MiB as chunks.

### A fuller config

The block above shows the common fields; the
[quick start](https://github.com/cocoonstack/sandbox#quick-start) config is the
minimum. A production node with guarded
egress + HTTPS interception, previews, an object-store checkpoint backend,
the idle→hibernate→archive tiers, and a mesh looks like this — every field
here validates on load:

```json
{
  "listen": ":7777",
  "data_dir": "/var/lib/sandboxd",
  "advertise_addr": "10.0.0.5:7777",
  "bridges": ["br0"],
  "restore_mode": "mmap",
  "no_direct_io": true,

  "api_token": "op-root-token",

  "secrets": [
    {"name": "gh", "header": "Authorization", "value_env": "GH_TOKEN"}
  ],
  "egress_ca": {
    "root_cert": "/etc/sandboxd/egress-ca/root.crt",
    "intermediate_cert": "/etc/sandboxd/egress-ca/node-a.crt",
    "intermediate_key": "/etc/sandboxd/egress-ca/node-a.key"
  },

  "preview_listen": ":8443",
  "preview_secret": "cell-shared-hmac-secret",
  "preview_advertise": "https://preview.example.com",

  "checkpoint_store": {
    "kind": "s3",
    "s3": {"bucket": "sandbox-ckpt", "prefix": "ck/", "region": "us-east-1"}
  },
  "checkpoint_ttl_hours": 168,

  "max_claims": 200,
  "audit_log": true,
  "idle_hibernate_seconds": 120,
  "archive_after_seconds": 3600,
  "archive_delete_after_seconds": 604800,

  "mesh": {
    "node_id": "node-a",
    "bind": "10.0.0.5:7946",
    "join": ["10.0.0.5:7946", "10.0.0.6:7946"],
    "cluster_key": "MDEyMzQ1Njc4OWFiY2RlZg=="
  },

  "pools": [
    {"template": "rt:24.04", "net": "none", "size": "small", "warm": 4, "warm_max": 12},
    {"template": "rt:24.04", "net": "egress", "size": "medium", "warm": 2,
     "egress": {"socks5": true, "allow": [
       {"host": "api.github.com", "methods": ["GET", "POST"], "secret": "gh", "intercept": true},
       {"host": "*.googleapis.com"},
       {"host": "imap.example.com", "ports": [993]}
     ]}}
  ]
}
```

Secret values come from the environment named by `value_env` (here
`GH_TOKEN`), never the file. The `egress_ca` files are provisioned with
`sandboxd ca` — see [Guarded egress](egress.md#https-interception). On a
cluster, some of these must match on every node of a cell: see
[cluster-invariant config](cluster.md#cluster-invariant-config).

### Windows templates

`windows_templates` names the templates whose cocoon image boots a Windows
guest. The OS belongs to the image, so one list covers every path that boots
the template: pools, `PUT /v1/pools`, unpooled cold claims, checkpoints, forks
and archives.

```json
{"windows_templates": ["win:11"],
 "pools": [{"template": "win:11", "net": "none", "size": "large", "warm": 2}]}
```

Host prerequisites:

- the Cloud Hypervisor lane of cocoon, and a cloudimg (UEFI) image: cocoon refuses `--windows` on Firecracker and on an OCI direct-boot image
- EDK2 UEFI firmware for Cloud Hypervisor
- cocoon v0.8.3 or newer
- an amd64 host

For a listed template sandboxd passes `--windows` to `cocoon vm run`. Clones,
restores and starts take it from the VM's own cocoon config. The list is read
at start: a reload that changes it is refused and a restart applies it. Every
node of a cell lists the same templates, and a node whose list differs shows in
`sandboxd_config_digest_mismatch`. A node on a release without the key and a
node whose list is empty gossip the same digest, so a rolling upgrade shows a
mismatch only once a node lists a template.

After the readiness probe of a listed template's VM that follows a clone, a restore, a wake from the archive or from hibernate, a cold boot, a live move-in or a fork child, sandboxd sends silkd `resume` with the host's wall clock in milliseconds. The call has a 10 s timeout of its own; on a warm refill and a fork child the probe's [deadline](#running) caps it. Cocoon restores a Windows guest on the snapshot's clock, and viosock leaves the snapshot's vsock connections half-open for tens of seconds, so the guest sets its clock and interrupts every vsock connection older than the one carrying the call (the [`resume` verb](silkd.md#protocol)). A failed `resume` fails the probe as a guest that does not answer does: a wake retries the restore and then cold-boots, and a claim, a fork child or a golden build fails. A cold boot gets one too, so one rule covers every path that starts a VMM. A probe of a VMM that kept running, after a reboot inside the guest or after a capture that a sandboxd restart interrupted, sends none. A sandboxd restart that cuts a wake between the restore and that probe leaves a running guest without its `resume`; the node sends it at its next start and only logs a failure.

Two mismatches between the list and the image fail loudly:

- An unlisted template whose image is a Windows guest never becomes ready: cocoon boots it without the Windows settings, every attempt of its golden build fails with `silkd probe: context deadline exceeded`, and the golden is not installed. Listing the template is the fix.
- A listed template whose image does not boot a Windows guest fails in one of two places. An OCI image, which boots its kernel directly, fails at the cold boot: cocoon refuses the VM before it exists. The error is `cocoon vm run: exit status 1: Error: --windows requires cloudimg (UEFI boot), got OCI direct boot image`, and the golden build logs it on every retry. A cloud image whose guest is not a Windows silkd boots and then fails every readiness probe at the `resume` step, because only a Windows silkd answers it with `done`. The error is `template "win:11" is in windows_templates: resume: silkd unimplemented: ...` (`silkd bad_request: parse: ...` from a silkd older than v0.1.41), and the golden build, claim or wake fails as for a guest that does not answer.

What changes for a listed template:

| | Windows template |
|---|---|
| golden stamp | gains a `windows` field; listing or unlisting a template rebuilds its golden, and the goldens of unlisted templates keep their stamp |
| `warmup` and host-run commands | run with the guest's own `PATH`. On the lab host the first exec of a claim took about 0.3 s from a pool without a warmup and 50 to 80 ms with a no-op one such as `["cmd.exe","/c","exit 0"]` |
| golden settle | a fixed 35 s wait before the capture; there is no `systemctl` to wait on. It covers the start-up work a guest still runs after its first probe, about 22 s on the lab host. A slower host or work that starts later is not covered. The cost is 35 s per golden build and nothing per claim |
| lanes `none`, `egress` on `bridges`, `egress` on `networks`, and `tun` | accepted |
| live move | accepted; the last round of a Windows guest can be a few hundred MB, so a move at the default `max_downtime_ms` can answer 503: pass a larger one |
| HTTPS interception | accepted; sandboxd writes the root to `\run\sandbox-egress.crt` and runs `certutil.exe -addstore -f Root` on it |
| size under 4 GiB of memory (`small`, `medium`) | refused: a config load or reload error naming the pool, 409 on `PUT /v1/pools`, on a cold claim and on a resize |
| pool `reader`, pool `capture_trim` | refused: a config load or reload error naming the pool |
| claim `volumes`, a live volume PUT or PATCH that adds one | refused: 409 |
| promote of its claim, and a promote of any claim under a listed name | refused: 409 |

The image the node relies on:

- `silkd.exe`, built from this repository's `silkd` for `x86_64-pc-windows-gnu` ([Windows build](silkd.md#windows-build)), started at boot by a scheduled task that runs as the system account with no execution time limit. silkd is a console program, not a Windows service. The task's command is a loop that starts silkd again 2 s after it exits, as `Restart=always` and `RestartSec=2s` of the Linux unit do: `cmd.exe /c for /l %i in (0,0,1) do (silkd.exe >> silkd.log 2>&1 & ping -n 3 127.0.0.1 >nul)`. The scheduler's own restart setting (`RestartOnFailure`) does not start a killed silkd again. Every process silkd started ends with it ([Windows build](silkd.md#windows-build)), so the loop's next silkd opens the log and binds its ports
- silkd's own `http_proxy`, `https_proxy` and `no_proxy`, set in that task's command: the same three the Linux image's unit sets
- the viosock driver, so `silkd.exe` reaches the host over vsock
- for the [advanced network mode](advanced-network.md), the unmodified `wintun.dll` (amd64) beside `silkd.exe` ([Windows tun0](silkd.md#windows-tun0)). No release of this repository carries it: the image recipe downloads `wintun-0.14.1.zip` from [wintun.net](https://www.wintun.net/), checks the SHA-256 the publisher prints (`07c256185d6ee3652e09fa55c0b673e2624b565e02c4b9091c79ca7d2f24ef51`) and takes `wintun/bin/amd64/wintun.dll` out of it (SHA-256 `e5da8447dc2c320edc0fc52fa01885c103de8c118481f683643cacc3220dafce`)
- for [instance metadata](sandboxd-api.md#put-v1sandboxesidinstance-metadata), the address `169.254.169.254` on the built-in loopback interface before `silkd.exe` starts, because silkd binds it once, at start: `netsh interface ipv4 add address "Loopback Pseudo-Interface 1" 169.254.169.254 255.255.255.255`
- a hardware clock read as UTC (`RealTimeIsUniversal` set to 1 under `HKLM\SYSTEM\CurrentControlSet\Control\TimeZoneInformation`) and the UTC time zone. A stock image reads the hardware clock as local time, so its clock is off by the zone's offset from boot until the first `resume`
- no system proxy. silkd writes the WinHTTP default proxy and the WinINET proxy of the system account from its own variables, and clears both on a lane that routes directly ([Windows build](silkd.md#windows-build)). An image that sets either one itself breaks a CNI lane, where the relay is closed
- DHCP on its NICs, which is the Windows default. A clone comes up on a new adapter with a new MAC and takes a new lease, as a Linux clone does ([egress lane](egress.md#deployment-constraints)). A Linux clone holds that lease about 0.2 s after it starts, a Windows clone about 5 s after. On a CNI lane the node keeps a Windows clone out of the warm pool until it holds the lease, for about 15 s and 20 s at most; a clone still without one then joins the pool, and the node logs `windows clone <name> joins the pool without a DHCP address`. A warm claim on a clone that took its lease has its network at once; a clone made at the claim has no network for those first seconds
- the resolver is the image's choice, as on a Linux image ([DNS relay](egress.md#name-resolution-dns)). On the none lane and the bridge lane a name resolution policy rule sends every name to the relay: `Add-DnsClientNrptRule -Namespace '.' -NameServers 127.0.0.153`. An image for a CNI lane carries no such rule and keeps the DNS its network gives it
- no enabled task that cycles a NIC when the guest has no default gateway: a claim on the bridge lane loses its lease by design, and in the advanced network mode the task cycles `tun0` too, which cuts the tunnel until silkd has built the adapter again and dialled the host. The official cocoon Windows images carry one; disable it with `schtasks /change /tn CocoonNicAutoHeal /disable`

Every clone of a Windows template shares the image's computer name, machine SID and `MachineGuid`: cocoon reseeds a Linux clone and does not reseed a Windows one, and a new machine SID needs a sysprep pass that a snapshot clone does not run. Clones still draw different random numbers.

Windows checks a certificate chain against revocation data it fetches itself, from `ctldl.windowsupdate.com` and the issuer's CRL hosts on port 80, and that fetch ignores the proxy variables. Behind the relay silkd's system proxy sends it to the door, which refuses it at once, and the check goes on without it. On a lane that routes directly it leaves by the NIC: a network that gives those hosts no answer delays the first HTTPS call of a new chain by minutes.

### High-density no-network pools

Both lanes use Cloud Hypervisor; `net: "none"` launches it with no NIC. For
dense ephemeral pools, set `restore_mode` to `mmap`, enable `no_direct_io`,
place Cocoon's `run_dir` on a capacity-sized tmpfs (no reflink there: a
hibernate or capture copies the whole copy-on-write disk inside the pause, and
live moves are refused), and set Cocoon's
`cni_conf_dir` empty on none-only nodes to avoid per-VM network namespaces.
The last setting also removes the VMM's network-namespace quarantine. On a
384-core host, start with `refill_concurrency: 64`; higher values need
measurement. Pause `cocoon daemon` or lengthen its reconcile interval during a
mass fill.

### Host tuning for dense egress-lane nodes

The no-network lane is CPU-bound and needs none of this. The egress lane
serializes on the kernel's global rtnl lock — tap create, bridge attach, and
the VMM's own tap open all take it — so at hundreds of VMs host configuration
dominates fill throughput:

- **Keep the kernel console quiet** (`loglevel=4` on the kernel cmdline, or
  drop `console=ttyS0`; dmesg and the journal keep everything either way).
  Bridge port transitions printk synchronously to every registered console
  *while holding rtnl*: measured on a serial+fbcon host, one bridge attach is
  44 ms noisy vs 3 ms quiet, and a 1000-VM fill roughly triples. Fix the
  console before tuning anything else — netlink-level optimizations are
  unmeasurable, or negative, on a noisy console.
- **Keep udev off the sandbox taps.** Every tap add/remove fires a udev
  event; rule evaluation plus hooks like `ifupdown-hotplug` (a fork+exec per
  interface) contend on the same rtnl lock — stopping the udev exec queue
  during a fill measured ~4x throughput, and a backed-up event queue can
  collapse a fill outright. Shadow the net-setup rules for these taps, or
  pause the exec queue around planned mass fills.
- **Set `refill_concurrency` explicitly (~64) on egress-heavy nodes.** The
  auto default scales with cores (a 384-core node gets 256), which suits the
  no-network lane but overshoots the bridge lane: rtnl does not plateau under
  pressure, it collapses — on a quiet host RC 256 halves the fill rate RC 64
  achieves.

### A caching resolver for egress

The egress proxy resolves the destination of every new upstream connection
(a CONNECT tunnel, a direct dial, and the proxy host on a routed `upstream`)
with Go's resolver, which reads `/etc/resolv.conf` and caches nothing. Against
a network resolver one lookup measured 3.2–3.6 ms, about a fifth of a new
HTTPS tunnel's setup. Run a caching resolver on the node — the
systemd-resolved stub, dnsmasq or unbound; node-local-dns on Kubernetes — and
point `/etc/resolv.conf` at it. It honors record TTLs, and the internal-address
guard still checks every address it returns.

### Reserving CPU for the control plane

A saturated node can leave clone/wake execution and sandboxd itself nothing
to run on — under full-node load CH clone p95 has measured in the tens of
seconds. cocoon runs every VMM in its own cgroup v2 CPU
scope (Guaranteed-at-N: a VM's CPU count is also its hard host-CPU cap) and
adds `cgroup_cpus`, a one-time cpuset fence keeping the whole VM population —
including the virtio and io-wq worker threads vCPU affinity cannot reach —
off reserved host cores. On dense nodes set the fence in cocoon's config
(e.g. `cgroup_cpus: "0-379"` on a 384-core host) so the reserved cores stay
free for sandboxd, its cocoon invocations, and the OS; cocoon's CPU-isolation
docs cover validation semantics and the per-VM knobs.

### Auth model

A root `api_token` for operators, an optional `operator_token` for a public
control plane (each with an optional `_next` token that the node also accepts
during a [rotation](#rotating-api_token-and-operator_token)), tenant tokens added through the
[tenant API](sandboxd-api.md#tenants-v1tenants) and kept in
`<data_dir>/tenants.json` (or the [shared tenant database](#shared-tenant-database)),
and one token per sandbox. What each may call is in the
[API reference](sandboxd-api.md#sandboxd-http-api). The root, operator and tenant tokens
are shared within a [cell](cluster.md#cells); never reuse one in another cell.

## Running

```bash
sandboxd -config /etc/sandboxd/config.json
```

On start the node reconciles: persisted claims whose VMs cocoon still holds
are re-adopted, everything else `sbx-`-prefixed is removed. A running one
whose removal fails keeps admission holds on the volumes it still has
attached until cocoon confirms it gone, so a conflicting claim gets 409
instead of an attach failure. A record still in cocoon's `creating` state is
reclaimed through `vm reconcile-stale-create`, which
refuses while a clone is in flight instead of deleting the VM out from under
it; an error from it falls back to forced removal. Any golden no pool uses is
deleted. Then the refill loop builds one golden snapshot per pool (a one-time
cold boot + snapshot export, seconds on bare metal, plus the pool's warmup and
the wait for the guest's systemd to finish starting) and keeps each pool topped
up with claim-ready clones. Each golden's save and export run one at a time, so
a node with many or large pools takes the sum of their memory writes to come up.
`GET /v1/info` shows `"golden": true` and `warm` at target when the node is
ready to serve warm claims.
A golden left on disk is adopted on start when its stamp matches the pool's
image, lane, interception, `storage`, `no_balloon`, `windows` and `warmup`. The stamp does
not record the cocoon or Cloud Hypervisor version, so a golden from before an
upgrade of either is adopted. If its clones then fail, claims that clone from it
fail too, until 8 clones running, a claim's or a refill's, have failed (a
node-capacity failure, a claim its client canceled and a failed probe do not
count): sandboxd then retires it and builds a new golden, and until that is
ready, claims for that pool that find no warm VM cold-boot. If clones of the new
golden fail the same way, it is retired again at most once every 30 s.

The systemd unit is
[`packaging/sandboxd.service`](https://github.com/cocoonstack/sandbox/blob/main/packaging/sandboxd.service);
install it as shipped. The unit runs `/usr/local/bin/sandboxd -config /etc/sandboxd/config.json`, and its `KillMode` and `TimeoutStopSec` are explained below.
`LimitCORE=0` keeps a crash from writing sandboxd's memory, which holds every
running claim's host-only env values, to a core file. For the same reason,
run sandboxd hosts with swap off or encrypted.

`LimitNOFILE=1024:infinity` sets the hard descriptor limit to the kernel's
`fs.nr_open`; sandboxd raises its own soft limit to just under it at start,
and the `cocoon` commands it runs start at 1024, which a Go child raises
again. A guest with one exit that fills every door holds about 4,000
descriptors in sandboxd: 256 connections on each of the HTTP and SOCKS5 doors
at up to 6 each (the guest and upstream sockets and a splice pipe each way),
256 on each DNS door plus 32 upstream queries, 256 on the packet door, and 64
idle upstream connections for the exit plus 64 for decrypted traffic. Agent
and port relays that callers open are not in that figure; each holds up to 6
more, the same way. systemd 240 and newer raise `fs.nr_open` to the kernel's
maximum at boot; never lower it below 4,096 × the claims that can fill their
doors at once on the node, which `max_running` bounds when set, plus
sandboxd's own share. Every armed claim and every warm VM also holds one
descriptor for its [boot door](#guest-reboots), whatever its egress policy.

Each record carries its syslog level, so alerting keys on systemd priority:
`journalctl -u sandboxd -p err` lists the errors and `-p warning` the
degradations. The one line an unparsable `SANDBOXD_LOG_LEVEL` prints before
the logger is up carries no level, so read it with `journalctl -u sandboxd` or
`systemctl status sandboxd`. With stderr off a terminal, as under this unit, the record
itself is one JSON object; a terminal gets the console format. `journalctl`
answers an empty range with `-- No entries --`, so a check that counts lines
reads one problem where there are none — count records (`-o json | wc -l`) or
test the output for emptiness.

Stopping sandboxd leaves VMs alive; the next start reconciles them. The unit's
`KillMode=process` is what guarantees it: systemd signals sandboxd alone, so a
VMM that cocoon could not move into its own scope outlives the stop instead of
dying with the service's cgroup. sandboxd starts no new `cocoon` command once
stopped and waits for the running ones, since a `cocoon` command outlives a
stopped sandboxd only until its next log line, and a hibernate cut short that
way leaves the guest paused. A save, hibernate or resize can take 26 minutes, hence
`TimeoutStopSec=27min`; stops normally take seconds. If sandboxd dies abruptly during
a capture instead, the next start holds that claim until the `cocoon` command has
exited, then settles it: with cocoon v0.7.7 or newer, a hibernate whose snapshot
landed stays hibernated and wakes from it, and any other capture resumes the guest, or marks the claim failed if it
does not answer within 30 minutes. Claimed
sandboxes are reaped when their TTL expires (default 5m, capped at 24h).

A snapshot save, hibernate, live-move capture, export, restore, clone or
live-move receive has 15 minutes. Once canceled, a save, hibernate or live-move
capture has 11 more to exit, since cocoon v0.7.6 or newer can take up to 10 to
exit after a cancel; an export, restore, clone or receive has 3. A `cocoon vm
resize` has the same 15 and 11, since cocoon lets its `e2fsck` and `resize2fs`
finish after a cancel. cocoon gives
the memory transfer itself 10 minutes, so a guest whose memory takes longer to
write or read fails in cocoon first. At most 8 saves, hibernates and live-move captures
run at once on a node. A save or hibernate copies the writable disk while the
guest is paused: a reflink takes milliseconds, but on a run dir without reflink
(ext4, tmpfs) it is a full copy of the copy-on-write disk. A call that
dials a guest gives up after 10 s, since a paused or wedged guest never answers,
and gets `502`. A started VM must answer silkd within a deadline, or the start
fails and the VM is destroyed: 5 s for a warm refill, 15 s for a clone on a
pool miss and a fork of a running sandbox, 60 s for a start
from an aged snapshot (a hibernate or archive wake, a checkpoint or
promoted-template claim, a fork of a hibernated sandbox), and 90 s for a cold
boot, a golden build and a `vmm_restart` cold restart. A live-move target gets
15 s too, but a miss only logs a warning and the sandbox stays, since its guest
already runs. A hibernate wake whose
guest misses its deadline is restored once more, and an archive wake cloned once
more, then [cold-booted](sandboxd-api.md#post-v1sandboxesidwake) from its disk,
so its probes can take up to 3.5 minutes.

### Dead VMMs and host restarts

With `cocoond_socket` set, the node follows `cocoon daemon`'s event stream
(`GET /v1/events` on that socket): the daemon watches every VMM through a
pidfd, so an exit reaches sandboxd within a daemon pass and a recycled PID
never reads as a live VMM. The node then lists cocoon's VMs only every 60 s as
a backstop for a dropped event (the daemon drops a subscriber's changes past
128 in one pass), and every 10 s while the stream is down (it
reconnects with backoff) or when no socket is configured. Each suspect is
then checked with a single-VM `cocoon vm inspect` under its lock; a warm VM
found down is destroyed and replaced. A warm claim takes no liveness check, so
one that lands before the eviction gets the dead VM: it answers 200, then 502
until `vmm_restart` acts on it. Measured on one host, the eviction follows the
VMM's exit by about 0.15 s with the stream and by up to 10 s without it, so set
`cocoond_socket` in production. A claim
whose VMM is gone — killed, crashed, or lost with the host — is handled per
`vmm_restart`. A VMM that exits because the guest powered off is treated the
same way. A claim whose lease has already lapsed is left to the reap, unless it
claimed `on_expire: archive`, which needs a running VM to archive:

| outcome | when | client sees |
|---|---|---|
| cold restart | `cold` (default), none-lane claim without volumes, within 3 restarts in 10 min | `restarts` +1 and `restarted_at` on the sandbox row, `vmm_exit` then `vmm_restart` usage events; a call before the next pass gets `502`, one during the boot waits for it, open relays see EOF and redial |
| failed | `none`, an egress-lane or volume claim, the VM record gone, the restart budget spent, or 3 failed boots | `failed: "<reason>"` on the row, `vmm_exit` then `vmm_failed` usage events (a boot whose guest setup failed adds its own `vmm_restart` and `vmm_exit`, or only `vmm_restart` if it is retried and its VM cannot be stopped, which leaves the claim billed as running), `409` from exec, relays, ports, hibernate, fork, checkpoint and promote |

A guest that stops answering inside a live VMM is caught from the data plane.
The claim is noted when an exec, an agent relay, a port forward or a preview
cannot connect to the guest's silkd, when an exec cannot write its request,
when a port forward or a preview ends, by its deadline or because its caller
left, before silkd answers it, when an exec ends the same way before silkd has
started the command, and when an agent relay's caller hangs up before silkd has
sent a byte on that connection. An agent relay whose upload silkd has stopped
reading is not a note: sandboxd is blocked writing to the guest and does not
see its caller leave, so that relay stays open until the VMM stops or the
claim is released, and a later call on a new connection is what notes the
claim. A port that nothing in the guest listens on, or a stream silkd closes or
answers with an error, is not a note. About 2 minutes
later the next pass probes the guest for up to 60 s, then once more for up to
15 s under the claim's lock. A guest that answers either probe is left alone. One that
answers neither, while cocoon still lists its VMM as running, has the VMM
stopped, and the claim is then handled as one whose VMM exited: a cold restart
or `failed`, by the rows above, with the same usage events and restart budget. A claim already past its
deadline is left to the reap, and a claim no caller dials is never probed.

A cold restart boots the claim's own copy-on-write disk: files the guest
synced survive, memory and processes do not. The claim's guest env entries
are written again and its egress proxy is re-armed; the instance-metadata
document is not kept, so re-send it when `restarts` moves. Every cold boot of a
claim's own VM (a cold restart, a hibernate or archived wake that cold-boots,
the wake of a failed claim, a resize) is journaled before its VM starts. When sandboxd stops before the boot answers, the next
start finishes it if the VM still runs: it records `vmm_restart`, writes the
guest env again and moves `restarts`. If the VM is stopped, the next start ends the span the boot
opened (`hibernate` for a hibernated claim, `vmm_exit` for a failed one) and
leaves the claim to liveness or its next wake. An archived wake that stops
before it commits leaves the claim archived and its clone to the next start's
stale-VM sweep. A failed claim keeps its VM and
disk until release or lease end (it is destroyed at expiry even with
`on_expire: archive`). `POST /v1/sandboxes/{id}/wake` cold-boots it and resets
the restart budget, except an egress-lane claim, a claim holding volumes or one
whose VM record is gone: those answer 409 and stay failed until release or lease
end. After a host restart the same rule applies to every
running claim whose VM record survived, so hibernated, archived and running
claims all come back; with `sync_claims` off a power loss can still lose the
journal itself. Cocoon keeps each VM's copy-on-write disk under its `run_dir`,
so a `run_dir` on tmpfs ([high-density pools](#high-density-no-network-pools)) loses every local disk
with the host: running claims then end `failed`, and hibernated ones cannot
wake. Cold restart is verified on the direct-boot (OCI) templates
this project ships; a cloudimg (UEFI) clone boots again without its per-clone
cidata, and no shipped pool uses one. Without the daemon stream the poll reads
`cocoon vm list`, whose liveness check needs a cocoon that verifies the VMM's
PID (cocoonstack/cocoon#274) to never read a recycled PID as a live VMM.

### Guest reboots

A `reboot` inside the guest does not end its VMM: the VMM boots the guest
again in place, so liveness sees nothing, and the guest comes back with an
empty `/run`. That loses the claim's env file and every volume mount, while
each volume's disk stays attached. The egress, SOCKS5, DNS and packet doors
and port relays keep working, since the VMM and its vsock socket stay, and
`tun0` asks the host again at boot. At each boot, before it serves, silkd
sends the kernel's boot id to its claim's boot door (`CID2:2054`, see
[silkd](silkd.md#boot-notice)). For a running claim whose recorded boot
differs, sandboxd writes the guest env entries again, mounts each mounted
volume again (one already mounted at its path from its device is left alone),
journals the new boot, and moves `restarts` and `restarted_at`. The remount
runs as a volume change: it waits for a running `PUT` or `PATCH` of the
claim's volumes, and a release cancels it. A release stops the host's calls
but not a guest `mount` that has already started, the same limit a live
`PATCH` has; the dirty marker of a writable volume then stays unless the
teardown confirms a clean unmount and the VM is removed. A volume whose
remount fails turns `pending` with a remount error in
[`GET /v1/sandboxes/{id}/volumes`](sandboxd-api.md#get-v1sandboxesidvolumes),
and a `PUT` of the same set retries the remount. Its hold and dirty marker
stay. A release unmounts whatever is mounted at a pending writable volume's
path, after the mounted volumes, so its writes are flushed, and always keeps
its marker: a mount at that path does not prove it is the volume's device. An
env write that fails does not skip the volumes. It records no usage event,
since the VMM never exited, and spends no restart budget. A guest that does
not answer the settle's probe
moves nothing: the notice stays pending and the settle is tried again up to
3 times, 30 s apart, then waits for the claim's next arm or notice. After the
retries are used up, an arm gets one more try while the same sandboxd keeps
the count, a claim adopted after a restart starts again at one try and 3
retries, and a fresh notice gets one try and 3 retries. A guest that answers
but whose env write or remount fails logs an error and stays running, and
`restarts` still moves. The instance-metadata document is not restored, so
re-send it when `restarts` moves.

A claim settles at most once every 30 s: notices inside that gap become one
settle when it ends, and the door waits a second after each notice it takes.
A notice that makes a live claim pending is journaled before its ack, and the
claim stays pending until a settle or a cold boot commits; a later notice for
a claim already pending changes only the boot id in memory. If that journal
write fails, the ack still goes out and the notice is lost if sandboxd stops
before its retry lands. A notice that reaches a claim mid-capture,
hibernated, archived or failed, and a settle that has not run by a sandboxd
restart or a move, run when the claim is served again: at adoption on the
next start, on a wake, when a move-in commits, or when a failed capture or
an abandoned hibernate leaves the guest running. A cold boot clears the
pending notice, since it restores the guest itself, and counts one restart.
During a liveness cold boot, one finished at startup, or the wake of a failed
claim, the old door still listens, and its notice only records the boot. A
wake that cold-boots (from hibernation or the archive) has no door listening
yet, so the VMM refuses its notice. A move-in serves the boot door before it
starts the moved guest. A notice for a released claim is dropped. One that
lands while a release's or a reap's journal write is still in flight is kept
on the claim in memory and acked before anything journals it; a release that
rolls back writes it with the restored claim and queues its settle, and a
reap that rolls back writes it and leaves it to the claim's next arm. The
remount skips a volume that is detaching after a failed detach and
leaves it to the detach retry. Guest root can dial the door, so forged
notices cost their own claim one settle per gap. Journal writes come from
three places: one when the claim turns pending, one per settle commit, and
one per volume whose remount fails; writes that land close together can share
one commit. A guest service that writes into a volume's mount path before the
remount writes to the root disk, and the mount then hides what it wrote.

silkd sends one notice per boot and never retries it. A reboot that
coincides with a sandboxd restart, or with a host transition of the same
claim (a hibernate or wake, a move, a release or reap that rolls back), may
go unseen, or, in rare cases, count once too high: an unseen reboot behaves
as before this change, with the env and mounts missing and restarts unmoved,
until the next reboot sandboxd sees.

### Maintenance

To empty a node for maintenance, [drain](sandboxd-api.md#post-v1drain) it
(root), poll `GET /v1/info` until `claimed` reaches zero (or let the leases
expire), then stop sandboxd; with `archive_failover`, `?evacuate=1` moves the
claims to the peers instead (see [evacuating a node](cluster.md#evacuating-a-node)).
To keep new claims off a node across restarts, [cordon](sandboxd-api.md#post-v1cordon)
it; a cordoned node still adopts existing claims, so to keep it empty after a
restart, drain it with `?evacuate=1` again. The [admission table](cluster.md#node-admission) compares the states.

### Cutting off a node

When a node may be compromised, cut it off from the outside; it does not have
to cooperate. The [cell contract](security.md#cells) makes this possible: every
backend and port admits only the cell's node addresses.

1. On every host the node reaches (the cell's other nodes, the database, the
   store endpoint, the `tun` exit), drop its address ahead of the rule that
   accepts established connections, then delete its connection-tracking
   entries (`conntrack -D -s <addr>`). A rule that only blocks new
   connections leaves the open ones working.
2. In PostgreSQL, end its sessions:
   `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE client_addr = '<addr>'`.
   With a role per node, also `ALTER ROLE <role> NOLOGIN`.
3. Disable its store key. With one key for the whole cell, rotate it instead.

The cutoff is done when:

- the drop rules count packets from the address;
- no host shows an established connection to it (`ss -tn dst <addr>`);
- no database session from it remains;
- it is missing from [`GET /v1/peers`](sandboxd-api.md#get-v1peers) on every
  remaining node.

For example, on a two-node test cell with the drop in an nft input chain at
priority -200, the node left `/v1/peers` after 6.6 s, the drop counter had
counted 40 packets, and no established flow to it remained. The bound grows
with cell size, because memberlist's suspicion timeout scales with log N, so
measure it for your cell. Keep the drop until the host is rebuilt: with the
drop lifted, the same node rejoined in 1.0 s.

Credentials copied off the host do not work from elsewhere, because the
backends admit the cell's addresses only. Rotate the cell's shared secrets
next.

### Rotating a cell's credentials

`mesh.cluster_key`, `preview_secret`, `meta_store` (and its DSN),
`checkpoint_store` and `egress_ca` change only at a restart. Nodes on old and
new shared secrets cannot work together: gossip splits, and a preview URL
signed on one fails on the other. Write the new values to every node of the
cell, then restart all of them at once. Preview URLs signed before the
rotation stop working. `api_token` and `operator_token` also change only at a
restart, but they rotate with rolling restarts instead (see below).

- Store keys from sandboxd's environment change only at the restart;
  credentials from an instance role refresh by themselves.
- Tenant tokens change through the [tenant API](sandboxd-api.md#tenants-v1tenants),
  with no restart.

The egress root is the exception: a restart does not update the trust store of
a guest that already exists. Follow the
[root rotation procedure](egress.md#https-interception): bundle the roots while
keeping the old intermediate, drain or recreate every old-root guest,
checkpoint, archive and promoted template, then switch to the new intermediate.
Replacing only an intermediate under the same root needs no drain.

#### Rotating `api_token` and `operator_token`

A node accepts both its current token and its `_next` token
(`api_token_next`, `operator_token_next`), and sends only its current
`api_token` on peer calls. Rotate the `operator_token` in four steps. Each
step completes on every node or client before the next one starts:

1. Roll every sandboxd with `operator_token_next` set to the new token.
2. Replace the token in every client that uses the operator token, and roll
   those clients. A client that reads its token only at start, such as the
   cocoonbox API, needs a rolling restart.
3. Roll every sandboxd with the two swapped: `operator_token` is the new
   token, `operator_token_next` the old one.
4. Roll every sandboxd with `operator_token_next` removed.

Rotate the `api_token` in the same four steps with `api_token` and
`api_token_next`; in step 2, update every tool that uses the root token. Peers
keep authenticating each other throughout: a node sends its current token, and
every node accepts its current or next token, so during step 3 a node that
already sends the new token reaches peers that still hold it as next, and the
other way around.

- A sandboxd restart keeps the node's VMs and claims: the shipped unit stops
  sandboxd alone, and the next start re-adopts them (see [running](#running)).
- The new token must differ from every other node token and from every tenant
  token. A node whose tenant file holds it refuses to start; the
  [shared tenant database](#shared-tenant-database) is checked only on tenant
  writes.
- With `mesh.cluster_key` set, the cluster digest covers `api_token` and a set
  `operator_token` but not the `_next` tokens, so only step 3 raises
  `sandboxd_config_digest_mismatch`, until every node has swapped.

### Recovering a cell

Treat the whole cell as compromised, not only the node that was cut off.

- Rebuild its hosts from clean images and give the cell new credentials.
- Re-promote operator templates from a source outside the cell, never from the
  cell's store.
- Do not trust the cell's checkpoints, archives or templates automatically;
  the tenant decides whether to restore its data.

### Disabling archive failover

Replicas and archive rows retire only through the registry. Before setting
`archive_failover` to `false`, set the affected pools' `replicate_seconds` to
`0` and restart with failover still on until the claims in `claims.json` carry
no `replica_ck`, `replica_pending` or `archive_pending`. Rows left behind are
not retired while failover is off, and turning it back on against them can
fence or drop a local claim that another node has adopted.

### Shared tenant database

With `meta_store` set, every node reads tenants from one PostgreSQL table
instead of its own `tenants.json`. Tenants are added, changed and removed
through `/v1/tenants` on any node.

- **Schema:**
  - sandboxd creates the table at boot when it is missing:

    ```sql
    CREATE TABLE IF NOT EXISTS sandboxd_tenants (
        name         text        PRIMARY KEY,
        token_sha256 bytea       NOT NULL UNIQUE DEFERRABLE INITIALLY DEFERRED CHECK (length(token_sha256) = 32),
        max_claims   integer     NOT NULL DEFAULT 0 CHECK (max_claims >= 0),
        egress_class text        NOT NULL DEFAULT '',
        updated_at   timestamptz NOT NULL DEFAULT now()
    );
    ```

  - Create it ahead with the same DDL when the node's role has no `CREATE` right.
  - Rows hold token hashes only, never a token.
- **Connection:**
  - Each node opens a pool for queries and one long-lived connection that
    runs `LISTEN sandboxd_tenants`.
  - The pool defaults to `max(4, CPUs)` connections; set `pool_max_conns` in
    the DSN (4 suffices) so a fleet stays within the database's
    `max_connections`.
  - Every other shared table a node opens adds a query pool of the same size:
    the pool set with a `cell`, the [archive registry](#shared-archive-registry) with `archive_failover`,
    the [move registry](#shared-move-registry) with a `cell` and `mesh.cluster_key`,
    the [tun address table](#shared-tun-address-table) with `tun` on a mesh node,
    and the usage table with `usage`. Count each in `max_connections`.
  - LISTEN needs a session-mode connection, so a connection pooler in front
    of the database must not run in transaction mode for that DSN.
  - A write runs in one transaction with a `pg_notify`.
- **Outage:** running claims, exec and egress keep working, and recovery needs
  no restart; [Tenants](cluster.md#tenants) has the rest.
- **Quota:** `max_claims` stays a per-node cap, read from the shared row.

### Shared pool set

With `meta_store.cell` set, the pool set applied through `PUT /v1/pools`
belongs to the node's cell rather than to the node: a `PUT` on any node of the
cell replaces the warm targets of every node in it. Each pool's `warm`,
`warm_max` and other targets apply per node, as they do with `pools.json`, so
every node of a cell runs the same targets. Nodes that differ in capacity or
attachment go in different cells. A caller that gives nodes different targets
— `Client.SetPoolsCluster` with per-node sets, or a controller that spreads a
replica count across nodes — needs nodes without a `cell`: in one cell its
per-node writes overwrite each other. Without `cell`, `meta_store` shares only
the tenant set.

- **Schema:** sandboxd creates the table at boot when it is missing; create it
  ahead with the same DDL when the node's role has no `CREATE` right:

  ```sql
  CREATE TABLE IF NOT EXISTS sandboxd_pool_sets (
      cell        text        PRIMARY KEY,
      config_seed text        NOT NULL DEFAULT '',
      pools       jsonb       NOT NULL,
      version     bigint      NOT NULL CHECK (version > 0),
      updated_at  timestamptz NOT NULL DEFAULT now()
  );
  ```

- **Writes:** a `PUT` commits the cell's row with a `NOTIFY` on
  `sandboxd_pool_sets`, then applies it on the node that took it. Every other
  node of the cell reloads the row on the notify and applies it, and also
  reloads it each time its listener reconnects, so a missed notify is caught
  up; a read that fails is retried every 5 s. A node applies a version only
  once and never an older one. A node the set does not fit, such as one
  without an egress attachment for an `egress` pool, logs a warning and keeps
  its pools, at runtime and at boot.
- **Boot:** a node applies the cell's row over the `pools` section of
  `config.json`. Until the cell's first `PUT`, nodes run their config pools,
  and a `pools.json` left from before the node joined the cell is ignored with
  a warning; `PUT` its set once to share it. A node with `meta_store` needs the
  database at boot, since both shared sets open it there. Each node still
  writes the set it applied to its `pools.json`, which it serves when the row
  read fails after the connection succeeds, and which it keeps if it leaves
  the cell.
- **Connection:** the pool set has its own query pool, idle between writes,
  and its own `LISTEN sandboxd_pool_sets` session, so each node holds two
  LISTEN sessions; count them in the database's `max_connections`.
- **Outage:** the applied pools keep serving and refilling; a `PUT` that
  cannot reach the database answers 503. Retry it: a `PUT` is a declarative
  replace, so a retry after a timeout that did commit changes nothing more.
- **Reverting** to config-owned pools is a `PUT` of the config pools; changing
  a node's `cell` takes a restart.

### Shared usage table

With `meta_store.usage: true`, each node also lands its usage journal in one
table, and root reads the events of every node of the cell through
[`GET /v1/usage`](sandboxd-api.md#get-v1usage) on any of them. It is off by
default, so an upgrade adds no table and no writes. The table holds raw events
only; computing durations or prices stays with the consumer.

- **Landing:** a background loop reads `usage.jsonl` and its `.1` backup every
  5 s and lands the lines it has not landed yet, up to 1000 per transaction,
  until it catches up. The journal append is unchanged, so a claim, release,
  hibernate or wake never waits on the database.
- **Node:** rows carry the node's mesh `node_id` (its `bind` when unset), or
  its host name without a mesh. The name must be unique within the cell. Keep
  the name stable: a renamed node lands its whole journal again under the new
  name.
- **Schema:** sandboxd creates the table at boot when it is missing; create it
  ahead with the same DDL when the node's role has no `CREATE` right:

  ```sql
  CREATE TABLE IF NOT EXISTS sandboxd_usage (
      cell        text        NOT NULL,
      cursor      bigint      GENERATED ALWAYS AS IDENTITY,
      node        text        NOT NULL,
      line_sha256 bytea       NOT NULL,
      t           timestamptz NOT NULL,
      ev          text        NOT NULL,
      id          text        NOT NULL,
      vm          text        NOT NULL DEFAULT '',
      key         text        NOT NULL DEFAULT '',
      template    text        NOT NULL DEFAULT '',
      net         text        NOT NULL DEFAULT '',
      size        text        NOT NULL DEFAULT '',
      tenant      text        NOT NULL DEFAULT '',
      deadline    timestamptz,
      volumes     text[],
      volumes_rw  text[],
      children    text[],
      ref         text        NOT NULL DEFAULT '',
      upstream    text        NOT NULL DEFAULT '',
      secret      text        NOT NULL DEFAULT '',
      tx          bigint      NOT NULL DEFAULT 0,
      rx          bigint      NOT NULL DEFAULT 0,
      PRIMARY KEY (cell, cursor),
      UNIQUE (cell, node, line_sha256)
  );
  CREATE INDEX IF NOT EXISTS sandboxd_usage_node ON sandboxd_usage (cell, node, cursor);
  CREATE INDEX IF NOT EXISTS sandboxd_usage_tenant ON sandboxd_usage (cell, tenant, cursor);
  CREATE INDEX IF NOT EXISTS sandboxd_usage_t ON sandboxd_usage (cell, t);
  ```

- **Columns:** the [journal line](sandboxd-api.md#usage-journal-usagejsonl)'s
  keys, with an absent key as `''`, `0` or `NULL`, plus `cell` (`''` without
  one), `node` and `line_sha256`, the SHA-256 of the line. `t` keeps
  microseconds, and a NUL in `ref` lands as U+FFFD.
- **At most once per line:** `(cell, node, line_sha256)` is unique, and a
  land skips a line whose digest already landed for its node, so no journal
  line lands twice. The node's newest row (by `cursor`) is its resume point:
  at boot and after a failed land, the node reads that row's `line_sha256`
  and resumes after that line in
  `usage.jsonl.1` or `usage.jsonl`. When neither file holds the line any
  more (a crash lost a journal tail the node had already landed, or the
  journal was reset), the node resumes after the line of its oldest row when
  a file still holds it, else reads both files from the start, and lands only
  the lines not landed yet. A restart, a retry or a commit whose reply was
  lost therefore lands no line twice. Two byte-identical lines of one node
  (same nanosecond `t` and fields) land once. A line that does not decode is skipped with
  a warning, and a last line without its newline waits for it. A line a
  crash cut short stays a line of its own: the node ends it with a newline
  when it opens the journal, so the first event after the restart is whole,
  and the next append ends a line a short write (a full disk) cut off.
- **Order:** a cell's lands commit one at a time under a transaction-scoped
  advisory lock, so `cursor` grows in commit order and a reader that pages by
  cursor never skips a row that commits later. A node lands its lines in
  journal order, so its rows follow that order by `cursor`. A backfilled row
  gets a newer cursor than rows with a later `t`.
- **Connection:** the table has its own query pool, sized like the others (see
  [shared tenant database](#shared-tenant-database)), and no LISTEN session.
  The node lands on one connection at a time; `GET /v1/usage` reads take
  more.
- **Outage:** claims and the journal carry on; the node logs one warning,
  retries every 5 s, and backfills when the database returns. A clean stop
  lands the journal once more after it flushes the claims. Nothing is lost
  while the unlanded lines are still in `usage.jsonl` or `usage.jsonl.1`, so
  an outage loses lines only after the journal rotates twice past the last
  landed one (1 GiB each); the node no longer holds those either, and logs a
  warning when it resumes. The journal grows about 120 bytes per egress
  connection with `egress_usage_bytes` on, and about 100 bytes more per egress
  decision with `egress_usage_events` on, so a node writing 1 MB/s rides out
  at least 17 minutes. Lands commit one at a time
  per cell (see Order), so when a cell's nodes together write faster than
  that, the backlog grows until it rotates out. A node needs the database at
  boot, like the other shared tables.
- **Retention:** without `meta_store.usage_retention_hours`, sandboxd never
  deletes a row. With it, each node deletes only its own rows (its `cell` and
  `node`), once an hour starting an hour after boot, between two lands. In
  `cursor` order, it takes its leading rows whose `t` is older than the
  retention, keeps the last of them as its floor, and deletes the rest. Its
  newest row, the resume point, is never deleted. A row whose `t` is older
  than that of a row before it stays until that row ages out.
  - **Re-ship:** when the journal no longer holds the newest row's line, the
    node resumes after the floor's line instead of at the journal's start, so
    a deleted line never lands again. Before each prune the node fsyncs
    `usage.jsonl`, then `usage.jsonl.1`, and skips that hour's prune when a
    sync fails, so a host crash that drops the journal's unsynced tail keeps
    the floor's line. When neither file holds it, the journal has rotated
    past every deleted line too, and reading it from the start lands no
    deleted line.
  - **Cost:** each statement reads at most the next 1001 of the node's rows
    by `cursor` through the `sandboxd_usage_node` index, deletes at most 1000
    of them through the primary key, and holds row locks only on those rows
    (a few milliseconds each). The sweep ends at the first statement that
    deletes fewer than 1000 rows, so it runs one statement per 1000 rows it
    deletes, plus one: the first sweep after turning retention on deletes the
    backlog, later sweeps about an hour of the node's rows. The node lands
    nothing while its own sweep runs (both run in one loop; the journal keeps
    the lines, and they land when the sweep ends), several seconds per
    million rows deleted. Other nodes' lands and `GET /v1/usage` reads do
    not wait on it.
  - **Consumers** must page within the retention (see
    [`GET /v1/usage`](sandboxd-api.md#get-v1usage)). A backlog a node lands
    after being cut off for longer than the retention loses its rows older
    than the retention at the node's next sweep, possibly before a consumer
    reads them. Copy rows elsewhere before they age out when you need them
    longer.
  - Do not delete a running node's rows with an external job: it can run
    while the node re-ships, and the node then lands the deleted lines again.
- **Renaming** a node, or moving it to another cell, starts it with no rows:
  the node lands what its journal still holds again under the new name.
  Rows under a name no node ships any more (a renamed, moved or retired
  node) are never pruned. Delete them by hand (`DELETE FROM sandboxd_usage
  WHERE cell = … AND node = …`) once consumers have read them; no node
  lands them again unless a node takes that name again.
- **Renaming a cell** without that re-land: stop every node of the cell,
  change `cell` in one transaction in every cell-scoped table
  (`sandboxd_usage`, `sandboxd_archives`, `sandboxd_nodes`,
  `sandboxd_pool_sets`, `sandboxd_moves`, `sandboxd_tun_addrs`), then start
  the nodes with the new `meta_store.cell`.

### Shared archive registry

With `archive_failover`, each node keeps its archive and replica rows in
`sandboxd_archives` and its [node lease](cluster.md#node-lease) in
`sandboxd_nodes`, scoped by `meta_store.cell`.

- **Schema:** sandboxd creates the tables at boot when they are missing; create
  them ahead with the same DDL when the node's role has no `CREATE` right:

  ```sql
  CREATE SEQUENCE IF NOT EXISTS sandboxd_archives_epoch;
  CREATE TABLE IF NOT EXISTS sandboxd_archives (
      cell         text        NOT NULL,
      id           text        NOT NULL,
      tenant       text        NOT NULL DEFAULT '',
      token_sha256 text        NOT NULL,
      owner        text        NOT NULL,
      epoch        bigint      NOT NULL CHECK (epoch > 0),
      consumed     boolean     NOT NULL DEFAULT false,
      checkpoint   text        NOT NULL,
      deadline     timestamptz,
      claim        jsonb       NOT NULL,
      updated_at   timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (cell, id)
  );
  CREATE TABLE IF NOT EXISTS sandboxd_nodes (
      cell        text        NOT NULL,
      node        text        NOT NULL,
      lease_until timestamptz NOT NULL,
      PRIMARY KEY (cell, node)
  );
  ```

### Shared move registry

With `meta_store.cell` and `mesh.cluster_key`, each node keeps its
[live-move](cluster.md#moving-a-running-claim) records in `sandboxd_moves`,
whether or not `move_concurrency` is set.

- **Schema:** sandboxd creates the table at boot when it is missing; create it
  ahead with the same DDL when the node's role has no `CREATE` right:

  ```sql
  CREATE SEQUENCE IF NOT EXISTS sandboxd_moves_epoch;
  CREATE TABLE IF NOT EXISTS sandboxd_moves (
      cell       text        NOT NULL,
      id         text        NOT NULL,
      from_node  text        NOT NULL,
      to_node    text        NOT NULL,
      state      text        NOT NULL CHECK (state IN ('pending', 'final', 'committed', 'started', 'aborted')),
      epoch      bigint      NOT NULL CHECK (epoch > 0),
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (cell, id)
  );
  ```

### Shared tun address table

A mesh node with a `tun` block draws its claims'
[overlay addresses](advanced-network.md#host-side) from `sandboxd_tun_addrs`,
one set per `meta_store.cell`.

- **Schema:** sandboxd creates the table at boot when it is missing; create it
  ahead with the same DDL when the node's role has no `CREATE` right:

  ```sql
  CREATE SEQUENCE IF NOT EXISTS sandboxd_tun_addrs_cursor;
  CREATE TABLE IF NOT EXISTS sandboxd_tun_addrs (
      cell         text        NOT NULL,
      address      text        NOT NULL,
      claim        text        NOT NULL,
      allocated_at timestamptz NOT NULL DEFAULT now(),
      released_at  timestamptz,
      seen_at      timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (cell, address)
  );
  CREATE UNIQUE INDEX IF NOT EXISTS sandboxd_tun_addrs_claim ON sandboxd_tun_addrs (cell, claim) WHERE released_at IS NULL;
  ```
- **Reconcile:** every node stamps `seen_at` on the addresses of the claims it
  holds once an hour, reserving again one released while it still held it, and
  logs a held address another claim took; a node adopting an archived claim
  stamps its address before it takes the row. Any node releases an address
  neither stamped nor allocated for a day, rechecked in the release itself,
  unless an unconsumed [archive row](#shared-archive-registry) names its claim,
  so an address a crash or a lost release left behind returns to the pool after
  its reuse window.

### Reloading the config

`kill -HUP <sandboxd pid>` or a root `POST /v1/config/reload`
([API](sandboxd-api.md#post-v1configreload)) re-reads `config.json`,
validates it with the same code as boot, and applies the reloadable settings
all at once or not at all. Every field falls into one of three classes:

- **Reloaded**:
  - per pool: `egress`, `warmup`, `capture_trim`, `storage`, `reader`, `egress_upstream_env`, `tun`, for existing keys and for keys new in the file;
  - `tun`: `exits`, `mtu`, `port` and `limits`; its `subnet`, `listen`, `vni`, `senders` and `reuse_after_seconds`, and adding or removing the block, need a restart;
  - `egress_classes`: each class's `egress` and `egress_upstream_env`;
  - node-wide: `egress_internal_allow`, `secrets`, `egress_upstream`, `egress_usage_bytes`, `egress_usage_events`, `egress_usage_interval_seconds`, `egress_conn_rate`, `disk_reserve`, `memory_limit`, `max_claims`, `max_running`, `move_concurrency`, `max_fork_count`, `release_delay_seconds`, `vmm_restart`, `sync_claims`, `checkpoint_ttl_hours`, and the unpooled defaults `idle_hibernate_seconds`, `archive_after_seconds` and `archive_delete_after_seconds`.
- **Left to their API**: a pool's targets (`warm`, `warm_max`, idle and archive
  durations) belong to `PUT /v1/pools`. A reload never changes them and lists
  them as `ignored`. A pool key new in the file gets its settings at once and stays
  at no warm VMs until `PUT /v1/pools` names it.
- **Restart only**: every other field. A reload that changes one is refused
  with the field names, and nothing applies. A cell's shared credentials are
  all in this class:
  `api_token`, `api_token_next`, `operator_token`, `operator_token_next`,
  `mesh` (with `cluster_key`), `preview_secret`, `meta_store`,
  `checkpoint_store` and `egress_ca`. See
  [rotating a cell's credentials](#rotating-a-cells-credentials).

Effects on what already runs:

- **Egress changes** reach live claims on their next request or connection;
  open tunnels keep their path, and a live [tun](advanced-network.md) flow
  keeps its first packet's verdict. A reload that removes the pool policy live
  claims still use, by dropping the pool's entry or its `egress` block, is
  refused with the pool and the claim count: keep the entry until those claims
  are released. A claim whose tenant class a reload removes is denied
  everything. A claim armed while it had no policy has no egress proxy, so a
  policy a reload adds reaches it only after a release or a wake. A restart
  cannot refuse, so it logs a warning for each pool whose live claims have no
  policy and reach nothing, on a node that still holds any egress policy.
- **Armed once per claim**: the SOCKS5 door (`socks5`), the DNS door (`dns`),
  `egress_usage_bytes`, `egress_usage_interval_seconds` and `tun.limits` apply
  to claims armed after the reload.
- **Tun**: new `tun.exits` and `tun.port` reach live packet streams on their
  next packet and `tun.mtu` at the guest's next hello. A pool whose `tun`
  turns off loses its live packet streams at once; a pool whose `tun` turns
  on gives an overlay address to claims made after the reload.
- **Claim caps**: a lower `max_claims` or `max_running` refuses new claims, and
  a lower `max_running` refuses wakes, until the count falls under it. It stops
  nothing that runs. A lower `move_concurrency` refuses new moves the same way
  and stops no move in flight.
- **Later events only**: `max_fork_count` applies to the next fork,
  `release_delay_seconds` to the next release, `vmm_restart` to the next VMM
  exit and `sync_claims` to the next commit. A new `archive_delete_after_seconds`
  sets the deadline of claims archived after the reload; a deadline already set
  stays.
- **Idle defaults**: a new `idle_hibernate_seconds` or `archive_after_seconds`
  applies to the node's unpooled claims at the next 5 s sweep, those already
  running included, so a lower value can hibernate many at once.
- **Checkpoint TTL**: `checkpoint_ttl_hours` applies at the next hourly sweep, so
  a lower value deletes what is now past it. It is part of the cluster digest:
  nodes report a config mismatch until every node has reloaded the same value.
- **Golden rebuilds**: a change to a key's `warmup` or `storage`, or turning
  its interception on or off, retires that key's golden and destroys its warm
  VMs, so the next clone carries the new settings. Live claims and their VMs
  are untouched. A golden that was building during the reload is discarded
  and rebuilt.
- **Interception**: turning `intercept` on is refused for a key this node
  pools or holds a live claim of (its guests do not trust the CA) and on a
  node that loaded no `egress_ca` at boot. Templates and checkpoints of the
  key, captured here or elsewhere, do not trust the CA either and the reload
  does not check for them, so turn interception on under a new pool key.
  Changing which hosts an already-intercepting pool intercepts reloads
  normally.
- **Environment values**: `value_env` and `egress_upstream_env` name variables
  in sandboxd's own environment, which only a restart changes. A reload can
  point at a different variable, but only one that was already set when
  sandboxd started.

A reload that changes a setting writes an `op:"config_reload"` audit record listing what
changed. Each node reloads its own file; on a cluster, distribute the file and
reload every node.

## Verifying a node

```bash
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:7777/v1/info | jq .
```

The repository's `scripts/sandboxd-e2e.sh` runs the full loop on a real node
with cocoon and a silkd-baked template image (golden build → warm pool → claim
tiers → the complete verb smoke, files/session/find/replace/watch/git/pty →
reap → restart reconcile):

```bash
TEMPLATE=rt:24.04 scripts/sandboxd-e2e.sh
```

Set `BRIDGE=<dev>` to include the egress lane: it adds an egress pool and a
smoke step that claims from it. A plain `ip link add br0 type bridge` with no
uplink is enough, since the step needs a NIC, not a network. On a node without a Go
toolchain, point `SANDBOXD_BIN`, `DEMO_BIN`, and `SMOKE_BIN` at prebuilt
binaries.

To include the read-only volume proof, put a nonempty `volume-e2e.txt` in the
filesystem image and run `VOLUME_IMAGE=/srv/datasets/imagenet.img
scripts/sandboxd-e2e.sh` (the path must be absolute). The script verifies two
concurrent mounts, read-only enforcement, warm-pool consumption, and an
unchanged source checksum. On a node using prebuilt binaries, also set
`VOLUME_SMOKE_BIN` beside `SANDBOXD_BIN`, `DEMO_BIN`, and `SMOKE_BIN`.

Add `VOLUME_RW_IMAGE=/srv/datasets/scratch.img` (a second, writable image) to
also run the writable leg: a durable write across release, second-writer
exclusion, and a clean read-only claim afterward. `VOLUME_LIVE=1` adds the live
volume leg on cocoon v0.7.2 or newer.

### Acceptance drivers

The bare-metal drivers live under `e2e/cmd/`, and a script in `scripts/` runs
some of them on a node:

| driver | proves | script |
|---|---|---|
| `demo`, `smoke` | claim tiers and the verb surface | `sandboxd-e2e.sh` |
| `volumesmoke` | shared read-only, writable, and live volumes | `sandboxd-e2e.sh` |
| `meshsmoke` | template routing on a two-node mesh without a shared checkpoint store, because [a shared store resolves templates locally](cluster.md#templates-on-a-cluster) | |
| `crossnode` | a checkpoint claimed on another node through the shared store | |
| `demo -proof` | a cold claim, by the guest's own clock | |
| `lifecycle` | idle → hibernate → archive → wake | `archive-e2e.sh` |
| `egresssmoke` | guarded egress on either lane | `egress-e2e.sh` |
| `sockssmoke` | the SOCKS5 door | `socks-e2e.sh` |
| `credsmoke` | HTTPS interception and claim credential injection | `credentials-e2e.sh` |
| `portsmoke`, `guestserver` | the guest-port relay; `guestserver` is its guest listener | `port-e2e.sh` |
| `androidsmoke`, `browsersmoke` | the android and browser flavors | |
| `pullbench`, `rpcbench` | performance measurements; `pullbench -push` times uploads | `bench.sh` |
| `sdk/python/e2e.py`, `sdk/openai/e2e.py`, `sdk/langchain/e2e.py` | the Python SDK and its two adapters against a real node | |

`scripts/bench.sh` is the published [benchmark](benchmarks.md#reproduce)
procedure and `scripts/boot-bench.sh` times the boot phases.

## TLS for SDK clients

sandboxd serves plain HTTP behind a TLS-terminating proxy. Configure a stable
client origin on **every node** reachable through that proxy:

```json
{
  "listen": ":7777",
  "advertise_addr": "node-a.internal:7777",
  "client_advertise": "https://node-a.sandbox.example.com"
}
```

The mesh gossips both addresses. Client-facing owner replies, claim/template/
checkpoint redirects, and peer discovery use `client_advertise`. Checkpoint
probing, healing, deletion broadcasts, and preview forwarding continue to use
`advertise_addr` over internal HTTP. When `client_advertise` is unset, direct
HTTP deployments keep their existing address behavior. Configure all cluster
members before using external clients; a member without a client origin still
advertises its internal address to clients. Internal SDK users must also be
able to reach the configured client origins.

One proxy can serve the whole cluster, but each owner origin must route to
one particular node. An entry load balancer may choose any node for the initial
claim; a shared random-balancing owner origin cannot route later agent and
release requests to the owning node. Unlike Preview URLs, the SDK API does not
forward arbitrary sandbox requests between nodes.

Caddy reference configuration (node B uses the corresponding hostname and
internal upstream):

```caddyfile
node-a.sandbox.example.com {
    reverse_proxy node-a.internal:7777 {
        transport http {
            versions 1.1
        }
    }
}

node-b.sandbox.example.com {
    reverse_proxy node-b.internal:7777 {
        transport http {
            versions 1.1
        }
    }
}
```

For a private development CA, add `tls internal` to each site and provide
Caddy's root certificate to both SDKs using the
[TLS client settings](sdk.md#https-endpoints). For public DNS names, Caddy can
manage the certificates. Keep the upstream listeners and mesh private.

The edge must pass HTTP/1.1 `Connection: Upgrade`, `Upgrade: silkd`, and the
101 response, then relay both byte streams without response buffering. A
WebSocket-only upgrade allowlist is insufficient. Agent connections must not
negotiate HTTP/2. Configure stream/idle timeouts to exceed the longest relay;
Caddy's default stream timeout is unlimited. Configuration reloads may close
active streams; set `stream_close_delay` when reloads need a drain window.
The Upgrade tunnel does not need `flush_interval -1`.

The pinned Caddy integration runs both SDKs against two real sandboxd HTTP
handlers and relays (with a fake VM/guest), with an unreachable internal owner
address. It checks redirects, lookup, exec, port forwarding, half-close,
release, and certificate rejection:

```bash
cd e2e
CADDY_BIN=/path/to/caddy GOWORK=off go test -race -run TestCaddyTLSCluster -v .
```

For hardware acceptance, run the same SDK sequence from outside the node
network, including a guest HTTP server through `proxy_port`, and confirm an
A-to-B claim never dials B's internal address. A client-side TLS bridge alone
does not translate returned owners or redirects; use it only when every
returned endpoint is deliberately mapped through a local bridge.

## Preview URLs

`preview_listen` starts a second HTTP server that serves a sandbox's guest
HTTP port under a signed, expiring shareable URL; a node that cannot bind it
exits. The whole mechanism is in sandboxd:

- **Minting** (`sb.PreviewURL(ctx, port, ttl)`): the owner node signs a token
  embedding `{id, port, owner, exp}` with `preview_secret`; the URL's
  life is clamped to the claim's lease.
- **Serving**: any node's preview listener verifies the token (no shared
  state), then reverse-proxies to the guest port over the relay if it owns
  the sandbox, or forwards over HTTP to the owner node's `advertise_addr`
  otherwise; the guest sees the browser's `Host` either way. A released
  sandbox is gone from the claim map, so its URL stops resolving —
  revocation is the liveness lookup, not a list.
- **Early replies**: a reply the guest app sends before it has read the whole
  request body, such as an early refusal of an upload, is relayed whole without
  waiting for the rest of the upload, whether the client goes on sending or
  stops. One client still waits: an upload sent with `Expect: 100-continue`
  that pauses after the node asked for the body gets the reply only when it
  sends more of the upload or closes, unless the reply is short and declares
  its length. The reply carries `Connection: close`, and the node stops
  relaying the upload when the reply ends. It then reads at most 256 KiB more
  of the upload (none when more than 256 KiB of a declared length is unread)
  and closes the connection; a client that stops sending inside that window
  and keeps its socket open holds the connection until it closes it. Two cases
  can still truncate such a reply: a guest that closes its connection with
  part of the upload unread, where the reset can overtake the reply; and a
  client that reads nothing until it has written its whole upload, when the
  reply does not fit its receive buffer and more than about 256 KiB of the
  upload is still unread by the node.
- **The public entry point is a commodity dumb proxy.** Because any node
  can accept and forward, front the nodes with whatever terminates TLS and
  round-robins: a cloud HTTPS load balancer with a managed wildcard cert
  (GCP/AWS) in production, or a plain nginx/Caddy for self-hosting. It
  understands nothing about tokens — not sandboxd's code. Dev and e2e hit
  `preview_listen` directly over HTTP.
- **Sharing scope**: a preview URL is a bearer link, and its token payload
  (sandbox id, port, owner `advertise_addr`) is readable by whoever holds
  it — keep `advertise_addr` off browser-routable networks. All URLs under
  one `preview_advertise` share one browser origin, so different claims'
  apps are same-origin to the browser; workloads needing browser-side
  isolation need per-sandbox subdomains on the fronting proxy.
- **Credentials**: the proxy drops `Cookie` and `Authorization` from each
  request, so a guest app that needs them cannot authenticate a browser through
  a preview URL. It drops `Service-Worker-Allowed` from each response, so a
  guest's service worker cannot claim a scope beyond its own preview path.
- **Health**: `GET /healthz` on `preview_listen` answers 200 `ok`, for the load
  balancer's check.

## Boot contract

`sandbox-init` is `/init` in the boot artifact's initramfs. cocoon builds the
kernel cmdline, and `sandbox-init` consumes these keys:

| cmdline key | meaning |
|---|---|
| `cocoon.layers=a,b,…` | EROFS layer disks resolved from virtio-blk serials (or `/dev/vdX` paths, as the Firecracker lane passes them), lowerdir order |
| `cocoon.cow=x` | writable ext4 COW disk (same resolution rules) |
| `cocoon.timeout=10` | wait budget for the whole disk set, seconds (NIC MACs get a fixed 200 ms) |
| `cocoon.hostname=h` | set via `sethostname(2)` before handoff |
| `ip=addr::gw:mask:host:ethN:off[:dns0[:dns1]]` | cocoon CNI static config: persisted as a MAC-matched networkd unit in the new root (not applied in the initramfs); absent → the image's DHCP fallback covers the NIC |
| `sandbox.init=/path` | handoff target, default `/sbin/init` |
| `sandbox.debug=1` | fatal errors drop to `/bin/sh` (debug initramfs) instead of poweroff |
| `sandbox.trace=1` | emit one pre-handoff line with per-phase µs timings |

The pinned kernel builds no 8250 UART, so on cocoon's Firecracker lane
(`console=ttyS0`) the trace line, the debug shell and the fatal-error
message all go nowhere; they are visible on the Cloud Hypervisor lane's
virtio console.

`boot=cocoon-overlay` is ignored. Everything cocoon passes today keeps
working — images built here boot with an unmodified cocoon.

The kernel's config in `boot/kernel/` is a fragment. On amd64 it merges over
`x86_64_defconfig` + `kvm_guest.config`; on arm64 it merges over `defconfig`,
then `sandbox-arm64.config`.

## Development

The parent workspace's `go.work` includes the repository's Go modules, which is
why the Makefile forces `GOWORK=off`: CI has no workspace, and a workspace build
resolves sibling checkouts instead of the pinned versions. silkd's integration
tests spawn real processes; run them in a Linux container too (`docker run
rust:1 … cargo test`) before touching platform-sensitive paths, since a macOS
green alone has hidden Linux-only breakage before. `make boot` downloads the
kernel tarball from kernel.org; set `KERNEL_MIRROR=…` when those tarball paths
404 locally.
