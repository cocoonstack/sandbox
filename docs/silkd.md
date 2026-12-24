# silkd

silkd is the in-guest product daemon: a Rust binary baked into every
template image, listening on guest vsock port 2048 (`SILKD_PORT` overrides
the port) for the host only — a peer with any other vsock CID is refused —
and started at sysinit in parallel with boot. It is what actually
"runs something" inside a sandbox; sandboxd relays SDK connections to it
byte-for-byte. Reaching silkd is the
claim-readiness signal — a claim returns only once silkd answers. A
[reader VM](deploy.md#reading-sleeping-claims-without-waking-them) runs a
second copy, the claim's own, chrooted into a read-only view of the claim's
filesystem on vsock port 2051.

Most users never speak the protocol directly — the [Go SDK](sdk.md) and
[Python SDK](sdk-python.md) cover every verb except `info` and
`tun_up`/`tun_down`/`resume`, which sandboxd sends (`resume` only to the guest of a [Windows template](deploy.md#windows-templates)). This page is the wire
reference for other clients and for debugging.

## Protocol

Newline-delimited JSON frames, **RPCs back to back on one connection**. A
request frame, tagged `"op"`, opens an RPC; the server streams response
frames tagged `"type"` until a terminal one (`exit`, `done`, or `error`),
then reads the next request on the same connection. `stdin`, `stdin_close`,
`data` and `data_end` frames are input for the RPC in flight: after its
terminal frame they are dropped, and a request frame sent while a streaming
RPC still runs ends that RPC's input and is served after it, except in the
upload of `fs_write` or `fs_push`: there a request frame before `data_end`
fails the upload with `bad_request` and is dropped. A client may close
after any terminal frame. A frame that does not parse is answered with
`bad_request` and, outside an upload, closes the connection. Binary payloads ride base64 in `data`
fields. Frames are capped at 8 MiB; requests carry `"v": 1` and unknown
fields are ignored (the forward-compatibility story).

Sessions and detached processes are server-side state addressed by id — a
dropped connection loses nothing (`attach` resumes). A foreground `exec` is
bound to its connection, but silkd learns of a drop only when a write to the
client fails: a child that is producing output is killed with its process group and its pid freed, a
silent one runs to completion — which is why the SDKs' `Run`/`run` answer a
canceled ctx or a timeout with a `kill` of the pid `started` reported. The other
connection-bound verbs are `fs_watch`, `pty_open`, `lsp_request`, and
`port_forward`. `git_clone`, `git_pull` and `git_push` are bound too, and silkd
watches their connection while git runs: when it ends, git's process group
gets SIGTERM, and SIGKILL if git has not exited and closed its output 10 s
later. silkd does not follow a process a hook left behind. git removes a clone
it was still fetching; a clone interrupted during its checkout, or killed,
keeps its directory, and the caller removes it before sending the clone again.

The authoritative wire contract is the shared fixture corpus in
`protocol/wire/fixtures/v1`: the Go suite round-trips every fixture, Rust parses the requests and round-trips the responses, and the
Python suite round-trips the request frames and checks that each response
decodes to the fixture's `type` tag and `data` — a frame the Rust or Go side
cannot parse fails CI.

## Verbs

| group | ops | response flow |
|---|---|---|
| exec | `exec {argv, cwd?, env?, user?, detach?, session?}` | `started{pid}` → `stdout/stderr{data}`… → `exit{code}`; the client may stream `stdin{data}` / `stdin_close`. `detach` returns after `started`; the process keeps a bounded output ring for later `logs`/`attach` and leaves the table 5 minutes after it exits, after which its pid answers `not_found`; not combinable with `session`. With `session` only `argv` is used — `cwd`, `env`, `user` and `stdin` frames are ignored (the session owns them, and its commands read `/dev/null`) — no `started` is sent, and stderr arrives merged into `stdout`. A child's environment is cleared to `PATH`, `TERM` and the lane's proxy variables, then the [claim env](#claim-env), then `env`; `HOME` and `USER` are set only with `user`, after `env`, so they override it |
| procs | `ps` / `kill {pid, signal?}` / `attach {pid}` / `logs {pid}` | `ps` answers one `procs{procs}` frame, `kill` sends `signal` (default 9, SIGKILL) to the process group the pid leads (every exec and pty runs in its own; on a kernel before 6.9, only until the pid itself exits) and answers a bare `done`; `logs` replays `stdout/stderr{data}`…, adds `exit{code}` once the process has exited, and closes with `done`; `attach` replays and follows `stdout/stderr{data}`… to `exit{code}`. Handles are guest pids; any connection can list, signal, replay, or re-attach live |
| sessions | `session_create {id?, cwd?, env?}` / `session_list` / `session_rm {id}` | `session_created{id}` / `sessions{sessions}` / `done`. A session is a real persistent bash; `exec` with `session` runs inside it. Idle sessions are reaped after 30 minutes |
| fs | `fs_write {path, mode?}` (+`data`/`data_end` frames) / `fs_read` / `fs_list` / `fs_stat` / `fs_mkdir {parents?}` / `fs_rm {recursive?}` / `fs_rename {from, to}` | `fs_read` streams `data{data}`… → `done` for a regular file and answers `bad_request` for a directory, device or FIFO, `fs_list` streams 4096-entry `entries{entries}` batches → `done`, `fs_stat` answers one `stat{info}`, and the mutating verbs terminate with `done`. Streaming runs both directions; write commits atomically via temp+rename and inherits an overwritten file's mode and, under root, its owner |
| tree | `fs_push {dest}` (+tar as `data` frames) / `fs_pull {path}` | whole trees as tar streams through the guest tar: `fs_pull` streams `data{data}`… → `done`, `fs_push` terminates with `done` |
| search | `fs_find {path, pattern, glob?}` → `match{file, line, content}`… → `done` / `fs_replace {files, pattern, replacement}` → `replaced{file, replacements}`… → `done` | regex as data, no shell quoting; `glob` is anchored `*`/`?` wildcards over file names; find skips non-UTF-8 and >8 MiB files and the symlinks it meets below `path`, and replace skips the same 8 MiB bound with a zero count. One match whose frame would pass the 8 MiB cap ends the find with an `error`. Replace is atomic per file, not per list, and writes a symlink it is given as a regular file in its place: it stops with an `error` at the first missing, unreadable or non-UTF-8 file, and the files before it stay rewritten |
| watch | `fs_watch {path, recursive?}` | `ready` once armed (events after it are guaranteed captured, except under a directory whose own watch failed, which is skipped), then `event{kind, path}` until the client disconnects or sends another request, which ends the watch with no terminal frame; a watcher failure, the watch limit, or a kernel or delivery-queue overflow arrives as a terminal `error` instead of silently losing events; a directory the watcher cannot watch for any other reason is skipped, and events under it are not reported |
| pty | `pty_open {cols, rows, cwd?, env?, user?}` / `pty_resize {pid, cols, rows}` | `pty_open` answers `started{pid}`, then a shell under a pseudo-terminal: output as `stdout` frames, input as `stdin` frames, `exit{code}` terminal; `pty_resize` answers `done`. PTYs register in the proc table like any exec. A client that disconnects hangs the shell up (SIGHUP, so it hangs up its jobs, as a closed ssh session does), and a shell still alive 2 s later is killed after silkd hangs up its remaining jobs itself |
| git | `git_clone {url, path, branch?, depth?, auth?}` / `git_status {path}` / `git_add {path, files}` / `git_commit {path, message, author}` / `git_push {path, auth?}` / `git_pull {path, auth?}` / `git_branch {path, action, name?}` | `git_status_result` (porcelain v2), `git_commit_result{hash}`, `git_branches{current, branches}` for `git_branch {action: "list"}`; every other verb terminates with `done`. A status past about 1 MiB of entries carries `truncated: true` with the head of the list, so one frame never exceeds the cap. `auth` is injected as an in-memory header, never written to guest disk |
| port | `port_forward {port}` | relays guest TCP 127.0.0.1:port over this connection: `ready` once connected, then `data` both ways. Each direction ends on its own: `data_end` half-closes the guest socket, `done` reports the guest closing its write side, and the RPC ends once both have. A client that drops the connection, with or without a `data_end`, ends the relay: silkd closes the guest socket once the `data` that client already sent is written to it. Works on both lanes — the no-network lane's only way in |
| lsp | `lsp_start {language, root?}` / `lsp_request {server_id}` / `lsp_stop {server_id}` | a broker for the language server a flavor image ships: `lsp_start` spawns the argv named in `/etc/silkd/lsp.d/<language>` (absent on the base image → `not_found` naming the manifest path a flavor provides) and answers `lsp_started{server_id}`; `lsp_request` attaches the JSON-RPC byte stream (`ready`, then `data` both ways — silkd pipes bytes, it never parses LSP; `data_end` half-closes the server's stdin) and the stream ending reaps the server (v1 single-shot); `lsp_stop` kills it early, and a server nothing attaches within 5 minutes is reaped |
| resume | `resume {unix_ms}` | `done`. sandboxd sends it after the readiness probe of a [Windows template](deploy.md#windows-templates)'s VM that follows a clone, a restore, a wake, a cold boot, a live move-in or a fork child, and after no probe of a VMM that kept running. The [Windows build](#windows-build) sets the system clock to `unix_ms` (milliseconds since the Unix epoch) and then interrupts every vsock connection that existed before the one carrying the frame; any other guest answers `unimplemented` |
| tun | `tun_up` / `tun_down` | the [advanced network mode](advanced-network.md) switch: `tun_up` creates `tun0` and starts its packet stream on vsock 2051, `tun_down` removes `tun0` and its routes; both answer `done`, `tun_up` an `error` when `tun0` cannot be created. Advisory: the host enforces |
| misc | `info` | `info{version, uptime_secs, procs, sessions, os}` — `os` is the guest's `std::env::consts::OS` (`linux`, `windows`) and is absent from a silkd that predates it; sandboxd uses it for readiness; there is no public SDK method. Distinct from the control plane's `GET /v1/info`, which reports node pools and claims |

## Error kinds

A failed verb terminates with `error {kind, message}`:

| kind | meaning |
|---|---|
| `bad_request` | malformed frame, empty argv, invalid pattern, an exec argv or cwd the guest cannot spawn (missing, not a directory, not executable), an exec or pty `user` the guest cannot resolve (`unknown user "<name>"`, or `look up user "<name>": <errno>` when the name service itself fails) |
| `not_found` | unknown pid/session/path, a `port_forward` port nothing listens on, a language with no LSP manifest, a guest without the `tar` or language server binary a verb spawns |
| `unimplemented` | a verb the guest's build does not carry: the [Windows build](#windows-build) answers it for the verbs it lacks, every other build for `resume` |
| `internal` | everything else (other spawn failures, git errors, I/O) |

## Network lanes

Lane detection decides whether execs route directly: an interface under
`/sys/class/net` counts only when it has a `device` backing (a virtio or
physical NIC). Name-based checks are not enough — the all-builtin sandbox
kernel auto-creates virtual tunnels (`sit0` and friends) even on the no-NIC
lane. `SILKD_NET=none|egress` overrides the probe for operators.

On every lane silkd also binds `127.0.0.1:3128` and relays each connection to
the host's [guarded-egress](egress.md) proxy over vsock (`CID2:2049`), and
`127.0.0.1:1080` to its SOCKS5 door (`CID2:2050`) for clients whose protocol
has no HTTP-proxy form; when the host wired no policy, or the door-owning
policy (the pool's, or the tenant's on a claim outside any pool) did not opt
into the SOCKS5 door, the per-connection dial is refused, so the ports are
inert. Where an image aliases `169.254.169.254` on `lo`, silkd also serves the
sandbox's [instance-metadata document](sandboxd-api.md#put-v1sandboxesidinstance-metadata)
there in the IMDSv2 shape. On `127.0.0.153:53` it relays DNS to the host's
[DNS relay](egress.md#name-resolution-dns): TCP over `CID2:2052`, datagrams
over `CID2:2053`.
Where nothing routes directly — the no-network lane, or a NIC whose host
verdict in `/etc/silkd-lane` reads `relay` because it is nft-locked — silkd
forwards the image-baked proxy variables (`http_proxy` and friends) into every
exec, so unconfigured clients use the relay without being told; a lane with its
own routed network never gets them.

In the [advanced network mode](advanced-network.md) silkd also owns `tun0`
(`100.64.0.2/30`, default route) and carries its packets to the host over
vsock (`CID2:2051`); it asks the host at boot and after every lost stream, and
the proxy variables stay set beside it.

## Claim env

The host writes a claim's [`guest` env entries](sandboxd-api.md#getputpatch-v1sandboxesidenv)
to `/run/silkd.env` (root, 0600) in systemd `EnvironmentFile` syntax, one
`NAME="value"` per line with `\`, `"`, `` ` `` and `$` escaped. silkd reads it
at every exec, session and pty it spawns and applies it after the base
environment above, so a request's own `env` still wins. A session's shell
keeps the file as it was when the session started: a later change reaches new
execs, ptys and sessions only. A long-running unit
reads it with `EnvironmentFile=-/run/silkd.env` at start. The host writes the
file when a claim with guest entries is made, when its guest entries change,
and when the same env is sent again; a change to host-only entries does not
touch it, unless the last guest write failed. A unit that must follow a change restarts on it, for example from
a `.path` unit. The file is in the guest's memory, so it survives hibernate
and archive, and a reboot inside the guest loses it until the host writes it
again on the [boot notice](#boot-notice); a branch, fork child or
promoted-template clone whose source had guest entries gets its file rewritten
at claim with its own claim's entries (none for a fork child).

## Boot notice

Before it serves port 2048, silkd tells the host about a fresh boot. When
`/run/silkd.booted` is absent it creates it, dials `CID2:2054`, writes the
kernel's boot id (`/proc/sys/kernel/random/boot_id`) and a newline, and waits
for one byte back, 2 s at most in all. A refused dial, a timeout or a short
read is logged to stderr, and silkd serves anyway. The marker is on tmpfs, so
a silkd restart in the same boot sends nothing and a reboot sends again; a
clone restores its golden's memory, marker included, and sends nothing. The
host's side is in [guest reboots](deploy.md#guest-reboots). The Windows build sends the same notice with a random UUID, once per OS boot: it creates the volatile registry key `HKLM\SOFTWARE\silkd\boot` and sends only when the call created it, so a silkd restart in the same boot sends nothing and a reboot sends again.

## Limits

- 8 MiB frame cap (a malformed peer cannot OOM the daemon)
- foreground exec output is backpressured while the child runs: a slow client
  paces it rather than losing output. Once the child exits, the pump has 2
  seconds to queue the rest of its output, and what is not queued by then is
  dropped. What is queued (up to 8 MiB) reaches the client ahead of `exit`, with
  no time limit. Detached observers ride a best-effort broadcast
- no fsync durability on writes (guest page cache semantics)
- `fs_push` is network-failure atomic: the stream extracts into a staging
  dir inside `dest` and merges (local renames) only after the tar terminates
  cleanly, so a truncated stream or dropped connection leaves `dest`'s
  contents untouched; `dest` itself and any missing parent are created before
  the stream starts and stay behind, empty, on failure. The residual crash
  window is the merge itself, microseconds

## Windows build

silkd also builds for `x86_64-pc-windows-gnu` (`cargo build --release --locked --target x86_64-pc-windows-gnu` in `silkd/`). The guest needs the virtio-win viosock driver; silkd listens on the same vsock port and speaks the same frames. Driver builds before the 2026-11 transmit rework fail a `send` with `STATUS_BUFFER_TOO_SMALL` while the host has no room for the bytes and take none of them; silkd sends the same bytes again every 5 ms until the send passes or the connection ends. Every [release](https://github.com/cocoonstack/sandbox/releases) attaches it as `silkd_<version>_Windows_x86_64.tar.gz` and the unversioned `silkd_Windows_x86_64.tar.gz` (both hold `silkd.exe`, both listed in `checksums.txt`), built with the same pinned toolchain and mingw-w64 with POSIX threads. sandboxd boots an image that carries it for a [Windows template](deploy.md#windows-templates).

| | |
|---|---|
| serves | `info`, `exec` (argv, cwd, env, stdin, exit code, detach), `kill`, `ps`, `logs`, `attach`, `fs_read`, `fs_write`, `fs_list`, `fs_stat`, `fs_mkdir`, `fs_rm`, `fs_rename`, `port_forward`, `tun_up` and `tun_down` ([Wintun](#windows-tun0)), and the four relay listeners: `127.0.0.1:3128` (host vsock 2049), `127.0.0.1:1080` (2050), and `127.0.0.153:53` over TCP (2052) and UDP (2053) |
| answers `unimplemented` | the session verbs and an `exec` that names a `session`, `pty_open`, `pty_resize`, `fs_push`, `fs_pull`, `fs_find`, `fs_replace`, `fs_watch`, the `lsp_*` and `git_*` verbs, `kill` with a signal other than 9 |
| differs | an `exec` with a `user` answers `bad_request`, and one whose argv names a file that is not a Windows program answers `internal`; a child inherits silkd's own environment, then the [claim env](#claim-env) file `\run\silkd.env` on the current drive, then the request's `env` (names compare case-insensitively, so a request `PATH` replaces a claim `Path`); `kill` ends the process and its descendants through a job object, with exit code 137; `fs_write` ignores `mode`, and a file it overwrites gets the access rights its directory gives a new file, not the ones the old file had; `fs_stat` reports `0444` for a read-only file and `0666` otherwise; there is no adapter probe: the lane verdict file `/etc/silkd-lane` (on the current drive) alone decides, a `direct` verdict routes directly, a `relay` verdict or no verdict does not, and `SILKD_NET` overrides it (`none` always, `egress` when no verdict exists); an `exec` keeps the proxy variables of silkd's own environment where nothing routes directly, and drops them where the lane routes directly unless the claim env or the request's `env` sets them |
| exit | at start silkd puts itself in a job object set to kill on close: every process it started ends when silkd exits or is killed, as the Linux unit's control group does. silkd logs, then continues, when it cannot |
| console | an `exec` of a console program gets a console of its own, without a window: a CTRL+C or CTRL+BREAK sent in it reaches only processes that share that console |
| system proxy | silkd writes the WinHTTP default proxy (`netsh winhttp set proxy`) and the WinINET proxy of the system account (`ProxyServer`, `ProxyOverride` and `ProxyEnable` under `HKEY_USERS\.DEFAULT`) from its own `http_proxy` and `no_proxy` (`HTTP_PROXY` and `NO_PROXY` when the lowercase names are absent). The server is `http_proxy` without `http://` and a trailing `/`; the bypass list is `no_proxy` joined with `;`, a bare IPv6 literal in brackets (`::1` becomes `[::1]`: WinHTTP refuses a list with a bare one). Both are set where an exec keeps the proxy variables and cleared where the lane routes directly, when there is no `http_proxy`, and when it names another scheme; clearing the WinINET proxy writes `ProxyEnable` 0 and leaves the other two values. silkd checks at an exec, reads the WinHTTP default proxy first and runs `netsh` only when it differs; after one write that succeeded it writes again only when the lane decision changes. The Windows certificate code fetches through WinHTTP and ignores the variables, so on a relayed guest this setting is what sends those fetches to the relay. An image must not set either proxy itself: silkd overwrites it at the first exec |
| adds | `resume`; the [boot notice](#boot-notice), marked by a volatile registry key `HKLM\SOFTWARE\silkd\boot`, created once per OS boot, instead of a marker file and the kernel boot id |
| guest paths | every Linux path silkd reads or writes resolves on the current drive: `/run/silkd.env`, `/etc/silkd-lane`, `/run/silkd/instance-metadata.json`. They are files on that drive, not in memory, so the claim env file survives a reboot inside the guest. silkd creates `\run` and `\etc` at start and logs, then continues, when it cannot. The instance-metadata responder binds `169.254.169.254:80` once at start; when that address is not assigned yet it stays off until silkd restarts |

### Windows tun0

The advanced network mode runs on [Wintun](https://www.wintun.net/): `wintun.dll` (amd64, unmodified) must sit beside `silkd.exe` (silkd loads it from its own directory, then from `System32`), and silkd must run as `LocalSystem`. At boot silkd creates the adapter `tun0` only after the host hello says `ON`; `tun_up` creates it at once and removes it again when the hello says `OFF`. So a golden or a claim without tun has none, and `tun_down` or a silkd exit removes it. The guest address, route and MTU are the Linux ones. The guest offers no offload, so the host sends plain packets and silkd writes a zero virtio-net header; a frame with any other header is dropped. IPv4 only. `tun_up` answers once the adapter, its address and its route exist; a first-ever creation may install the driver and outlast the host's 3 s timeout, which the host only logs, and silkd finishes it. A `tun_up` to a link that already runs answers `done` at once: that link rebuilds `tun0` on its next dial after its Wintun session ended, and a failed rebuild is in silkd's log, not in the answer.
