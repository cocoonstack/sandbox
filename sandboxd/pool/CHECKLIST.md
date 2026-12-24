# Checklist: replacing a claim's record or moving it to another pool

Use this list when a verb in package `pool` publishes a new `*types.Sandbox` for an existing id, changes its `Key` or `PolicySource`, or moves it into another pool.
Answer every row in one line: "handled at …" or "not needed because …".
`Resize` and `reshape` in `resize.go` are the worked example in the last column.

## 1. Who can still hold the old record

### 1a. Waiters on `sb.Transition`

An id that another record holds answers `ErrReplaced` (503, retry); `Release` follows the id to that record. An id that nothing holds answers `ErrUnknownSandbox` (404). A background pass skips silently.
`held.go` holds the one rule: `heldErrLocked` gives a call that answer, and `holdsLocked` tells a pass whether its record is still the claimed one. No other file compares a record with `m.claimed`. `held_test.go` rejects an inline compare (`m.claimed[x] == y` or `!=`) in any other file; a compare through a local alias passes it.

| site | what it answers when the record was replaced | what a new verb must check |
|---|---|---|
| `lockTransition` (`move_out.go`): `Hibernate`, `Resize`, `exportSource` (checkpoint, archive, replica, `Promote`), `forkSource`, `releaseRowed` | `ErrReplaced`. It returns nil when nothing holds the id, so the caller checks liveness. `Release` (`release.go`) takes the `ErrReplaced` of `releaseRowed`, resolves the id again and releases the record that holds it. | Take the old record's lock through `lockTransition`. Refuse a record that left `m.claimed`. |
| `lockServing` after a wait (`move_out.go`): `wakeOrRead` (`agentSocket`, `dialPort`, `Wake`), `dialRunning`; also `restartFailed` (`liveness.go`), `markMoving` | `ErrReplaced` through `heldErrLocked`. | Hold the old record's `Transition` until the new record is published. |
| `rewriteArchiveRow` (`archive_row.go`), from `Renew`, `writeEnv`, `SetTun`, `SetEgressLimit`, `SetCPUWeight` | `ErrReplaced`, also after the caller's own journal write committed. A write that landed before the copy lives on in the new record. The API documents this 503 for each of the five calls. | Copy the record in the same `m.mu` section that publishes it, as `reshape` does. |
| `applyCPUWeight` (`cpuweight.go`), from `SetCPUWeight` and `settleCPUWeight` | It follows the id to the record that holds it, and answers `ErrUnknownSandbox` when nothing does. `settleCPUWeight` keeps that silent. | Hold no lock during the engine call. After it, check the record, `VMName` and the weight again. |
| `Renew` (`claim.go`), `releaseResolved` (`release.go`) | `ErrReplaced` through `heldErrLocked` when the swap lands between the lookup and the `m.mu` check. `Release` takes the `ErrReplaced` of `releaseResolved`, resolves the id again and releases the record that holds it. | Publish in one `m.mu` section. |
| `persistLimit` (`claim.go`), `writeEnv` (`env.go`), `SetTun` (`tun.go`) | They look the id up under the claim's record lock, so they find the new record, or the old one after a rollback. | Hold `m.recs.lockRec(id)` from before the publish through the commit or its rollback, as `reshape` does. Take `Transition` before it; under it only `TryLock`. |
| `idleHibernate` (`hibernate.go`) | `hibernateLocked` stops at `setIfLive` with `ErrUnknownSandbox`, before any engine call. `benignSweepErr` keeps it silent. | Leave no capture intent on the old record, so `settleCapture` does nothing. |
| `archive` (`archive.go`), `pauseArchive` (`reap.go`), `stageReader` and `attachReaderDisk` (`reader.go`) | `errWokeMeanwhile`, or `errNotSleeping`: the old record names no sleep. `archive` can also answer `ErrReplaced` from `exportSource`. | Clear `HibernateSnap` and `ReaderSafe` on the old record under `m.mu`. |
| `settleIntents` (`archive_intent.go`), the first lock in `replicate` (`replica.go`), the goroutine of `settleFailedCapture` (`interrupted.go`) | `resolveIntent` (`settleIntents`), `settleReplicaIntent` (`replicate`) or `settleInterrupted` runs with no check of the record. | Settle every intent before the swap: `settleCapture` and `resolveIntent`. |
| `unrowExpired` (`archive_row.go`), `retireReplica` and `dropReplica` (`replica.go`) | `unrowExpired` and `retireReplica` check `holdsLocked` right after they take the record's lock and return silently, before any registry, store or journal write. `dropReplica` has no check of its own; these two are its only callers. | See 1b. |
| `recoverVMM`, `recoverSilent` (`liveness.go`) | `recoverableLocked` skips the old record. | Keep `m.claimedVMs` on the new record (`addClaimLocked`). |
| `evacuateClaim`, `handOff` (`drain.go`) | It returns nil, and the evacuation drops the entry with no log. | Refuse while `evacuatingLocked(id)`. |
| `settleReboot` (`reboot.go`) | A timer that fires after the swap stops at `beginVolumeRun` with `ErrReplaced`; `dropClaimLocked` already deleted the gate. A swap while it waits on the record's lock makes `holdsLocked` false, and it returns; the gate is already gone. | A carried `RebootPending` needs a cold boot or `queueRebootLocked` on the new record. |
| `beginVolumeRun`, `checkVolumeRunLocked`, `commitVolumeRun` (`volume_mutation.go`): a volume change begins its run on the record it looked up, then resolves its volumes | `ErrReplaced` through `heldErrLocked`, when the swap lands during that lookup. It does not wait on the lock for this: a hibernated claim answers `ErrPaused` first. | A verb that swaps a record with volumes ends or carries the run. |
| the final round of `moveOut` (`move_out.go`), `resumeMoves` (`reconcile.go`) | No check. They rely on `m.moving`. `resolveMoveIn` (`move_in.go`) does check the record. | Go through `lockTransition`, which refuses a claim in a move. |
| `lockServing` fast path (`move_out.go`), the passive branch of `dialRunning` (`dial.go`), `SetInstanceMetadata` (`operator.go`) | No check after a successful `TryLock`. They serve through the old record's `VsockSocket`. | Resize holds the old record's lock for the whole verb, so a caller must stall that long. A verb that swaps in a few microseconds makes this reachable: check `heldErrLocked` after the `TryLock` at these sites. |

### 1b. Passes that copy pointers out of `m.claimed`

| pass | what it does with a replaced record | external write before it finds out? | global conclusion a skipped entry would falsify |
|---|---|---|---|
| `Evacuate` / `runEvacuation`: `pending` | `evacuateClaim` returns nil and `evacuateOne` drops the entry with no log. | No. | Yes: the evacuation ends when `pending` is empty, as if every claim were handed off. |
| `unfence`: `held` | `takeOwnRows` skips the epoch update for a replaced record. | Yes: `TakeOwned` and `Take` write the registry. | Yes: `lift` serves every replicated claim again. |
| `replicateOnce` retire list → `retireReplica`; `reapOnce` unrow list → `unrowExpired` | `holdsLocked` under the record's lock skips it. | No: the check comes before `dropReplica` and `consumeArchive`. | No. |
| `sweepOrphanArchives` → `reconcileOwnRow` (`archive_row.go`); `fenceHeldArchives` → `fenceHeldArchive` (`adopt.go`) | `TryLock` on the record's `Transition` fails while the swap holds it; after the lock, `holdsLocked` skips it. | No: the check comes before any registry write. The registry reads before it only list rows. `reconcileOwnRow` writes with no check when the id has no record; a swap never shows it without one, since it drops and adds in one `m.mu` section. | No. |
| `replicateOnce`: due list → `replicate` | `exportSource` answers `ErrReplaced`; the second lock answers `errWokeMeanwhile`. | Yes, to the store: a swap during the upload leaves a checkpoint that `replicate` then deletes. None to the registry. | No. |
| `reapOnce`: destroy | It drops the claim from `m.claimed` while it copies, so the swap answers `ErrUnknownSandbox`. | No. | No. |
| `archiveOnce`, `idleOnce`, `settleIntents`, `reapOnce` archive and pause | See 1a. Before it marks a claim in `m.archiving`, the `archiveOnce` worker checks `holdsLocked` and `archiveDueLocked` under `m.mu` and skips a replaced record. | `archive` uploads a checkpoint before its second lock and deletes it when the record was replaced. None to the registry. | No. |
| `livenessOnce` / `watchedClaims`, `silentOnce` | `recoverVMM` and `recoverSilent` skip. `silentOnce` probes the old socket first. | No: the probe only reads. | No. |
| `foldTunBytes` (only from `FlushClaims`, at shutdown) | `setTunBytes` writes the count onto the old record and does not journal it. | No. | No. |

### 1c. State that keeps the pointer or is keyed by it

| state | who clears or rebuilds it on a swap | what resize relies on |
|---|---|---|
| `m.claimed`, `m.claimedVMs`, `tenantLive`, the claims store row and running count | `dropClaimLocked`, `addClaimLocked`, `store.set(next)`; `recount` of the old record after `Waking` is cleared. | All run in the `m.mu` section that copies the record. |
| `m.volumeRuns`, `m.volumeErrors` (keyed by pointer) | Nobody. | Refusing volume holds (`hasVolumeHolds`, `coldBootBlocker`). |
| `m.reboots` (keyed by pointer; its timer holds the old record) | `dropClaimLocked` deletes the gate. The timer still fires `settleReboot` on the old record. | The cold boot clears `RebootPending` in `settleColdBootLocked`. |
| outbound doors: `newClaim`, the proxy holder from `egress.New`, the tun door | `Disarm` closes them. `armProxy` closes the doors at the id before it binds new ones. `disarmIfReleased` calls `Disarm`, which is keyed by id, when its record no longer holds the id. No caller meets a replaced record there: the callers in `archive.go`, `hibernate.go` and `liveness.go` hold the record's `Transition`, which the swap needs, and the one in `claim.go` runs before the claim response is sent. | Hibernate already ran `Disarm`. `settleColdBootLocked` arms the new record. |
| boot door (`h.boots`; its goroutine holds the record) | `Disarm`; `armProxy` replaces it. `Rebooted` on a replaced record writes only that record. | Same. |
| tun door, `tunnet.Claim` closures (`Enabled` keeps the `PolicyKey`, `Touch` the record) | `Disarm` and `armProxy` drop them. `dropTun` writes the door's final count onto the record the door holds. | Same. Hibernate folded `TunBytes` before the copy. A swap of a running record loses the bytes counted between the copy and the re-arm. |
| reader state (`m.readers`, by claim id and source) | `dropStaleReaders` on the reap tick drops a reader whose source the current record does not name. | `next` has no `HibernateSnap`. |
| `m.moving`, `MoveIn` | Keyed by id or carried in the record; nothing to rebuild. | `lockTransition` refuses a claim in a move. |
| `m.archiving`, `m.replicas`, `m.silent` (keyed by claim id), `m.pendingCks` (keyed by checkpoint id) | They carry over. | `next.ReplicaDue` forces the next replica. |

Resize relies on the claim being hibernated, since hibernate has already disarmed outbound and `settleColdBootLocked` arms the new record, and on refusing volume holds.
A verb that swaps a running record calls `ArmProxy` for the new record before it releases its lock, ends or carries a volume run, queues a carried `RebootPending`, and decides what the `Hold`s on the old record mean.

## 2. Fields a copy through the journal form drops

`dtoOf` copies only `ClaimRecord`. These fields of `types.Sandbox` are `json:"-"` or unexported.

| field | meaning | what reshape does | what a new verb must decide |
|---|---|---|---|
| `TemplateDigest` | Export the claim was cloned from; only the claim response reads it. | Drops it. | Nothing. |
| `RestartLog` | Restarts the VMM loop budget counts. | Drops it; the budget resets. | Carry it, or accept the reset. |
| `ExitRecorded` | A `vmm_exit` is already journaled. | Drops it; `recordRestart` clears it at the boot. | Start it false on a fresh boot. |
| `StaleSnap` | Consumed wake snapshot a lagging journal names. | Copies it to `next`; the old record keeps it. | Who drops the snapshot, once. |
| `Waking` | A wake in flight, counted as running. | Clears it on the old record and recounts. | Clear it and recount. |
| `Replicated` | Replicating pool or held replica; read without a lock. | `addClaimLocked` recomputes it from the new `PolicyKey`. | Publish through `addClaimLocked`. |
| `ArchiveRetryAt` | Archive retry backoff. | Drops it. | Carry it, or accept the reset. |
| `ReplicaDue` | Take a replica on the next pass. | Sets it to `HasReplica()`. | Set it when the row must take the new shape. |
| `GuestEnvStale` | The stored env changed its guest entries and no guest write has succeeded since. | Carries it; the cold boot writes the file. | Carry it: only a guest write clears it. |
| `lastActivity` | Idle clock. | `Touch`. | Stamp it. |
| `open` | Held data-plane connections. | Starts at zero; hibernate ended the old connections. | Carry or end the holds of a running record. |
| `live` | Env the proxy reads without `m.mu`. | `SetEnv(next.Env)`. | Call `SetEnv`. |
| `Transition` | Per-record lock. | `next` is locked before it is published. | Publish the new record locked. |

`dtoOf` also writes `VolumesWant` as nil when it equals `Volumes`; `reshape` restores it. It zeroes `SeenAtShutdown`.
`Metadata`, `Env` and `MoveOut` stay shared with the old record.

## 3. Rules chosen by the pool key

| rule | key it reads | read on each use, or fixed on the record at claim | what a key change must do | resize |
|---|---|---|---|---|
| policy layer `Layer` (`finalizeBatch`) | `PolicyKey` | Fixed at claim. | Set it for the new `PolicyKey`. | `takePoolLayer` sets `LayerPooled` when `PolicyKey() == Key`. |
| `Replicated` (`addClaimLocked`) | `PolicyKey` | Fixed at each publish. | Publish through `addClaimLocked`. | Recomputed. |
| `ReaderSafe` (`hibernateLocked`, `poolReaders`) | `Key` | Fixed at each hibernate. | Clear it with the snapshot. | Cleared on the old record. |
| tun address `TunAddr` (`assignTun`) | `PolicyKey` | Fixed at claim. | Assign one on entering a `tun` pool; release one on leaving. | Keeps the address as it was. |
| disk size (`poolStorage` at `RunCold` or golden build) | `Key` | Fixed when the disk is made. | Grow the disk. | `growTo` in `eng.Resize`. |
| egress CA in the guest (`PrepareGuest`, `Intercepts`) | `Key` | Fixed at golden build or cold provision. | Install it, or refuse a key that intercepts when the old one did not. | Nothing. |
| lease renewal at wake (`renewWokenLeaseLocked`) | `Key` through `archiveAfterFor` | Applied at each wake. | Choose which pool's rule renews. | Applies the leaving pool's rule on the old record before the key changes. |
| lane mark, NIC lock (`PrepareGuest`, `lockNIC`, `coldBootBlocker`) | `Key.Net` | Lane fixed at build; the rest on each use. | A `Net` change needs a new lane mark and NIC lock. | `Net` does not change. |
| egress policy (`Resolve`), proxy CA (`armProxy`), upstream (`Route`) | `PolicyKey` | Each arm or dial. Follows the new key. | Re-arm. | `settleColdBootLocked` re-arms. |
| inject gap (`InjectGap`) | `PolicyKey` | Each env write. Follows the new key. | Re-check the stored injects. | `injectGapErrLocked` at the start and at the swap. |
| tun on or off (`armTun`), replicate interval (`replicateOnce`), trim (`trimForCapture`) | `PolicyKey` | Each arm, pass or capture. Follows the new key. | Nothing. | Follows the new key. |
| `idle_hibernate_seconds` (`idleOnce`), `archive_after_seconds` (`archiveAfterFor`), reader (`DialReader`, `takeReaderVM`), reported CPU and memory (`summarize`) | `Key` | Each sweep, dial or read. Follows the new key. | Nothing. | Follows the new key. |
| `archive_delete_after_seconds` (`retentionDeadline`) | `Key` | Each archive; stored as `Deadline`. Follows the new key. | Nothing. | Follows the new key. |

`PolicyKey` is `PolicySource` when set, else `Key`.
A claim with `PolicySource` set keeps its policy key across a key change, so its egress, tun, replication and trim rules stay with the source pool while idle, archive, retention, reader and storage follow `Key`.

## 4. Checks a claim passes once, at admission

| check | where it runs for a new claim | must a claim that enters another pool pass it again? | resize |
|---|---|---|---|
| target pool exists (`activePool`) | `validate` checks the key in `admitOptions`; `activePool` decides the layer. | Yes. | `activePool(key)` at the start, not again at the swap. |
| policy layer | `finalizeBatch` | Yes. | `takePoolLayer`. |
| inject gap | `checkInjects` in `finalizeBatch` | Yes, at the start and again at the swap. | `injectGapErrLocked` in `Resize` and in `reshape`. |
| env checks | `checkEnv` in `admitOptions` | No: they do not depend on the key. | Not run. |
| tun address | `assignTun` in `finalizeBatch` | Yes. | Not run. |
| egress CA baked in the guest | `PrepareGuest` at cold provision or golden build | Yes, when the new key intercepts and the old did not. | Not run. |
| `max_running`, `disk_reserve` (`beginWake` for a wake) | `capacityErr` | Yes, for the boot. | `beginWake(sb, false)`. |
| `memory_limit` | `memoryErr` in `capacityErr` | Yes, when the claim grows. | Not run: `beginWake` passes `false`. |
| `max_claims`, tenant `max_claims`, cordon | `quotaErr` | No: the claim is the same; `tenantLive` nets zero. | Not run. |
| tenant removal | Not at claim; `Renew`, `Fork`, an archive wake, a volume change, `AdmitMove` and `readerSource` call `tenantRemoved`. | No: the tenant does not change. | Not run; a hibernate wake does not run it either. |
| Windows memory floor | `windowsSizeErr` in `provisionCold` for a cold claim and in `desiredPools` for a pool entry from `PUT /v1/pools` or the cell's pool set; `validateWindows` in `config` for one in the config file | Yes: it depends on the key's template and size. | `windowsSizeErr` at the start of `Resize`. |
| volumes | `resolveVolumes`, `admitVolumes` | Yes, when the claim carries volumes. | Refuses a claim with volume holds. |
| `on_expire` archivable | `archivable` in `admitOptions` | On a `Net` change, or with volumes. | `Net` does not change; no volumes. |
| fenced replicating | `fencedReplicating` in `admitOptions` (`Key`) and `finalizeBatch` (`PolicyKey`) | Yes, for the key the claim's policy follows after the change. | `fencedFor` in `Resize` before the cocoon call, and in `reshape`. |
| evacuation | `capacityErr` refuses while draining | Yes. | `beginWake` and `reshape` refuse `evacuatingLocked`. |
| lease fence | `fenceWatch` on each served call | Yes. | `fenceWatch` at the start; `reshape` checks again. |
| cocoon version floor | `checkCPUWeightSupport` in `admitOptions`, for a claim with a CPU weight. | Each verb checks its own floor. | `CheckResizeSupport`. |

## 5. Stores that must agree, and their order

| pair | written first | what a failure between them leaves | who repairs it, and how soon | resize |
|---|---|---|---|---|
| cocoon's VM record vs the claims journal | cocoon (`eng.Resize`) | The VM holds the new size; the journal holds the old key and the hibernate snapshot. | Nobody needs to: a wake restores the snapshot's config and disk. | A failed commit in `reshape` restores the old record. |
| journal vs the VM's CPU weight | The journal. | The VM runs at its old weight, or at one whose commit failed after a liveness pass applied it. | The liveness pass, at its next `vm list`, for a running claim, any weight including the default; it skips a hibernated, archiving, moving or failed claim, and one whose `Transition` is held waits for a later list. | Not needed: `vm resize` keeps the VM's weight. |
| journal commit vs hibernate snapshot | The journal drops the snapshot reference. | An unreferenced snapshot. | `sweepOrphanSnaps` at the next `Reconcile`. | `dropSnap` after the commit and the boot. |
| journal commit vs the VM boot | The journal: running-shaped, no snapshot. | A running-shaped record with a stopped VM. | `Reconcile` adopts it; the liveness pass restarts or fails it. | Same. |
| journal vs usage event | The journal. | A change with no event. | Nobody. | Same order as the `claim` event. |
| registry row vs checkpoint | The checkpoint; then `putRow` writes the current claim beside it. | A row whose claim is newer than its checkpoint. | The adopter takes `Key` from the checkpoint and every other field from the row. `startRowRetention` reads the row's `Key`. | The row keeps the old replica until the next one. |
| replica due vs replica | `ReplicaDue`, in memory only. | The row names a replica of the old shape; a failover adopts the old shape. | The next replica pass. After a restart, `firstTry` schedules it. | Sets `ReplicaDue`. |
| archive or replica intent vs export | `ArchivePending` or `ReplicaPending` in the journal, then the row. | An intent beside a row that may name it. | `settleIntents` each orphan sweep; `fenceArchived` at start. | `resolveIntent` before `eng.Resize`. |
| capture intent vs snapshot | `PendingSnap` or `SaveSnap` in the journal. | A capture of unknown outcome. | `settleCapture`; `Reconcile` at start. | `settleCapture` under the lock, first. |

## 6. Usage events

| event | carries the shape | state it enters |
|---|---|---|
| `claim` | Yes. | `running` |
| `resize` | Yes, the new shape. | None. |
| `adopt` | Yes, the checkpoint's shape. | `archived` |
| `wake`, `unarchive`, `vmm_restart`, `move_in` | No. | `running` |
| `hibernate` / `archive` | No. | `hibernated` / `archived` |
| `vmm_exit`, `release`, `reap`, `archive_delete` | No. | `ended` |

A key change emits one event with the new shape after the commit.
A verb that can bring an old shape back says so with an event that carries it.

## 7. Known gaps of resize

Accepted:
- The egress CA is not installed when a claim enters an intercepting pool: nothing a pool bakes at build is applied again; TLS to intercepted hosts fails closed; the API's resize section says so.
- No overlay address is assigned on entering a `tun` pool, and one is kept on leaving: `PUT /tun` assigns it; the API says so.
- The `resize` event follows the journal commit, so a crash between them loses it: the same order as the `claim` event.
- `lockServing`'s `TryLock` path, the passive dial in `dialRunning` and `SetInstanceMetadata` do not check the record: a caller must stall between its lookup and the lock for the whole resize.
- `RestartLog` and `ArchiveRetryAt` reset: the same as after a sandboxd restart.
- A journal write that fails while an evacuation or a release lands in the same milliseconds: rerunning the evacuation picks the claim up.
- The target pool removed by `PUT /v1/pools` during the call: the claim takes the key of a pool that is gone, as any claim of a removed pool has; its disk is not grown if the pool's `storage` went before the cocoon call.
- cocoon holds the new size after a failure before the journal commit: a wake restores the snapshot's config and disk, and an archive exports that snapshot, so an evacuation or adoption in that state also gets the old size.
- `memory_limit` is not checked although the target size can add memory: the same as a wake of a hibernated claim, which cannot move to another node.
- A hibernated claim past its lease in a pool that does not archive is resized, cold-booted and then reaped: the same as a wake of it.
- `startRowRetention` reads the retention key from the row, not the checkpoint: it runs only for a row whose local claim is gone.
- An adopter takes `Layer` and every field but `Key` from the row: a claim made unpooled, resized into a pool and then adopted at its old key has no egress; it fails closed.
- The old record keeps `StaleSnap`: only a caller on the stalled `TryLock` path can reach it.

Open: none.
