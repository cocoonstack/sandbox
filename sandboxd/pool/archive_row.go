package pool

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/archives"
	"github.com/cocoonstack/sandbox/sandboxd/tenants"
	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

func (m *Manager) putArchive(ctx context.Context, sb *types.Sandbox, ck string) (int64, error) {
	return m.putRow(ctx, sb, ck, false, false)
}

// writeArchiveRow upserts the archive row, or replaces the replica row the claim holds; the caller holds sb.Transition.
func (m *Manager) writeArchiveRow(ctx context.Context, sb *types.Sandbox, ck string) (int64, error) {
	if m.replicaOf(sb) == "" {
		return m.putArchive(ctx, sb, ck)
	}
	epoch, err := m.replaceArchive(ctx, sb, ck)
	if errors.Is(err, archives.ErrLost) {
		_ = m.refusedReplace(ctx, sb)
	}
	return epoch, err
}

// replaceArchive writes an archive row over the replica row this node holds, so a row that left meanwhile is not recreated.
func (m *Manager) replaceArchive(ctx context.Context, sb *types.Sandbox, ck string) (int64, error) {
	return m.putRow(ctx, sb, ck, false, true)
}

// replaceReplica moves the row from the epoch this node holds; a row another node took or deleted refuses the write.
func (m *Manager) replaceReplica(ctx context.Context, sb *types.Sandbox, ck string) (int64, error) {
	return m.putRow(ctx, sb, ck, true, true)
}

func (m *Manager) putRow(ctx context.Context, sb *types.Sandbox, ck string, replica, replace bool) (int64, error) {
	if err := m.ckMarks.clear(ck); err != nil {
		return 0, fmt.Errorf("keep checkpoint %s: %w", ck, err)
	}
	m.mu.Lock()
	if replica && m.hasVolumeHolds(sb) {
		m.mu.Unlock()
		return 0, ErrVolumeCapture
	}
	dto, deadline, held, sum := dtoOf(sb), sb.Deadline, sb.ArchiveEpoch, cmp.Or(sb.TokenSHA256, tenants.TokenSHA256(sb.Token))
	switch {
	case replica:
		deadline = time.Time{}
	case sb.ArchiveCk == "":
		deadline = m.archiveDeadline(sb)
	}
	m.mu.Unlock()
	dto.Token, dto.TokenSHA256, dto.VMName, dto.VsockSocket, dto.HibernateSnap, dto.PendingSnap, dto.ArchivePending, dto.ReplicaCk, dto.ReplicaPending = "", "", "", "", "", "", "", "", ""
	dto.ArchiveCk, dto.Deadline = ck, deadline
	if m.view.Load().hostEnvMemory {
		dto.Env = dto.Env.DropHostValues()
	}
	dto.ReaderSafe = dto.ReaderSafe && !replica
	claim, err := json.Marshal(&dto)
	if err != nil {
		return 0, fmt.Errorf("encode claim: %w", err)
	}
	rec := archives.Record{
		ID: sb.ID, Tenant: sb.Tenant, TokenSHA256: sum, Owner: m.nodeID,
		Checkpoint: ck, Deadline: deadline, Claim: claim,
	}
	if replace {
		return m.archives.Replace(ctx, rec, held)
	}
	return m.archives.Put(ctx, rec)
}

func (m *Manager) rewriteArchiveRow(ctx context.Context, sb *types.Sandbox, locked bool) error {
	if !locked {
		sb.Transition.Lock()
		defer sb.Transition.Unlock()
	}
	for range 2 {
		m.mu.Lock()
		ck, replica, heldErr, rowed := sb.ArchiveCk, sb.ReplicaCk, m.heldErrLocked(sb), m.rowFollows(sb)
		m.mu.Unlock()
		switch {
		case heldErr != nil:
			return heldErr
		case !rowed:
			return nil
		}
		epoch, err := m.putRow(ctx, sb, cmp.Or(ck, replica), ck == "", true)
		if err == nil {
			_, _ = m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = epoch })
			return nil
		}
		if !errors.Is(err, archives.ErrLost) {
			return err
		}
		if err = m.refusedReplace(ctx, sb); err != nil {
			return err
		}
	}
	return nil
}

// refusedReplace settles a refused replace: a row this node still owns only had a stale epoch, anything else means the claim moved.
func (m *Manager) refusedReplace(ctx context.Context, sb *types.Sandbox) error {
	rec, ok, err := m.archives.Get(ctx, sb.ID)
	switch {
	case err != nil:
		return err
	case ok && rec.Owner == m.nodeID && rec.Consumed:
		m.reputArchive(ctx, sb)
		return nil
	case ok && rec.Owner == m.nodeID:
		_, _ = m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = max(sb.ArchiveEpoch, rec.Epoch) })
		return nil
	}
	m.deleteUnrowed(ctx, sb, rec)
	m.dropAdopted(ctx, sb)
	return ErrUnknownSandbox
}

func (m *Manager) checkArchiveRow(ctx context.Context, id string) error {
	if m.archives == nil {
		return nil
	}
	rec, ok, err := m.archives.Get(ctx, id)
	if err == nil && ok && rec.Owner != m.nodeID && rec.Owner != "" {
		return fmt.Errorf("%w: held by %s", archives.ErrLost, rec.Owner)
	}
	return err
}

func (m *Manager) abandonRefusedPut(ctx context.Context, sb *types.Sandbox, ck string, putErr error) {
	if errors.Is(putErr, archives.ErrLost) {
		m.abandonArchive(ctx, sb, 0, ck)
	}
}

func (m *Manager) abandonArchive(ctx context.Context, sb *types.Sandbox, epoch int64, ck string) {
	if epoch != 0 {
		if err := m.archives.Delete(ctx, sb.ID, epoch); err != nil {
			log.WithFunc("pool.abandonArchive").Warnf(ctx, "drop archive row %s, keeping ck %s: %v", sb.ID, ck, err)
			return
		}
	}
	m.clearArchiveIntent(ctx, sb, ck)
	m.deleteOrphanArchiveCk(ctx, ck)
}

// takeArchive fences an owner's wake against an adoption elsewhere; the caller holds Transition.
func (m *Manager) takeArchive(ctx context.Context, sb *types.Sandbox) (int64, error) {
	if m.archives == nil || sb.ArchiveEpoch == 0 {
		return 0, nil
	}
	epoch, err := m.archives.Take(ctx, sb.ID, sb.ArchiveEpoch, m.nodeID)
	if errors.Is(err, archives.ErrLost) {
		return m.settleArchive(ctx, sb)
	}
	if err != nil {
		return 0, fmt.Errorf("wake %s: %w", sb.ID, err)
	}
	if live, _ := m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = epoch }); !live {
		return 0, ErrUnknownSandbox
	}
	return epoch, nil
}

func (m *Manager) settleArchive(ctx context.Context, sb *types.Sandbox) (int64, error) {
	rec, ok, err := m.archives.Get(ctx, sb.ID)
	if err != nil {
		return 0, fmt.Errorf("wake %s: %w", sb.ID, err)
	}
	epoch, kept, err := m.keepOwnRow(ctx, sb, rec, ok)
	switch {
	case err != nil:
		return 0, fmt.Errorf("wake %s: %w", sb.ID, err)
	case !kept:
		m.dropAdopted(ctx, sb)
		return 0, ErrUnknownSandbox
	}
	_, _ = m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = epoch })
	return epoch, nil
}

func (m *Manager) keepOwnRow(ctx context.Context, sb *types.Sandbox, rec archives.Record, ok bool) (int64, bool, error) {
	if !ok || rec.Owner != m.nodeID {
		return 0, false, nil
	}
	if !rec.Consumed {
		return rec.Epoch, true, nil
	}
	epoch, err := m.putArchive(ctx, sb, sb.ArchiveCk)
	if errors.Is(err, archives.ErrLost) {
		return 0, false, nil
	}
	return epoch, err == nil, err
}

func (m *Manager) consumeRow(ctx context.Context, sb *types.Sandbox, epoch int64, op string) (int64, error) {
	if epoch == 0 {
		return 0, nil
	}
	consumed, err := m.archives.Consume(ctx, sb.ID, epoch)
	if errors.Is(err, archives.ErrLost) {
		consumed, err = m.settleConsume(ctx, sb)
	}
	switch {
	case errors.Is(err, ErrUnknownSandbox):
		return 0, err
	case err != nil:
		return 0, fmt.Errorf("%s %s: %w", op, sb.ID, err)
	}
	return consumed, nil
}

func (m *Manager) dropTombstone(ctx context.Context, id string, epoch int64) {
	if epoch == 0 {
		return
	}
	if err := m.archives.Delete(ctx, id, epoch); err != nil && !errors.Is(err, archives.ErrLost) {
		log.WithFunc("pool.dropTombstone").Warnf(ctx, "drop archive tombstone %s: %v", id, err)
	}
}

func (m *Manager) reputArchive(ctx context.Context, sb *types.Sandbox) {
	epoch, err := m.putRow(ctx, sb, cmp.Or(sb.ArchiveCk, sb.ReplicaCk), sb.ArchiveCk == "", false)
	if err != nil {
		if !errors.Is(err, ErrVolumeCapture) {
			log.WithFunc("pool.reputArchive").Warnf(ctx, "re-put archive row %s: %v", sb.ID, err)
		}
		return
	}
	_, _ = m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = epoch })
}

func (m *Manager) releaseRowed(ctx context.Context, id string, sb *types.Sandbox) error {
	if err := m.lockTransition(sb); err != nil {
		return err
	}
	defer sb.Transition.Unlock()
	if err := m.resolveIntent(context.WithoutCancel(ctx), sb); err != nil {
		return err
	}
	replica := m.replicaOf(sb)
	consumed, err := m.consumeArchive(ctx, sb)
	if err != nil {
		return err
	}
	if err = m.releaseResolved(ctx, id, sb); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	m.dropTombstone(ctx, id, consumed)
	if replica != "" {
		m.deleteOrphanArchiveCk(ctx, replica)
	}
	return nil
}

func (m *Manager) consumeArchive(ctx context.Context, sb *types.Sandbox) (int64, error) {
	m.mu.Lock()
	rowed, epoch := m.archiveRowed(sb) || m.replicaRowed(sb), sb.ArchiveEpoch
	m.mu.Unlock()
	if !rowed {
		return 0, nil
	}
	ctx = context.WithoutCancel(ctx)
	consumed, err := m.consumeRow(ctx, sb, epoch, "consume archive row")
	if err != nil {
		return 0, err
	}
	_, _ = m.commitIfLive(ctx, sb, func() { sb.ArchiveEpoch = 0 })
	return consumed, nil
}

func (m *Manager) settleConsume(ctx context.Context, sb *types.Sandbox) (int64, error) {
	rec, ok, err := m.archives.Get(ctx, sb.ID)
	switch {
	case err != nil:
		return 0, err
	case !ok || rec.Owner != m.nodeID:
		m.dropAdopted(ctx, sb)
		return 0, ErrUnknownSandbox
	case rec.Consumed:
		return rec.Epoch, nil
	}
	consumed, err := m.archives.Consume(ctx, sb.ID, rec.Epoch)
	if errors.Is(err, archives.ErrLost) {
		m.dropAdopted(ctx, sb)
		return 0, ErrUnknownSandbox
	}
	return consumed, err
}

// unrowExpired drops an expired claim's row, so the next reap purges or destroys it as a row-less claim.
func (m *Manager) unrowExpired(ctx context.Context, sb *types.Sandbox) {
	defer m.untrack(m.archiving, sb.ID)
	sb.Transition.Lock()
	defer sb.Transition.Unlock()
	var err error
	m.mu.Lock()
	held, replicaHeld := m.holdsLocked(sb), sb.HasReplica()
	m.mu.Unlock()
	if !held {
		return
	}
	if replicaHeld {
		err = m.dropReplica(ctx, sb)
	} else {
		_, err = m.consumeArchive(ctx, sb)
	}
	if err != nil && !errors.Is(err, ErrUnknownSandbox) {
		log.WithFunc("pool.unrowExpired").Warnf(ctx, "purge %s: %v", sb.ID, err)
	}
}

func (m *Manager) sweepOrphanArchives(ctx context.Context) {
	if !m.sweeps.orphan.CompareAndSwap(false, true) {
		return
	}
	defer m.sweeps.orphan.Store(false)
	m.settleIntents(ctx)
	now := time.Now()
	recs, err := m.archives.Sweepable(ctx, now, m.nodeID)
	if err != nil {
		log.WithFunc("pool.sweepOrphanArchives").Warnf(ctx, "list sweepable archives: %v", err)
		return
	}
	for _, rec := range recs {
		switch {
		case rec.Owner == m.nodeID:
			m.reconcileOwnRow(ctx, rec, now)
		case !rec.Consumed:
			m.purgeArchiveRow(ctx, rec)
		}
	}
}

func (m *Manager) reconcileOwnRow(ctx context.Context, rec archives.Record, now time.Time) {
	m.mu.Lock()
	sb := m.claimed[rec.ID]
	m.mu.Unlock()
	if sb == nil {
		switch {
		case rec.Consumed || !rec.Deadline.IsZero() && now.After(rec.Deadline):
			m.purgeArchiveRow(ctx, rec)
		case rec.Deadline.IsZero():
			if err := m.startRowRetention(ctx, rec.ID, rec.Epoch); err != nil && !errors.Is(err, archives.ErrLost) {
				log.WithFunc("pool.reconcileOwnRow").Warnf(ctx, "start retention of archive row %s: %v", rec.ID, err)
			}
		}
		return
	}
	if !sb.Transition.TryLock() {
		return
	}
	defer sb.Transition.Unlock()
	m.mu.Lock()
	held, refs, epoch := m.holdsLocked(sb), sb.ArchiveCk == rec.Checkpoint || sb.ReplicaCk == rec.Checkpoint || sb.ReplicaPending == rec.Checkpoint, sb.ArchiveEpoch
	m.mu.Unlock()
	switch {
	case !held:
	case refs && rec.Consumed && epoch != 0:
		m.reputArchive(ctx, sb)
	case refs:
	case rec.Consumed:
		m.purgeArchiveRow(ctx, rec)
	case !m.archiveCkPinned(rec.Checkpoint):
		err := m.archives.Delete(ctx, rec.ID, rec.Epoch)
		switch {
		case err == nil:
			m.clearArchiveIntent(ctx, sb, rec.Checkpoint)
			m.deleteOrphanArchiveCk(ctx, rec.Checkpoint)
		case !errors.Is(err, archives.ErrLost):
			log.WithFunc("pool.reconcileOwnRow").Warnf(ctx, "drop archive row %s, keeping ck %s: %v", rec.ID, rec.Checkpoint, err)
		}
	}
}

func (m *Manager) startRowRetention(ctx context.Context, id string, epoch int64) error {
	rec, ok, err := m.archives.Get(ctx, id)
	if err != nil || !ok {
		return err
	}
	sb := &types.Sandbox{}
	if err = json.Unmarshal(rec.Claim, sb); err != nil {
		return err
	}
	m.mu.Lock()
	rec.Deadline = m.retentionDeadline(sb.Key)
	m.mu.Unlock()
	if rec.Deadline.IsZero() {
		return nil
	}
	_, err = m.archives.Replace(ctx, rec, epoch)
	return err
}

func (m *Manager) purgeArchiveRow(ctx context.Context, rec archives.Record) {
	logger := log.WithFunc("pool.purgeArchiveRow")
	deleted, err := m.deleteArchiveCk(ctx, rec.Checkpoint)
	if err != nil {
		logger.Warnf(ctx, "purge archive %s: delete ck %s: %v", rec.ID, rec.Checkpoint, err)
		return
	}
	if !deleted {
		return
	}
	switch err := m.archives.Delete(ctx, rec.ID, rec.Epoch); {
	case errors.Is(err, archives.ErrLost):
		return
	case err != nil:
		logger.Warnf(ctx, "purge archive %s: %v", rec.ID, err)
		return
	}
	if !rec.Consumed {
		m.counters.archiveDeletes.Add(1)
		m.recordUsage(ctx, usage.Event{Event: "archive_delete", ID: rec.ID, Reference: rec.Checkpoint, Tenant: rec.Tenant})
	}
	logger.Infof(ctx, "purged archive %s of %s", rec.ID, rec.Owner)
}

func (m *Manager) archiveRowed(sb *types.Sandbox) bool {
	return m.archives != nil && sb.ArchiveCk != "" && sb.ArchiveEpoch != 0
}

func (m *Manager) rowFollows(sb *types.Sandbox) bool {
	return m.archiveRowed(sb) || m.replicaRowed(sb) && sb.HibernateSnap != ""
}

func (m *Manager) rowRewriteDue(sb *types.Sandbox) bool {
	return m.rowFollows(sb) || sb.ArchivePending != "" || sb.ReplicaPending != "" && sb.HibernateSnap != ""
}

func (m *Manager) expiryDropsRow(sb *types.Sandbox) bool {
	return m.archiveRowed(sb) || m.archives != nil && sb.HasReplica() && !m.archivesAtDeadline(sb)
}
