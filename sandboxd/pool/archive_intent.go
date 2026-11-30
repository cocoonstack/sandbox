package pool

import (
	"context"
	"errors"
	"fmt"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/archives"
	"github.com/cocoonstack/sandbox/sandboxd/store"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func (m *Manager) clearArchiveIntent(ctx context.Context, sb *types.Sandbox, ck string) {
	m.mu.Lock()
	if !m.holdsLocked(sb) || sb.ArchivePending != ck {
		m.mu.Unlock()
		return
	}
	sb.ArchivePending = ""
	js := m.store.set(sb)
	m.mu.Unlock()
	if err := m.store.commit(js); err != nil {
		m.store.recommit(ctx, js)
	}
}

func (m *Manager) settleIntent(ctx context.Context, sb *types.Sandbox, pending string, rec archives.Record, ok bool) (moved bool, err error) {
	m.mu.Lock()
	replica := sb.ReplicaCk
	m.mu.Unlock()
	if ok && rec.Owner == m.nodeID && replica != "" {
		return false, m.restoreReplicaRow(ctx, sb, replica, rec)
	}
	if ok && rec.Owner == m.nodeID {
		err = m.archives.Delete(ctx, sb.ID, rec.Epoch)
		if err == nil {
			return false, nil
		}
		if !errors.Is(err, archives.ErrLost) {
			return false, err
		}
		if rec, ok, err = m.archives.Get(ctx, sb.ID); err != nil {
			return false, err
		}
		if ok && rec.Owner == m.nodeID {
			return false, fmt.Errorf("archive row %s moved under its settle", sb.ID)
		}
	}
	switch {
	case ok:
		return true, nil
	case pending == "":
		return false, nil
	}
	_, err = m.ckpts.ReadMeta(ctx, pending)
	if errors.Is(err, store.ErrNotFound) {
		return true, nil
	}
	return false, err
}

func (m *Manager) restoreReplicaRow(ctx context.Context, sb *types.Sandbox, replica string, rec archives.Record) error {
	m.mu.Lock()
	sb.ArchiveEpoch = rec.Epoch
	m.mu.Unlock()
	if rec.Checkpoint == replica || rec.Consumed {
		return nil
	}
	epoch, err := m.replaceReplica(ctx, sb, replica)
	if err != nil {
		return err
	}
	m.mu.Lock()
	sb.ArchiveEpoch = epoch
	m.mu.Unlock()
	return nil
}

func (m *Manager) resolveIntent(ctx context.Context, sb *types.Sandbox) error {
	if m.archives == nil {
		return nil
	}
	if err := m.settleReplicaIntent(ctx, sb); err != nil {
		return err
	}
	m.mu.Lock()
	pending := sb.ArchivePending
	m.mu.Unlock()
	if pending == "" {
		return nil
	}
	rec, ok, err := m.archives.Get(ctx, sb.ID)
	if err != nil {
		return err
	}
	moved, err := m.settleIntent(ctx, sb, pending, rec, ok)
	switch {
	case err != nil:
		return err
	case moved:
		m.deleteUnrowed(ctx, sb, rec)
		m.dropAdopted(ctx, sb)
		return ErrUnknownSandbox
	}
	m.clearArchiveIntent(ctx, sb, pending)
	m.deleteOrphanArchiveCk(ctx, pending)
	return nil
}

func (m *Manager) settleIntents(ctx context.Context) {
	m.mu.Lock()
	var pending []*types.Sandbox
	for id, sb := range m.claimed {
		if _, busy := m.archiving[id]; (sb.ArchivePending != "" || sb.ReplicaPending != "") && !busy {
			pending = append(pending, sb)
		}
	}
	m.mu.Unlock()
	for _, sb := range pending {
		sb.Transition.Lock()
		if err := m.resolveIntent(ctx, sb); err != nil && !errors.Is(err, ErrUnknownSandbox) {
			log.WithFunc("pool.settleIntents").Warnf(ctx, "settle archive intent of %s: %v", sb.ID, err)
		}
		sb.Transition.Unlock()
	}
}
