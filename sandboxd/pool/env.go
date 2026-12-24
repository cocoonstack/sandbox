package pool

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/cocoonstack/sandbox/sandboxd/types"
)

const envWriteLimit = 8

// SetEnv replaces a claim's env, an empty map clearing it; a change to its guest entries needs a running guest and is written there at once.
func (m *Manager) SetEnv(ctx context.Context, id string, env types.Env, tenant string) error {
	return m.writeEnv(ctx, id, tenant, "set", func(types.Env) types.Env { return env })
}

// PatchEnv sets or removes the named entries of a claim's env and keeps the rest; an unchanged result repairs a running guest's env file.
func (m *Manager) PatchEnv(ctx context.Context, id string, patch types.EnvPatch, tenant string) error {
	return m.writeEnv(ctx, id, tenant, "patch", patch.Apply)
}

// Env reads a claim's env with host-only values dropped; a tenant reaches only its own claims.
func (m *Manager) Env(id, tenant string) (types.Env, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sb := m.claimed[id]
	if sb == nil || !tenantOwns(tenant, sb.Tenant) {
		return nil, ErrUnknownSandbox
	}
	return sb.Env.Redacted(), nil
}

func (m *Manager) writeEnv(ctx context.Context, id, tenant, verb string, next func(types.Env) types.Env) error {
	unlock := sync.OnceFunc(m.recs.lockRec(id))
	defer unlock()
	sb, ok := m.byID(id)
	if !ok || !tenantOwns(tenant, sb.Tenant) {
		return ErrUnknownSandbox
	}
	// A guest write must not race a capture
	locked := sb.Transition.TryLock()
	if locked {
		defer sb.Transition.Unlock()
	}
	m.mu.Lock()
	if err := m.servingErrLocked(sb); err != nil {
		m.mu.Unlock()
		return err
	}
	prev, sock, failed := sb.Env, sb.VsockSocket, sb.Failed != ""
	env := next(prev)
	if len(env) == 0 {
		env = nil
	}
	if err := env.ValidateStored(); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("%w: %w", ErrBadEnv, err)
	}
	if err := m.checkEnv(env); err != nil {
		m.mu.Unlock()
		return err
	}
	if fresh := env.InjectsChanged(prev); fresh != nil {
		if gap := m.view.Load().out.InjectGap(sb, fresh); len(gap) > 0 {
			m.mu.Unlock()
			return fmt.Errorf("%w: inject %s", ErrBadEnv, strings.Join(gap, ", "))
		}
	}
	changed := !env.SameGuest(prev)
	paused := !locked || !runningShaped(sb)
	refusal := ErrPaused
	if failed {
		refusal = ErrFailed
	}
	if changed && paused {
		m.mu.Unlock()
		return refusal
	}
	was := sb.GuestEnvStale
	same, stale := env.Equal(prev), was || changed
	rowed, deliver := m.rowRewriteDue(sb), !paused && (same || stale)
	if same {
		m.mu.Unlock()
	} else {
		sb.SetEnv(env)
		sb.GuestEnvStale = stale
		js := m.store.set(sb)
		m.mu.Unlock()
		if err := m.store.commit(js); err != nil {
			m.undoCommit(ctx, sb, func() bool { return sb.Env.Equal(env) }, func() {
				sb.SetEnv(prev)
				if changed {
					sb.GuestEnvStale = was
				}
			})
			return fmt.Errorf("%s env %s: persist claims: %w", verb, id, err)
		}
	}
	unlock()
	if rowed {
		if err := m.rewriteArchiveRow(ctx, sb, locked); err != nil {
			return fmt.Errorf("%s env %s: %w", verb, id, err)
		}
	}
	if !deliver {
		if same && stale {
			return refusal
		}
		return nil
	}
	err := m.eng.WriteGuestEnv(ctx, sock, env.GuestFile())
	m.mu.Lock()
	sb.GuestEnvStale = err != nil
	m.mu.Unlock()
	if err != nil {
		return fmt.Errorf("%s env %s: write to the guest: %w", verb, id, err)
	}
	return nil
}

// deliverEnv writes each claim's guest env file before it is handed out; an inherited guest holds its source's file, so it is rewritten even when empty.
func (m *Manager) deliverEnv(ctx context.Context, sbs []*types.Sandbox, inherited bool) error {
	if !inherited && !slices.ContainsFunc(sbs, func(sb *types.Sandbox) bool { return sb.Env.HasGuest() }) {
		return nil
	}
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(envWriteLimit)
	for _, sb := range sbs {
		if !inherited && !sb.Env.HasGuest() {
			continue
		}
		group.Go(func() error {
			if err := m.eng.WriteGuestEnv(groupCtx, sb.VsockSocket, sb.Env.GuestFile()); err != nil {
				return fmt.Errorf("deliver env to %s: %w", sb.VMName, err)
			}
			return nil
		})
	}
	return group.Wait()
}

func (m *Manager) checkEnv(env types.Env) error {
	if err := m.view.Load().out.CheckEnv(env); err != nil {
		return fmt.Errorf("%w: %w", ErrBadEnv, err)
	}
	return nil
}

func (m *Manager) checkInjects(v *configView, sbs []*types.Sandbox) error {
	for _, sb := range sbs {
		if !sb.Env.HasInject() {
			continue
		}
		if gap := v.out.InjectGap(sb, sb.Env); len(gap) > 0 {
			return fmt.Errorf("%w: inject %s", ErrBadEnv, strings.Join(gap, ", "))
		}
	}
	return nil
}

// heldGuestEnv reports whether sb's guest holds an env file; the caller holds sb.Transition, so no guest write races its capture.
func (m *Manager) heldGuestEnv(sb *types.Sandbox) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sb.Env.HasGuest() || sb.GuestEnvStale
}
