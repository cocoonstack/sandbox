package pool

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/poolset"
	"github.com/cocoonstack/sandbox/sandboxd/utils"
)

type poolStore struct {
	path string

	seq     atomic.Uint64 // sequence source; bumped under the manager mutex (apply order)
	mu      sync.Mutex
	written uint64 // highest sequence on disk; guarded by mu
}

func newPoolStore(dataDir string) *poolStore {
	return &poolStore{path: filepath.Join(dataDir, "pools.json")}
}

// load returns the last applied set, or nil when the node has never applied one.
func (s *poolStore) load() (*poolset.Set, error) {
	set, found, err := readJSONFile[poolset.Set](s.path, "pools file")
	if err != nil || !found {
		return nil, err
	}
	return &set, nil
}

// commit durably writes the applied set; a seq no newer than the last written is a no-op.
func (s *poolStore) commit(seq uint64, set poolset.Set) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.written {
		return nil
	}
	raw, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("encode pools file: %w", err)
	}
	if err := utils.WriteFileSync(s.path, raw); err != nil {
		return err
	}
	s.written = seq
	return nil
}

// adoptPools lays the API-applied set over the config seed: the cell's set with a meta store, else pools.json.
func (m *Manager) adoptPools(ctx context.Context) error {
	logger := log.WithFunc("pool.adoptPools")
	set, err := m.poolStore.load()
	if err != nil {
		return err
	}
	from := m.poolStore.path
	if m.poolShared != nil {
		shared, version, err := m.poolShared.Load(ctx)
		switch {
		case err != nil:
			logger.Warnf(ctx, "cell pool set unreadable (%v); serving %s until it syncs", err, from)
		case shared == nil:
			if set != nil {
				logger.Warnf(ctx, "%s is ignored: the cell has no API-applied pool set yet; PUT /v1/pools to share one", from)
			}
			return nil
		default:
			if _, err := m.desiredPools(shared.Pools); err != nil {
				logger.Warnf(ctx, "the cell pool set does not fit this node (%v); serving %s", err, from)
				break
			}
			if err := m.poolStore.commit(m.poolStore.seq.Add(1), poolset.Set{ConfigSeed: m.configSeedHash, Pools: shared.Pools}); err != nil {
				return err
			}
			set, m.poolVersion, from = shared, version, "the cell pool set"
		}
	}
	if set == nil {
		return nil
	}
	if set.ConfigSeed != m.configSeedHash {
		logger.Warnf(ctx, "config.json pools differ from the API-applied set in %s, which overrides them", from)
	}
	desired, restoreErr := m.desiredPools(set.Pools)
	if restoreErr != nil {
		return fmt.Errorf("restore pools from %s: %w", from, restoreErr)
	}
	clear(m.pools)
	for key, spec := range desired {
		m.pools[key] = newPool(spec)
	}
	logger.Infof(ctx, "restored %d API-applied pools from %s", len(set.Pools), from)
	return nil
}

// poolSeedHash digests a pool set's warm-target shape, order-independent, without its config-owned fields.
func poolSeedHash(specs []config.PoolSpec) string {
	shaped := slices.Clone(specs)
	for i := range shaped {
		for _, f := range shaped[i].ConfigOwned() {
			f.Value.SetZero()
		}
	}
	slices.SortFunc(shaped, func(a, b config.PoolSpec) int { return a.Compare(b.PoolKey) })
	return utils.DigestHex(shaped)
}

func readJSONFile[T any](path, what string) (T, bool, error) {
	var v T
	raw, err := os.ReadFile(path) //nolint:gosec // callers pass files under the node's data dir
	if errors.Is(err, fs.ErrNotExist) {
		return v, false, nil
	}
	if err != nil {
		return v, false, fmt.Errorf("read %s: %w", what, err)
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, false, fmt.Errorf("parse %s: %w", what, err)
	}
	return v, true, nil
}
