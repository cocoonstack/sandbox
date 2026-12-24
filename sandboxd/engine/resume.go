package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/cocoonstack/sandbox/protocol/wire"
)

func (e *Engine) Resume(ctx context.Context, vsockSocket string) error {
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := e.silkdOnce[*wire.Done](ctx, vsockSocket, wire.Resume{UnixMs: uint64(time.Now().UnixMilli())}); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	return nil
}
