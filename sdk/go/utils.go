package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/cocoonstack/sandbox/protocol/wire"
	"github.com/cocoonstack/sandbox/sdk/go/silkd"
)

// respPtr is a frame type's pointer form, so a non-Response T fails to compile.
type respPtr[T any] interface {
	*T
	wire.Response
}

type chunkSink func([]byte) error

func (s *Sandbox) rpc(ctx context.Context, req wire.Request, serve func(*silkd.Conn) error) error {
	return s.retryMoved(ctx, func() error {
		conn, l, err := s.call(ctx, req)
		if err != nil {
			return err
		}
		defer l.close()
		return l.done(serve(conn))
	})
}

func (s *Sandbox) doneRPC(ctx context.Context, req wire.Request) error {
	return s.rpc(ctx, req, func(conn *silkd.Conn) error { return terminalErr(ctx, conn) })
}

// uploadRPC streams r as full Data frames after req and expects Done; an early terminal frame is the guest rejecting the upload and stops the stream.
func (s *Sandbox) uploadRPC(ctx context.Context, req wire.Request, r io.Reader) error {
	conn, l, err := s.call(ctx, req)
	if err != nil {
		return err
	}
	defer l.close()
	terminal := make(chan error, 1)
	go func() { terminal <- terminalErr(ctx, conn) }()
	size := wire.BulkChunk
	if sized, ok := r.(interface{ Len() int }); ok {
		size = max(min(size, sized.Len()), 1)
	}
	buf := make([]byte, size)
	for last := false; !last; {
		select {
		case termErr := <-terminal:
			return l.done(termErr)
		default:
		}
		var n int
		if n, last, err = readChunk(r, buf); err != nil {
			return err
		}
		if n > 0 {
			if sendErr := conn.Send(&wire.Data{Data: buf[:n]}); sendErr != nil {
				return cmp.Or(<-terminal, sendErr)
			}
		}
	}
	if err = conn.Send(wire.DataEnd{}); err != nil {
		return cmp.Or(<-terminal, err)
	}
	return l.done(<-terminal)
}

func (s *Sandbox) downloadRPC(ctx context.Context, req wire.Request, sink chunkSink) error {
	return s.rpc(ctx, req, func(conn *silkd.Conn) error { return drainData(ctx, conn, sink) })
}

func (s *Sandbox) oneShotRPC[T any, PT respPtr[T]](ctx context.Context, req wire.Request) (*T, error) {
	var v *T
	err := s.rpc(ctx, req, func(conn *silkd.Conn) (err error) {
		v, err = expect[T, PT](ctx, conn)
		return err
	})
	return v, err
}

func (s *Sandbox) collectRPC[T any, PT respPtr[T]](ctx context.Context, req wire.Request) ([]T, error) {
	var out []T
	for v, err := range s.streamRPC[T, PT](ctx, req) {
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// streamRPC sends req and yields each streamed frame of type T until Done; breaking out closes the connection, which ends the guest-side producer.
func (s *Sandbox) streamRPC[T any, PT respPtr[T]](ctx context.Context, req wire.Request) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		err := s.retryMoved(ctx, func() error {
			conn, l, err := s.call(ctx, req)
			if err != nil {
				return err
			}
			defer l.close()
			for {
				resp, err := recv(ctx, conn)
				if err != nil {
					return err
				}
				if v, ok := resp.(PT); ok {
					if !yield(*v, nil) {
						return nil
					}
					continue
				}
				switch r := resp.(type) {
				case *wire.Done:
					l.reuse()
					return nil
				case *wire.ErrorResp:
					l.reuse()
					return r
				default:
					return unexpected(resp)
				}
			}
		})
		if err != nil {
			var zero T
			yield(zero, err)
		}
	}
}

func (s *Sandbox) open[T any, PT respPtr[T]](ctx context.Context, req wire.Request, start func(*silkd.Conn, *lease, *T)) error {
	return s.retryMoved(ctx, func() error {
		conn, l, err := s.call(ctx, req)
		if err != nil {
			return err
		}
		first, err := expect[T, PT](ctx, conn)
		if err != nil {
			return l.done(err)
		}
		start(conn, l, first)
		return nil
	})
}

// pumpStdio copies stdout/stderr frames to the writers until the terminal frame: exit carries the code, done means the stream ended without one; pid is the one started reported, zero before it.
func pumpStdio(ctx context.Context, conn *silkd.Conn, stdout, stderr io.Writer) (pid uint32, code int32, exited bool, err error) {
	stdout = cmp.Or(stdout, io.Discard)
	stderr = cmp.Or(stderr, io.Discard)
	for {
		resp, err := recv(ctx, conn)
		if err != nil {
			return pid, 0, false, err
		}
		switch resp := resp.(type) {
		case *wire.Started:
			pid = resp.PID
		case *wire.Stdout:
			if _, err := stdout.Write(resp.Data); err != nil {
				return pid, 0, false, &callerError{err}
			}
		case *wire.Stderr:
			if _, err := stderr.Write(resp.Data); err != nil {
				return pid, 0, false, &callerError{err}
			}
		case *wire.Exit:
			return pid, resp.Code, true, nil
		case *wire.Done:
			return pid, 0, false, nil
		case *wire.ErrorResp:
			return pid, 0, false, resp
		default:
			return pid, 0, false, unexpected(resp)
		}
	}
}

// drainData consumes Data frames into sink until Done; sink must not retain its argument.
func drainData(ctx context.Context, conn *silkd.Conn, sink chunkSink) error {
	for {
		resp, err := recv(ctx, conn)
		if err != nil {
			return err
		}
		switch r := resp.(type) {
		case *wire.DataResp:
			if err := sink(r.Data); err != nil {
				return &callerError{err}
			}
		case *wire.Done:
			return nil
		case *wire.ErrorResp:
			return r
		default:
			return unexpected(resp)
		}
	}
}

func terminalErr(ctx context.Context, conn *silkd.Conn) error {
	_, err := expect[wire.Done](ctx, conn)
	return err
}

func expect[T any, PT respPtr[T]](ctx context.Context, conn *silkd.Conn) (*T, error) {
	resp, err := recv(ctx, conn)
	if err != nil {
		return nil, err
	}
	if v, ok := resp.(PT); ok {
		return v, nil
	}
	if e, ok := resp.(*wire.ErrorResp); ok {
		return nil, e
	}
	return nil, unexpected(resp)
}

// recv reads one frame, translating a canceled ctx and an early EOF; a bulk frame's Data is valid until the next read.
func recv(ctx context.Context, conn *silkd.Conn) (wire.Response, error) {
	resp, err := conn.RecvTransient()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("connection closed before a terminal frame: %w", io.ErrUnexpectedEOF)
		}
		return nil, err
	}
	return resp, nil
}

func unexpected(resp wire.Response) error {
	return fmt.Errorf("unexpected frame %q", resp.RespType())
}

// sendChunks feeds b to conn in frames of at most size bytes, so no frame outgrows the protocol cap.
func sendChunks(conn *silkd.Conn, size int, frame func([]byte) wire.Request, b []byte) (int, error) {
	sent := 0
	for len(b) > 0 {
		chunk := b[:min(len(b), size)]
		if err := conn.Send(frame(chunk)); err != nil {
			return sent, err
		}
		sent += len(chunk)
		b = b[len(chunk):]
	}
	return sent, nil
}

// readChunk fills buf from r, so a reader that yields small reads still sends full frames; last is true at EOF.
func readChunk(r io.Reader, buf []byte) (int, bool, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if errors.Is(err, io.EOF) {
			return n, true, nil
		}
		if err != nil {
			return n, false, err
		}
	}
	return n, false, nil
}

func bodyReader(b []byte) io.Reader {
	if b == nil {
		return nil
	}
	return bytes.NewReader(b)
}
