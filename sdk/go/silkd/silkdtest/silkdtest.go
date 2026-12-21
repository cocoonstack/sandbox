// Package silkdtest fakes a silkd daemon for host-side tests: deterministic frame semantics over any listener, plus the hybrid-vsock muxer handshake for tests that dial a UDS the way sandboxd does.
package silkdtest

import (
	"bufio"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"strings"

	"github.com/cocoonstack/sandbox/protocol/wire"
)

// Serve accepts connections until l closes, serving RPCs back to back on each like silkd.
func Serve(l net.Listener) {
	acceptLoop(l, ServeConn)
}

// ServeConn serves RPCs on an open connection until the peer closes it.
func ServeConn(conn net.Conn) {
	serveConn(conn, bufio.NewReader(conn), serveStateless)
}

// Upgrade hijacks an agent request and answers the 101, handing back the relay connection with any frames sent ahead of the 101.
func Upgrade(w http.ResponseWriter) (net.Conn, error) {
	conn, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: silkd\r\nConnection: Upgrade\r\n\r\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &hijackedConn{Conn: conn, r: brw.Reader}, nil
}

// ListenHybrid serves the muxer handshake on a UDS: each connection must open with "CONNECT <port>", is answered "OK <port>", then speaks the Serve protocol.
func ListenHybrid(sockPath string, port int) (io.Closer, error) {
	l, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	go acceptLoop(l, func(c net.Conn) {
		r := bufio.NewReader(c)
		line, err := r.ReadString('\n')
		if err != nil || strings.TrimSpace(line) != fmt.Sprintf("CONNECT %d", port) {
			_ = c.Close()
			return
		}
		if _, err := fmt.Fprintf(c, "OK %d\n", port); err != nil {
			_ = c.Close()
			return
		}
		serveConn(c, r, serveStateless)
	})
	return l, nil
}

type hijackedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *hijackedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// serveConn answers info and dispatches the other requests until the peer closes; input frames outside an RPC are dropped as silkd drops them.
func serveConn(conn net.Conn, r *bufio.Reader, serve func(net.Conn, *bufio.Reader, wire.Request)) {
	defer func() { _ = conn.Close() }()
	for req := range requests(r) {
		switch req.(type) {
		case *wire.Stdin, *wire.StdinClose, *wire.Data, *wire.DataEnd:
			continue
		case *wire.Info:
			send(conn, &wire.InfoResp{Version: "silkdtest"})
		default:
			serve(conn, r, req)
		}
	}
}

func serveStateless(conn net.Conn, r *bufio.Reader, req wire.Request) {
	switch req := req.(type) {
	case *wire.Exec:
		serveExec(conn, r, req)
	case *wire.PortForward:
		portEcho(conn, r, req.Port)
	default:
		errFrame(conn, wire.KindUnimplemented, "silkdtest: "+req.Op())
	}
}

func acceptLoop(l net.Listener, serve func(net.Conn)) {
	for {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		go serve(conn)
	}
}

func serveExec(conn net.Conn, r *bufio.Reader, req *wire.Exec) {
	if len(req.Argv) == 0 {
		errFrame(conn, wire.KindBadRequest, "empty argv")
		return
	}
	send(conn, &wire.Started{PID: 4242})
	if req.Detach {
		return
	}
	switch req.Argv[0] {
	case "echo":
		send(conn, &wire.Stdout{Data: []byte(strings.Join(req.Argv[1:], " ") + "\n")})
		send(conn, &wire.Exit{Code: 0})
	case "cat":
		for in := range requests(r) {
			switch in := in.(type) {
			case *wire.Stdin:
				send(conn, &wire.Stdout{Data: in.Data})
			case *wire.StdinClose:
				send(conn, &wire.Exit{Code: 0})
				return
			default:
				errFrame(conn, wire.KindBadRequest, "expected stdin")
				return
			}
		}
	case "false":
		send(conn, &wire.Exit{Code: 1})
	case "sleep":
		_, _ = io.Copy(io.Discard, r)
	default:
		errFrame(conn, wire.KindBadRequest, "silkdtest: no such command "+req.Argv[0])
	}
}

func requests(r *bufio.Reader) iter.Seq[wire.Request] {
	return func(yield func(wire.Request) bool) {
		for {
			req, err := recvRequest(r)
			if err != nil || !yield(req) {
				return
			}
		}
	}
}

func recvRequest(r *bufio.Reader) (wire.Request, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	return wire.DecodeRequest([]byte(line))
}

func send(conn net.Conn, resp wire.Response) {
	frame, err := wire.EncodeResponse(resp)
	if err != nil {
		return
	}
	_, _ = conn.Write(append(frame, '\n'))
}
