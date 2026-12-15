// Package tcptransport implements stdlib net.Conn ByteStream ServerTransport and
// ClientTransport for TCP and Unix Domain Sockets (UDS).
package tcptransport

import (
	"context"
	stderrors "errors"
	"io"
	"net"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/transport"
)

// ServerTransport accepts TCP or UDS connections as transport.ByteStreams.
type ServerTransport struct {
	network  string
	listener net.Listener

	mu     sync.Mutex
	closed bool
}

// Listen creates a ServerTransport immediately bound to network ("tcp", "unix", etc.) and address.
func Listen(network, address string) (*ServerTransport, error) {
	if network == "" {
		network = "tcp"
	}
	ln, err := net.Listen(network, address)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "failed to bind listener", err)
	}
	return &ServerTransport{
		network:  network,
		listener: ln,
	}, nil
}

func (s *ServerTransport) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *ServerTransport) Serve(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream)) error {
	if s.listener == nil {
		return errors.New(errors.CodeFailedPrecondition, "tcp ServerTransport listener is nil")
	}

	stopWatcher := context.AfterFunc(ctx, func() {
		_ = s.Close(context.Background())
	})
	defer stopWatcher()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || stderrors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return errors.Wrap(errors.CodeUnavailable, "accept failed", err)
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			bs := &connByteStream{
				ctx:  ctx,
				conn: c,
				head: transport.StreamHead{
					Scheme: s.network,
					Attrs: map[string]string{
						"remote_addr": c.RemoteAddr().String(),
						"local_addr":  c.LocalAddr().String(),
					},
				},
			}
			onStream(ctx, bs)
		}(conn)
	}
}

func (s *ServerTransport) ServePackets(context.Context, func(context.Context, transport.PacketStream)) error {
	return errors.New(errors.CodeUnimplemented, "tcptransport is a native ByteStream transport")
}

func (s *ServerTransport) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

// ClientTransport dials TCP or UDS connections returning transport.ByteStreams.
type ClientTransport struct {
	defaultNetwork string
	dialer         net.Dialer
}

// NewClientTransport creates a ClientTransport defaulting to network ("tcp" if empty).
func NewClientTransport(defaultNetwork string) *ClientTransport {
	if defaultNetwork == "" {
		defaultNetwork = "tcp"
	}
	return &ClientTransport{defaultNetwork: defaultNetwork}
}

func (c *ClientTransport) IsSingleSession() bool { return false }

func (c *ClientTransport) OpenByteStream(ctx context.Context, target transport.Target, head transport.StreamHead) (transport.ByteStream, error) {
	netw := target.Network
	if netw == "" {
		netw = c.defaultNetwork
	}
	conn, err := c.dialer.DialContext(ctx, netw, target.Address)
	if err != nil {
		return nil, errors.Wrap(errors.CodeUnavailable, "tcp dial failed", err).WithRetryable(true)
	}
	h := head.Clone()
	if h.Scheme == "" {
		h.Scheme = netw
	}
	if h.Attrs == nil {
		h.Attrs = make(map[string]string)
	}
	h.Attrs["remote_addr"] = conn.RemoteAddr().String()
	h.Attrs["local_addr"] = conn.LocalAddr().String()

	return &connByteStream{
		ctx:  ctx,
		conn: conn,
		head: h,
	}, nil
}

func (c *ClientTransport) OpenPacketStream(context.Context, transport.Target, transport.StreamHead) (transport.PacketStream, error) {
	return nil, errors.New(errors.CodeUnimplemented, "tcptransport is a native ByteStream transport")
}

func (c *ClientTransport) Close(context.Context) error { return nil }

type connByteStream struct {
	ctx  context.Context
	conn net.Conn

	mu       sync.Mutex
	head     transport.StreamHead
	trailers message.Metadata
}

func (s *connByteStream) Context() context.Context { return s.ctx }

func (s *connByteStream) Head() transport.StreamHead {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Clone()
}

func (s *connByteStream) WriteHead(_ context.Context, head transport.StreamHead) error {
	s.mu.Lock()
	s.head = head.Clone()
	s.mu.Unlock()
	return nil
}

func (s *connByteStream) Reader() io.Reader { return s.conn }
func (s *connByteStream) Writer() io.Writer { return s.conn }
func (s *connByteStream) Flush() error      { return nil }

func (s *connByteStream) Trailers() message.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trailers.Clone()
}

func (s *connByteStream) WriteTrailers(trailers message.Metadata) error {
	s.mu.Lock()
	s.trailers = trailers.Clone()
	s.mu.Unlock()
	return nil
}

func (s *connByteStream) CloseWrite() error {
	if cw, ok := s.conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (s *connByteStream) Close() error {
	return s.conn.Close()
}
