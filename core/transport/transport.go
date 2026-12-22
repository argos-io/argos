// Package transport defines the two-tier physical stream primitives
// (ByteStream and PacketStream), protocol-owned Framer adaptation, and
// Server/Client transport boundaries.
package transport

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"maps"
	"slices"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

const (
	DefaultMaxRecvMsgSize      = 4 << 20  // 4 MiB
	DefaultMaxSendMsgSize      = 4 << 20  // 4 MiB
	DefaultMaxDecompressedSize = 16 << 20 // 16 MiB
)

// StreamHead carries transport-level metadata observed when opening or accepting a stream.
type StreamHead struct {
	Scheme      string
	Method      string
	Path        string
	Query       map[string][]string
	Headers     message.Metadata
	Attrs       map[string]string
	PeekedBytes []byte
}

// Clone returns an independent copy of StreamHead.
func (h StreamHead) Clone() StreamHead {
	cp := h
	if h.Query != nil {
		cp.Query = make(map[string][]string, len(h.Query))
		for k, v := range h.Query {
			cp.Query[k] = slices.Clone(v)
		}
	}
	cp.Headers = h.Headers.Clone()
	if h.Attrs != nil {
		cp.Attrs = maps.Clone(h.Attrs)
	}
	cp.PeekedBytes = slices.Clone(h.PeekedBytes)
	return cp
}

type streamHeadContextKey struct{}

// WithStreamHead attaches an immutable clone of head to ctx so protocol codecs can inspect
// request metadata during response encoding without widening EnvelopeCodec signatures.
func WithStreamHead(ctx context.Context, head StreamHead) context.Context {
	return context.WithValue(ctx, streamHeadContextKey{}, head.Clone())
}

// StreamHeadFromContext retrieves the transport.StreamHead attached via WithStreamHead.
func StreamHeadFromContext(ctx context.Context) (StreamHead, bool) {
	if ctx == nil {
		return StreamHead{}, false
	}
	head, ok := ctx.Value(streamHeadContextKey{}).(StreamHead)
	if !ok {
		return StreamHead{}, false
	}
	return head.Clone(), true
}

// Packet represents a single framed message unit moving between Wire and Codec layers.
// Filters borrow packets for the call. Copy retained data; do not retain stream handles.
type Packet struct {
	Headers  message.Metadata
	Attrs    map[string]string
	Payload  []byte
	Trailers message.Metadata
	Flags    uint8
	More     bool
	Delivery message.Delivery
	Extra    []*Packet
}

// ByteStream abstracts raw byte-oriented streams (TCP, TLS, UDS, Stdio, MemPipe, HTTP Body).
type ByteStream interface {
	Context() context.Context
	Head() StreamHead
	WriteHead(ctx context.Context, head StreamHead) error
	Reader() io.Reader
	Writer() io.Writer
	Flush() error
	Trailers() message.Metadata
	WriteTrailers(trailers message.Metadata) error
	CloseWrite() error
	Close() error
}

// PacketStream abstracts frame-delimited streams (WS, UDP, MQ, MemBus) or framed ByteStreams.
type PacketStream interface {
	Context() context.Context
	Head() StreamHead
	WriteHead(ctx context.Context, head StreamHead) error
	ReadPacket(ctx context.Context) (*Packet, error)
	WritePacket(ctx context.Context, pkt *Packet) error
	Trailers() message.Metadata
	WriteTrailers(trailers message.Metadata) error
	CloseWrite() error
	Close() error
}

// Framer belongs to the protocol layer and splits/frames Packets over a ByteStream
// while strictly enforcing maximum frame size limits.
type Framer interface {
	Name() string
	ReadPacket(r io.Reader, maxBytes int) (*Packet, error)
	WritePacket(w io.Writer, pkt *Packet, maxBytes int) error
}

// ByteStreamFramer is an optional Framer extension that inspects the underlying
// ByteStream (for example HTTP response status/Content-Type headers) before framing.
type ByteStreamFramer interface {
	Framer
	ReadByteStreamPacket(bs ByteStream, maxBytes int) (*Packet, error)
}

// EarlyResponseObserver is optionally implemented by client ByteStreams or PacketStreams
// (such as HTTP) that can report whether peer response headers arrived before request
// body transmission completed.
type EarlyResponseObserver interface {
	ResponseReady() bool
}

// HasEarlyResponse unwraps core PacketStream wrappers and reports whether the underlying
// stream has already received an early response from the peer.
func HasEarlyResponse(ps PacketStream) bool {
	for ps != nil {
		if ero, ok := ps.(EarlyResponseObserver); ok {
			return ero.ResponseReady()
		}
		switch s := ps.(type) {
		case *recvLimitedStream:
			ps = s.PacketStream
		case *filteredPacketStream:
			ps = s.PacketStream
		case *framedPacketStream:
			if ero, ok := s.bs.(EarlyResponseObserver); ok {
				return ero.ResponseReady()
			}
			return false
		default:
			return false
		}
	}
	return false
}

// Frame adapts a ByteStream into a PacketStream using the protocol's Framer.
func Frame(bs ByteStream, framer Framer, maxRecvBytes, maxSendBytes int) PacketStream {
	if maxRecvBytes <= 0 {
		maxRecvBytes = DefaultMaxRecvMsgSize
	}
	if maxSendBytes <= 0 {
		maxSendBytes = DefaultMaxSendMsgSize
	}
	return &framedPacketStream{
		bs:           bs,
		framer:       framer,
		maxRecvBytes: maxRecvBytes,
		maxSendBytes: maxSendBytes,
	}
}

type framedPacketStream struct {
	bs           ByteStream
	framer       Framer
	maxRecvBytes int
	maxSendBytes int
	readMu       sync.Mutex
	writeMu      sync.Mutex
	bufReader    io.Reader
}

type lockedByteStream interface {
	WithLockedReader(func(io.Reader) (*Packet, error)) (*Packet, error)
}

type bufferedByteStream struct {
	ByteStream
	fps *framedPacketStream
}

func (b *bufferedByteStream) Reader() io.Reader {
	return b.fps.readerLocked()
}

func (b *bufferedByteStream) ResponseReady() bool {
	if ero, ok := b.ByteStream.(EarlyResponseObserver); ok {
		return ero.ResponseReady()
	}
	return false
}

func (f *framedPacketStream) readerLocked() io.Reader {
	if f.bufReader != nil {
		return f.bufReader
	}
	raw := f.bs.Reader()
	if raw == nil {
		return nil
	}
	if _, ok := raw.(io.ByteReader); ok {
		f.bufReader = raw
	} else {
		f.bufReader = bufio.NewReaderSize(raw, 8<<10)
	}
	return f.bufReader
}

func (f *framedPacketStream) Context() context.Context { return f.bs.Context() }
func (f *framedPacketStream) Head() StreamHead         { return f.bs.Head() }
func (f *framedPacketStream) WriteHead(ctx context.Context, head StreamHead) error {
	return f.bs.WriteHead(ctx, head)
}
func (f *framedPacketStream) Trailers() message.Metadata { return f.bs.Trailers() }
func (f *framedPacketStream) WriteTrailers(trailers message.Metadata) error {
	return f.bs.WriteTrailers(trailers)
}
func (f *framedPacketStream) CloseWrite() error { return f.bs.CloseWrite() }
func (f *framedPacketStream) Close() error      { return f.bs.Close() }

func (f *framedPacketStream) ReadPacket(ctx context.Context) (*Packet, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}
	if f.framer == nil {
		return nil, errors.New(errors.CodeInternal, "framedPacketStream has nil framer")
	}
	f.readMu.Lock()
	defer f.readMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, errors.From(err)
	}
	var (
		pkt *Packet
		err error
	)
	if bsf, ok := f.framer.(ByteStreamFramer); ok {
		targetBS := f.bs
		if _, hasLocked := f.bs.(lockedByteStream); !hasLocked {
			targetBS = &bufferedByteStream{ByteStream: f.bs, fps: f}
		}
		pkt, err = bsf.ReadByteStreamPacket(targetBS, f.maxRecvBytes)
	} else if lr, hasLocked := f.bs.(lockedByteStream); hasLocked {
		pkt, err = lr.WithLockedReader(func(r io.Reader) (*Packet, error) {
			return f.framer.ReadPacket(r, f.maxRecvBytes)
		})
	} else {
		pkt, err = f.framer.ReadPacket(f.readerLocked(), f.maxRecvBytes)
	}
	if err != nil {
		return nil, err
	}
	return pkt, nil
}

func (f *framedPacketStream) WritePacket(ctx context.Context, pkt *Packet) error {
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}
	if f.framer == nil {
		return errors.New(errors.CodeInternal, "framedPacketStream has nil framer")
	}
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return errors.From(err)
	}
	if err := f.framer.WritePacket(f.bs.Writer(), pkt, f.maxSendBytes); err != nil {
		return err
	}
	return f.bs.Flush()
}

// PeekByteStream performs a single bounded initial read on bs so a protocol Negotiator
// can inspect wire magic bytes without consuming them from subsequent protocol readers.
// It does not force waiting for 8 bytes so valid short frames (e.g. 3B NDJSON, 4B
// length-prefixed empty frame, 5B envelope5 empty frame) negotiate immediately.
func PeekByteStream(bs ByteStream, maxPeek int) (ByteStream, []byte, error) {
	if bs == nil {
		return nil, nil, errors.New(errors.CodeInvalidArgument, "cannot peek nil ByteStream")
	}
	head := bs.Head()
	if len(head.PeekedBytes) > 0 {
		return bs, head.PeekedBytes, nil
	}
	if maxPeek <= 0 {
		maxPeek = 64
	}
	buf := make([]byte, maxPeek)
	n, err := bs.Reader().Read(buf)
	if n == 0 && err != nil {
		return bs, nil, err
	}
	peeked := slices.Clone(buf[:n])
	head.PeekedBytes = peeked
	peekBuf := bytes.NewReader(peeked)
	wrapped := &peekedByteStream{
		ByteStream: bs,
		head:       head,
		peekBuf:    peekBuf,
		reader:     io.MultiReader(peekBuf, bs.Reader()),
	}
	return wrapped, peeked, nil
}

type peekedByteStream struct {
	ByteStream
	head    StreamHead
	peekBuf *bytes.Reader
	reader  io.Reader
}

func (p *peekedByteStream) Head() StreamHead  { return p.head.Clone() }
func (p *peekedByteStream) Reader() io.Reader { return p.reader }

func (p *peekedByteStream) ResponseReady() bool {
	if ero, ok := p.ByteStream.(EarlyResponseObserver); ok {
		return ero.ResponseReady()
	}
	return false
}

func (p *peekedByteStream) WithLockedReader(fn func(io.Reader) (*Packet, error)) (*Packet, error) {
	if lr, ok := p.ByteStream.(lockedByteStream); ok {
		return lr.WithLockedReader(func(r io.Reader) (*Packet, error) {
			if p.peekBuf == nil || p.peekBuf.Len() == 0 {
				return fn(r)
			}
			return fn(io.MultiReader(p.peekBuf, r))
		})
	}
	return fn(p.reader)
}

// Target identifies a dial destination for a ClientTransport.
type Target struct {
	Address  string
	Network  string
	Metadata map[string]string
}

// ServerTransport accepts inbound ByteStreams or PacketStreams.
// Implementations only need to handle their native tier and may return CodeUnimplemented for the other.
type ServerTransport interface {
	Serve(ctx context.Context, onStream func(ctx context.Context, bs ByteStream)) error
	ServePackets(ctx context.Context, onPacketStream func(ctx context.Context, ps PacketStream)) error
	Addr() string
	Close(ctx context.Context) error
}

// ClientTransport initiates outbound ByteStreams or PacketStreams.
type ClientTransport interface {
	OpenByteStream(ctx context.Context, target Target, head StreamHead) (ByteStream, error)
	OpenPacketStream(ctx context.Context, target Target, head StreamHead) (PacketStream, error)
	IsSingleSession() bool
	Close(ctx context.Context) error
}

// AcceptStopper stops new accepts without waiting for active connection handlers.
// Server calls Close after draining admitted work and closing idle streams.
type AcceptStopper interface{ StopAccept(context.Context) error }

// MultiplexedServer can enforce admission before splitting a physical
// connection into virtual streams. A non-positive limit disables admission limits.
type MultiplexedServer interface {
	ServeWithLimit(context.Context, func(context.Context, ByteStream), int) error
}
