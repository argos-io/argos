package binary

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
	"github.com/argos-io/argos/core/peer"
	"github.com/argos-io/argos/core/transport"
	"github.com/argos-io/argos/plugin/framer/lengthprefixed"
)

var (
	_ transport.ServerTransport = (*MuxServerTransport)(nil)
	_ transport.AcceptStopper   = (*MuxServerTransport)(nil)
)

// MuxServerTransport adapts a ByteStream ServerTransport (TCP/TLS/UDS/MemPipe)
// so a single physical connection can multiplex concurrent Unary RPCs,
// ServerStreams, ClientStreams, BidiStreams, and L2 Ping/Pong frames while
// remaining backward-compatible with non-multiplexed binary and non-binary streams.
type MuxServerTransport struct {
	underlying transport.ServerTransport
	maxRecv    int
	maxSend    int

	mu      sync.Mutex
	closing bool
	conns   map[*srvMuxConn]struct{}
}

// WrapMuxServerTransport wraps underlying to demultiplex concurrent Argos Binary
// streams per streamID over shared physical connections.
func WrapMuxServerTransport(underlying transport.ServerTransport, opts ...MuxOption) *MuxServerTransport {
	cfg := &MuxClientTransport{
		maxRecv: transport.DefaultMaxRecvMsgSize,
		maxSend: transport.DefaultMaxSendMsgSize,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	return &MuxServerTransport{
		underlying: underlying,
		maxRecv:    cfg.effectiveMaxRecv(),
		maxSend:    cfg.effectiveMaxSend(),
		conns:      make(map[*srvMuxConn]struct{}),
	}
}

func (m *MuxServerTransport) Addr() string {
	if m == nil || m.underlying == nil {
		return ""
	}
	return m.underlying.Addr()
}

func (m *MuxServerTransport) ServePackets(ctx context.Context, onPacketStream func(ctx context.Context, ps transport.PacketStream)) error {
	if m == nil || m.underlying == nil {
		return errors.New(errors.CodeFailedPrecondition, "mux underlying server transport is nil")
	}
	return m.underlying.ServePackets(ctx, onPacketStream)
}

func (m *MuxServerTransport) StopAccept(ctx context.Context) error {
	if m == nil || m.underlying == nil {
		return nil
	}
	m.mu.Lock()
	m.closing = true
	conns := make([]*srvMuxConn, 0, len(m.conns))
	for sc := range m.conns {
		conns = append(conns, sc)
	}
	m.mu.Unlock()

	for _, sc := range conns {
		sc.startDrain()
	}
	if stopper, ok := m.underlying.(transport.AcceptStopper); ok {
		return stopper.StopAccept(ctx)
	}
	return m.underlying.Close(ctx)
}

func (m *MuxServerTransport) Close(ctx context.Context) error {
	if m == nil || m.underlying == nil {
		return nil
	}
	m.mu.Lock()
	m.closing = true
	conns := make([]*srvMuxConn, 0, len(m.conns))
	for sc := range m.conns {
		conns = append(conns, sc)
	}
	m.mu.Unlock()

	for _, sc := range conns {
		sc.startDrain()
	}
	return m.underlying.Close(ctx)
}

func (m *MuxServerTransport) Serve(ctx context.Context, onStream func(context.Context, transport.ByteStream)) error {
	return m.ServeWithLimit(ctx, onStream, 0)
}

// ServeWithLimit enforces a shared cap before spawning virtual stream handlers.
func (m *MuxServerTransport) ServeWithLimit(ctx context.Context, onStream func(ctx context.Context, bs transport.ByteStream), limit int) error {
	if m == nil || m.underlying == nil {
		return errors.New(errors.CodeFailedPrecondition, "mux underlying server transport is nil")
	}
	return m.underlying.Serve(ctx, func(connCtx context.Context, bs transport.ByteStream) {
		if bs == nil {
			return
		}
		peekedBS, peeked, err := transport.PeekByteStream(bs, 8)
		if err != nil {
			if err == io.EOF {
				onStream(connCtx, bs)
				return
			}
			_ = bs.Close()
			return
		}
		if !isArgosBinaryPreface(peeked) {
			onStream(connCtx, peekedBS)
			return
		}

		sc := newSrvMuxConn(connCtx, peekedBS, m.maxRecv, m.maxSend)
		sc.limit = limit
		m.mu.Lock()
		if m.closing {
			m.mu.Unlock()
			_ = peekedBS.Close()
			return
		}
		m.conns[sc] = struct{}{}
		m.mu.Unlock()

		defer func() {
			m.mu.Lock()
			delete(m.conns, sc)
			m.mu.Unlock()
			_ = peekedBS.Close()
		}()

		sc.serve(onStream)
	})
}

func isArgosBinaryPreface(peeked []byte) bool {
	if len(peeked) >= 4 && string(peeked[:4]) == magicBytes {
		return true
	}
	return len(peeked) >= 8 && string(peeked[4:8]) == magicBytes
}

type srvMuxConn struct {
	baseCtx context.Context
	rawBS   transport.ByteStream
	physPS  transport.PacketStream
	maxRecv int
	maxSend int

	writeMu sync.Mutex

	mu       sync.Mutex
	draining bool
	closed   bool
	streams  map[uint64]*srvVirtualStream
	active   int
	limit    int
	streamWg sync.WaitGroup
}

func newSrvMuxConn(ctx context.Context, bs transport.ByteStream, maxRecv, maxSend int) *srvMuxConn {
	if maxRecv <= 0 {
		maxRecv = transport.DefaultMaxRecvMsgSize
	}
	if maxSend <= 0 {
		maxSend = transport.DefaultMaxSendMsgSize
	}
	return &srvMuxConn{
		baseCtx: ctx,
		rawBS:   bs,
		physPS:  transport.Frame(bs, lengthprefixed.Framer{}, maxRecv, maxSend),
		maxRecv: maxRecv,
		maxSend: maxSend,
		streams: make(map[uint64]*srvVirtualStream),
	}
}

func (sc *srvMuxConn) streamBufferLimit() int {
	return max(4*sc.maxRecv, 16<<20)
}

func (sc *srvMuxConn) startDrain() {
	sc.mu.Lock()
	sc.draining = true
	idle := sc.active == 0 && !sc.closed
	if idle {
		sc.closed = true
	}
	sc.mu.Unlock()
	if idle {
		_ = sc.rawBS.Close()
	}
}

// serve is the sole creator; other goroutines can only release slots.
func (sc *srvMuxConn) full() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.limit > 0 && sc.active >= sc.limit
}

func (sc *srvMuxConn) isDraining() bool {
	sc.mu.Lock()
	d := sc.draining
	sc.mu.Unlock()
	return d
}

func (sc *srvMuxConn) writeFrame(ctx context.Context, payload []byte) error {
	sc.writeMu.Lock()
	defer sc.writeMu.Unlock()
	return sc.physPS.WritePacket(ctx, &transport.Packet{Payload: payload})
}

func (sc *srvMuxConn) writeRejectError(ctx context.Context, sid uint64, err error) {
	ae := errors.From(err)
	hdr := wireHeader{
		ErrCode:        ae.Code.String(),
		ErrMsg:         ae.Message,
		ErrRetryable:   ae.Retryable,
		ErrRemediation: ae.Remediation,
		ErrDetails:     ae.Details,
	}
	hdrBytes, merr := json.Marshal(hdr)
	if merr != nil {
		return
	}
	_ = sc.writeFrame(ctx, encodeRawFrame(FrameResponse, 0, sid, hdrBytes, nil))
}

func (sc *srvMuxConn) getStream(sid uint64) *srvVirtualStream {
	sc.mu.Lock()
	v := sc.streams[sid]
	sc.mu.Unlock()
	return v
}

func (sc *srvMuxConn) buildVirtualHead(sid uint64, openHdr *wireHeader) transport.StreamHead {
	baseHead := sc.rawBS.Head()
	attrs := maps.Clone(baseHead.Attrs)
	if attrs == nil {
		attrs = make(map[string]string, 6)
	}
	headers := make(message.Metadata)
	var path string
	if openHdr != nil {
		headers = message.EnsureMetadata(openHdr.Meta).Clone()
		path = openHdr.Service + "/" + openHdr.Method
		attrs[attrBinStream] = "true"
		attrs[attrBinService] = openHdr.Service
		attrs[attrBinMethod] = openHdr.Method
		attrs[attrBinPattern] = strconv.Itoa(int(openHdr.Pattern))
	}
	if sid != 0 {
		headers.Set(peer.HeaderCorrelationID, strconv.FormatUint(sid, 10))
	}
	return transport.StreamHead{
		Scheme:      "argos-bin",
		Path:        path,
		Headers:     headers,
		Attrs:       attrs,
		PeekedBytes: []byte(magicBytes),
	}
}

// tryCreateStream atomically checks for duplicate active stream IDs when
// register is true, then registers and returns the new virtual stream.
func (sc *srvMuxConn) tryCreateStream(sid uint64, openHdr *wireHeader, register bool) (*srvVirtualStream, bool) {
	sCtx, sCancel := context.WithCancel(sc.baseCtx)
	v := &srvVirtualStream{
		parent:      sc,
		ctx:         sCtx,
		cancel:      sCancel,
		sid:         sid,
		head:        sc.buildVirtualHead(sid, openHdr),
		maxBufBytes: sc.streamBufferLimit(),
		registered:  register,
		notify:      make(chan struct{}, 1),
	}
	sc.mu.Lock()
	if register {
		if existing := sc.streams[sid]; existing != nil {
			sc.mu.Unlock()
			sCancel()
			return existing, false
		}
		sc.streams[sid] = v
	}
	sc.active++
	sc.streamWg.Add(1)
	sc.mu.Unlock()
	return v, true
}

func (sc *srvMuxConn) onVirtualStreamDone(v *srvVirtualStream) {
	var closeRaw bool
	sc.mu.Lock()
	if v.registered && sc.streams[v.sid] == v {
		delete(sc.streams, v.sid)
	}
	sc.active--
	if sc.draining && sc.active == 0 && !sc.closed {
		sc.closed = true
		closeRaw = true
	}
	sc.mu.Unlock()
	sc.streamWg.Done()
	if closeRaw {
		_ = sc.rawBS.Close()
	}
}

func (sc *srvMuxConn) runVirtualStream(v *srvVirtualStream, onStream func(context.Context, transport.ByteStream)) {
	defer sc.onVirtualStreamDone(v)
	defer v.cancel()
	onStream(v.ctx, v)
	_ = v.Close()
}

func (sc *srvMuxConn) finishAllStreamsEOF() {
	sc.mu.Lock()
	list := make([]*srvVirtualStream, 0, len(sc.streams))
	for _, v := range sc.streams {
		list = append(list, v)
	}
	sc.mu.Unlock()
	for _, v := range list {
		v.closeRemoteWrite()
	}
}

func (sc *srvMuxConn) abortAllStreams(cause error) {
	abortErr := errors.Wrap(errors.CodeUnavailable, "mux peer disconnected", cause).
		WithDomain(errors.DomainProtocol).
		WithRetryable(true)
	sc.mu.Lock()
	list := make([]*srvVirtualStream, 0, len(sc.streams))
	for _, v := range sc.streams {
		list = append(list, v)
	}
	clear(sc.streams)
	sc.mu.Unlock()
	for _, v := range list {
		v.abortConn(abortErr)
	}
}

func (sc *srvMuxConn) serve(onStream func(context.Context, transport.ByteStream)) {
	defer sc.streamWg.Wait()

	for {
		pkt, err := sc.physPS.ReadPacket(sc.baseCtx)
		if err != nil {
			if err == io.EOF {
				sc.finishAllStreamsEOF()
			} else {
				sc.abortAllStreams(err)
			}
			return
		}
		if pkt == nil || len(pkt.Payload) < headerLength {
			continue
		}
		if string(pkt.Payload[:4]) != magicBytes || pkt.Payload[4] != wireVersion {
			continue
		}
		ftype := pkt.Payload[5]
		sid := binary.BigEndian.Uint64(pkt.Payload[7:15])

		switch ftype {
		case FramePing:
			_ = sc.writeFrame(sc.baseCtx, encodeRawFrame(FramePong, FlagMuxServer, sid, nil, nil))
			continue

		case FramePong:
			continue

		case FrameStreamOpen:
			if sid == 0 {
				sc.writeRejectError(sc.baseCtx, sid, errors.New(errors.CodeInvalidArgument, "mux stream id 0 is invalid").
					WithDomain(errors.DomainProtocol))
				continue
			}
			if sc.getStream(sid) != nil {
				sc.writeRejectError(sc.baseCtx, sid, errors.Newf(errors.CodeAlreadyExists, "duplicate active mux stream id %d", sid).
					WithDomain(errors.DomainProtocol))
				continue
			}
			if sc.full() {
				sc.writeRejectError(sc.baseCtx, sid, errors.New(errors.CodeResourceExhausted, "physical connection concurrency limit reached"))
				continue
			}
			if sc.isDraining() {
				sc.writeRejectError(sc.baseCtx, sid, errors.New(errors.CodeUnavailable, "server is draining").
					WithDomain(errors.DomainFramework).WithRetryable(true))
				continue
			}
			_, _, _, hdr, _, perr := parseFrame(pkt.Payload, sc.maxRecv)
			if perr != nil {
				sc.writeRejectError(sc.baseCtx, sid, perr)
				continue
			}
			v, created := sc.tryCreateStream(sid, &hdr, true)
			if !created {
				sc.writeRejectError(sc.baseCtx, sid, errors.Newf(errors.CodeAlreadyExists, "duplicate active mux stream id %d", sid).
					WithDomain(errors.DomainProtocol))
				continue
			}
			if werr := sc.writeFrame(sc.baseCtx, encodeRawFrame(FrameStreamOpen, FlagMuxServer, sid, nil, nil)); werr != nil {
				v.abortConn(errors.Wrap(errors.CodeUnavailable, "mux peer disconnected", werr).
					WithDomain(errors.DomainProtocol).WithRetryable(true))
				sc.onVirtualStreamDone(v)
				continue
			}
			go sc.runVirtualStream(v, onStream)

		case FrameRequest, FrameStreamChunk:
			v := sc.getStream(sid)
			// Mux stream chunks must follow an admitted Open. A rejected or
			// closed stream must not be re-created by a late data frame.
			if v == nil && ftype == FrameStreamChunk && sid != 0 {
				continue
			}
			if v != nil {
				v.enqueueFrame(pkt.Payload)
				continue
			}
			if sc.full() {
				sc.writeRejectError(sc.baseCtx, sid, errors.New(errors.CodeResourceExhausted, "physical connection concurrency limit reached"))
				continue
			}
			if sc.isDraining() {
				sc.writeRejectError(sc.baseCtx, sid, errors.New(errors.CodeUnavailable, "server is draining").
					WithDomain(errors.DomainFramework).WithRetryable(true))
				continue
			}
			oneShotUnary := ftype == FrameRequest && sid != 0
			var created bool
			v, created = sc.tryCreateStream(sid, nil, sid != 0)
			if !created {
				v.enqueueFrame(pkt.Payload)
				continue
			}
			v.enqueueFrame(pkt.Payload)
			if oneShotUnary {
				v.closeRemoteWrite()
			}
			go sc.runVirtualStream(v, onStream)

		case FrameStreamCloseWrite:
			if v := sc.getStream(sid); v != nil {
				v.closeRemoteWrite()
			}

		case FrameStreamCancel:
			if v := sc.getStream(sid); v != nil {
				v.cancelRemote()
			}
		}
	}
}

type srvVirtualStream struct {
	parent      *srvMuxConn
	ctx         context.Context
	cancel      context.CancelFunc
	sid         uint64
	head        transport.StreamHead
	maxBufBytes int
	registered  bool

	mu            sync.Mutex
	cur           []byte
	frames        [][]byte
	bufferedBytes int
	eof           bool
	readErr       error
	closed        bool
	notify        chan struct{}

	writeMu  sync.Mutex
	writeBuf []byte
}

func (v *srvVirtualStream) Context() context.Context                              { return v.ctx }
func (v *srvVirtualStream) Head() transport.StreamHead                            { return v.head.Clone() }
func (v *srvVirtualStream) WriteHead(context.Context, transport.StreamHead) error { return nil }
func (v *srvVirtualStream) Reader() io.Reader                                     { return v }
func (v *srvVirtualStream) Writer() io.Writer                                     { return v }
func (v *srvVirtualStream) Flush() error                                          { return nil }
func (v *srvVirtualStream) Trailers() message.Metadata                            { return nil }
func (v *srvVirtualStream) WriteTrailers(message.Metadata) error                  { return nil }
func (v *srvVirtualStream) CloseWrite() error                                     { return nil }

func (v *srvVirtualStream) wakeLocked() {
	select {
	case v.notify <- struct{}{}:
	default:
	}
}

func (v *srvVirtualStream) enqueueFrame(raw []byte) {
	cp := bytes.Clone(raw)
	v.mu.Lock()
	if v.closed || v.eof || v.readErr != nil {
		v.mu.Unlock()
		return
	}
	if v.bufferedBytes+len(cp) > v.maxBufBytes {
		v.readErr = errors.Newf(errors.CodeResourceExhausted,
			"binary mux server stream %d receive buffer exceeded %d bytes", v.sid, v.maxBufBytes).
			WithDomain(errors.DomainProtocol)
		v.frames = nil
		v.bufferedBytes = 0
		v.wakeLocked()
		v.mu.Unlock()
		return
	}
	v.bufferedBytes += len(cp)
	v.frames = append(v.frames, cp)
	v.wakeLocked()
	v.mu.Unlock()
}

func (v *srvVirtualStream) closeRemoteWrite() {
	v.mu.Lock()
	if !v.closed && !v.eof {
		v.eof = true
		v.wakeLocked()
	}
	v.mu.Unlock()
}

func (v *srvVirtualStream) cancelRemote() {
	v.mu.Lock()
	if !v.closed && v.readErr == nil {
		v.readErr = errors.New(errors.CodeCanceled, "mux stream canceled by client").WithDomain(errors.DomainProtocol)
		v.frames = nil
		v.bufferedBytes = 0
		v.wakeLocked()
	}
	v.mu.Unlock()
	v.cancel()
}

func (v *srvVirtualStream) abortConn(cause error) {
	v.mu.Lock()
	if !v.closed && v.readErr == nil {
		v.readErr = errors.From(cause)
		v.wakeLocked()
	}
	v.mu.Unlock()
	v.cancel()
}

func (v *srvVirtualStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		v.mu.Lock()
		if len(v.cur) == 0 && len(v.frames) > 0 {
			raw := v.frames[0]
			v.frames[0] = nil
			v.frames = v.frames[1:]
			v.bufferedBytes -= len(raw)
			framed := make([]byte, 4+len(raw))
			binary.BigEndian.PutUint32(framed[:4], uint32(len(raw)))
			copy(framed[4:], raw)
			v.cur = framed
		}
		if len(v.cur) > 0 {
			n := copy(p, v.cur)
			v.cur = v.cur[n:]
			if len(v.cur) > 0 || len(v.frames) > 0 || v.eof || v.readErr != nil || v.closed {
				v.wakeLocked()
			}
			v.mu.Unlock()
			return n, nil
		}
		if v.closed {
			v.mu.Unlock()
			return 0, io.EOF
		}
		if v.readErr != nil {
			err := v.readErr
			v.mu.Unlock()
			return 0, err
		}
		if v.eof {
			v.mu.Unlock()
			return 0, io.EOF
		}
		v.mu.Unlock()

		select {
		case <-v.notify:
		case <-v.ctx.Done():
			v.mu.Lock()
			err := v.readErr
			v.mu.Unlock()
			if err != nil {
				return 0, err
			}
			return 0, errors.From(v.ctx.Err())
		}
	}
}

func (v *srvVirtualStream) stampAndSend(raw []byte) error {
	payload := bytes.Clone(raw)
	if len(payload) >= headerLength && string(payload[:4]) == magicBytes {
		payload[6] |= FlagMuxServer
		if v.sid != 0 {
			binary.BigEndian.PutUint64(payload[7:15], v.sid)
		}
	}
	wctx := v.ctx
	if wctx == nil || wctx.Err() != nil {
		// Allow terminal StreamEnd / cancellation error response to flush even
		// right as the handler context unwinds.
		wctx = v.parent.baseCtx
	}
	return v.parent.writeFrame(wctx, payload)
}

func (v *srvVirtualStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	v.writeMu.Lock()
	defer v.writeMu.Unlock()

	if len(v.writeBuf) == 0 && len(p) >= 4 {
		flen := uint64(binary.BigEndian.Uint32(p[:4]))
		if uint64(len(p)) == 4+flen {
			if err := v.stampAndSend(p[4:]); err != nil {
				return 0, err
			}
			return len(p), nil
		}
	}

	maxSend := v.parent.maxSend
	if maxSend > 0 && len(v.writeBuf)+len(p) > 4+maxSend {
		v.writeBuf = nil
		return 0, errors.Newf(errors.CodeResourceExhausted,
			"outgoing mux frame size exceeds max allowed %d", maxSend).
			WithDomain(errors.DomainProtocol)
	}
	v.writeBuf = append(v.writeBuf, p...)
	for len(v.writeBuf) >= 4 {
		flen := uint64(binary.BigEndian.Uint32(v.writeBuf[:4]))
		if maxSend > 0 && flen > uint64(maxSend) {
			v.writeBuf = nil
			return 0, errors.Newf(errors.CodeResourceExhausted,
				"outgoing mux frame size %d exceeds max allowed %d", flen, maxSend).
				WithDomain(errors.DomainProtocol)
		}
		if uint64(len(v.writeBuf)) < 4+flen {
			break
		}
		end := 4 + int(flen)
		frame := v.writeBuf[4:end]
		if err := v.stampAndSend(frame); err != nil {
			v.writeBuf = nil
			return 0, err
		}
		v.writeBuf = slices.Clone(v.writeBuf[end:])
	}
	return len(p), nil
}

func (v *srvVirtualStream) Close() error {
	v.mu.Lock()
	if !v.closed {
		v.closed = true
		v.frames = nil
		v.cur = nil
		v.bufferedBytes = 0
		v.wakeLocked()
	}
	v.mu.Unlock()
	return nil
}
