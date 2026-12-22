// Package transport: low-level optional PacketFilter primitives for pre-decode / post-encode packet interception.
package transport

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/message"
)

// PacketDirection identifies whether a PacketFilter intercepts inbound reads or outbound writes.
type PacketDirection string

const (
	PacketDirectionInbound  PacketDirection = "inbound"
	PacketDirectionOutbound PacketDirection = "outbound"
)

// PacketInfo carries transport-level context available to a PacketFilter without
// leaking higher-layer decoding or contract dependencies into core/transport.
type PacketInfo struct {
	Direction PacketDirection
	Protocol  string
	Head      StreamHead
	PeerAddr  string
	LocalAddr string
}

// PacketHandler processes a single inbound or outbound Packet.
type PacketHandler func(ctx context.Context, info PacketInfo, pkt *Packet) (*Packet, error)

// PacketFilter intercepts raw transport Packets before request decoding (OnRead)
// or after response/request encoding (OnWrite).
type PacketFilter interface {
	OnRead(next PacketHandler) PacketHandler
	OnWrite(next PacketHandler) PacketHandler
}

// FuncPacketFilter adapts optional OnRead and OnWrite middleware functions into a PacketFilter.
type FuncPacketFilter struct {
	Read  func(next PacketHandler) PacketHandler
	Write func(next PacketHandler) PacketHandler
}

func (f FuncPacketFilter) OnRead(next PacketHandler) PacketHandler {
	if f.Read == nil {
		return next
	}
	return f.Read(next)
}

func (f FuncPacketFilter) OnWrite(next PacketHandler) PacketHandler {
	if f.Write == nil {
		return next
	}
	return f.Write(next)
}

// PacketMatcher restricts which protocols or directions a PacketFilter applies to.
// An empty slice matches all values in that dimension.
type PacketMatcher struct {
	Protocols  []string          `json:"protocols,omitempty"`
	Directions []PacketDirection `json:"directions,omitempty"`
}

// Matches reports whether (protocol, dir) satisfies m.
func (m PacketMatcher) Matches(protocol string, dir PacketDirection) bool {
	if len(m.Directions) > 0 {
		matchedDir := false
		for _, d := range m.Directions {
			if strings.EqualFold(string(d), string(dir)) {
				matchedDir = true
				break
			}
		}
		if !matchedDir {
			return false
		}
	}
	if len(m.Protocols) > 0 {
		matchedProto := false
		for _, p := range m.Protocols {
			if p == "*" || strings.EqualFold(p, protocol) {
				matchedProto = true
				break
			}
		}
		if !matchedProto {
			return false
		}
	}
	return true
}

// Clone returns a deep copy of m.
func (m PacketMatcher) Clone() PacketMatcher {
	return PacketMatcher{
		Protocols:  slices.Clone(m.Protocols),
		Directions: slices.Clone(m.Directions),
	}
}

// PacketFilterSpec binds a named low-level PacketFilter with priority and protocol/direction matching.
type PacketFilterSpec struct {
	Name     string        `json:"name"`
	Plugin   string        `json:"plugin,omitempty"`
	Priority int           `json:"priority,omitempty"`
	Match    PacketMatcher `json:"match,omitempty"`
	Enabled  *bool         `json:"enabled,omitempty"`
	Filter   PacketFilter  `json:"-"`
}

// Clone returns a defensive copy of s.
func (s PacketFilterSpec) Clone() PacketFilterSpec {
	cp := s
	cp.Match = s.Match.Clone()
	if s.Enabled != nil {
		b := *s.Enabled
		cp.Enabled = &b
	}
	return cp
}

// IsEnabled reports whether spec is active (defaults to true when Enabled == nil).
func (s PacketFilterSpec) IsEnabled() bool {
	if s.Enabled != nil {
		return *s.Enabled
	}
	return true
}

// SortPacketFilterSpecs sorts specs stably by (Priority ascending, Name ascending).
func SortPacketFilterSpecs(specs []PacketFilterSpec) {
	sort.SliceStable(specs, func(i, j int) bool {
		if specs[i].Priority != specs[j].Priority {
			return specs[i].Priority < specs[j].Priority
		}
		return specs[i].Name < specs[j].Name
	})
}

type packetFilterSnapshot struct {
	specs []PacketFilterSpec
}

// PacketFilterChain maintains an atomic, hot-reloadable snapshot of PacketFilterSpecs.
// When no active filters are registered, WrapPacketStream returns the underlying PacketStream
// untouched for strict zero-overhead execution.
type PacketFilterChain struct {
	snap atomic.Pointer[packetFilterSnapshot]
}

// NewPacketFilterChain creates a PacketFilterChain initialized with specs.
func NewPacketFilterChain(specs ...PacketFilterSpec) *PacketFilterChain {
	c := &PacketFilterChain{}
	c.Replace(specs...)
	return c
}

// Replace atomically swaps the active PacketFilterSpec snapshot, sorting stably by Priority
// ascending while preserving registration order among equal priorities.
func (c *PacketFilterChain) Replace(specs ...PacketFilterSpec) {
	if c == nil {
		return
	}
	filtered := make([]PacketFilterSpec, 0, len(specs))
	for _, s := range specs {
		if !s.IsEnabled() || s.Filter == nil {
			continue
		}
		filtered = append(filtered, s.Clone())
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		return filtered[i].Priority < filtered[j].Priority
	})
	c.snap.Store(&packetFilterSnapshot{specs: filtered})
}

// Append adds specs to the current snapshot and swaps atomically.
func (c *PacketFilterChain) Append(specs ...PacketFilterSpec) {
	if c == nil || len(specs) == 0 {
		return
	}
	cur := c.Specs()
	cur = append(cur, specs...)
	c.Replace(cur...)
}

// Specs returns a defensive copy of active PacketFilterSpecs for runtime introspection.
func (c *PacketFilterChain) Specs() []PacketFilterSpec {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.specs) == 0 {
		return nil
	}
	out := make([]PacketFilterSpec, len(snap.specs))
	for i, s := range snap.specs {
		out[i] = s.Clone()
	}
	return out
}

// HasFilters reports whether any active PacketFilters are configured.
func (c *PacketFilterChain) HasFilters() bool {
	if c == nil {
		return false
	}
	snap := c.snap.Load()
	return snap != nil && len(snap.specs) > 0
}

func (c *PacketFilterChain) resolve(protocol string, dir PacketDirection) []PacketFilter {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.specs) == 0 {
		return nil
	}
	var out []PacketFilter
	for _, s := range snap.specs {
		if s.Match.Matches(protocol, dir) {
			out = append(out, s.Filter)
		}
	}
	return out
}

// WrapPacketStream wraps ps with c's active filters. If no filters are configured
// at wrap time, ps is returned directly (zero overhead); filters installed later
// via Replace therefore only apply to streams opened after the reload.
func (c *PacketFilterChain) WrapPacketStream(ps PacketStream, protocol, peerAddr, localAddr string) PacketStream {
	if c == nil || ps == nil || !c.HasFilters() {
		return ps
	}
	return &filteredPacketStream{
		PacketStream: ps,
		chain:        c,
		protocol:     protocol,
		peerAddr:     peerAddr,
		localAddr:    localAddr,
	}
}

type filteredPacketStream struct {
	PacketStream
	chain     *PacketFilterChain
	protocol  string
	peerAddr  string
	localAddr string
}

// ReadPacket runs inbound filters. A filter returning (nil, nil) drops the
// packet; the stream then transparently reads the next one.
func (f *filteredPacketStream) ReadPacket(ctx context.Context) (*Packet, error) {
	for {
		filters := f.chain.resolve(f.protocol, PacketDirectionInbound)
		if len(filters) == 0 {
			return f.PacketStream.ReadPacket(ctx)
		}
		pkt, err := f.readFiltered(ctx, filters)
		if pkt != nil || err != nil {
			return pkt, err
		}
		if err := ctx.Err(); err != nil {
			return nil, errors.From(err)
		}
	}
}

func (f *filteredPacketStream) readFiltered(ctx context.Context, filters []PacketFilter) (*Packet, error) {
	info := PacketInfo{
		Direction: PacketDirectionInbound,
		Protocol:  f.protocol,
		Head:      f.PacketStream.Head(),
		PeerAddr:  f.peerAddr,
		LocalAddr: f.localAddr,
	}
	var origDelivery message.Delivery
	var h PacketHandler = func(rCtx context.Context, _ PacketInfo, _ *Packet) (*Packet, error) {
		pkt, err := f.PacketStream.ReadPacket(rCtx)
		if pkt != nil && pkt.Delivery != nil {
			origDelivery = pkt.Delivery
		}
		return pkt, err
	}
	for i := len(filters) - 1; i >= 0; i-- {
		if filters[i] != nil {
			h = filters[i].OnRead(h)
		}
	}
	pkt, err := h(ctx, info, nil)
	if pkt == nil && err == nil && origDelivery != nil {
		base := ctx
		if base == nil {
			base = context.Background()
		}
		sCtx, cancel := context.WithTimeout(context.WithoutCancel(base), 5*time.Second)
		_ = origDelivery.Ack(sCtx)
		cancel()
	}
	return pkt, err
}

func (f *filteredPacketStream) WritePacket(ctx context.Context, pkt *Packet) error {
	filters := f.chain.resolve(f.protocol, PacketDirectionOutbound)
	if len(filters) == 0 {
		return f.PacketStream.WritePacket(ctx, pkt)
	}
	info := PacketInfo{
		Direction: PacketDirectionOutbound,
		Protocol:  f.protocol,
		Head:      f.PacketStream.Head(),
		PeerAddr:  f.peerAddr,
		LocalAddr: f.localAddr,
	}
	var h PacketHandler = func(wCtx context.Context, _ PacketInfo, p *Packet) (*Packet, error) {
		if err := f.PacketStream.WritePacket(wCtx, p); err != nil {
			return nil, err
		}
		return p, nil
	}
	for i := len(filters) - 1; i >= 0; i-- {
		if filters[i] != nil {
			h = filters[i].OnWrite(h)
		}
	}
	_, err := h(ctx, info, pkt)
	return err
}
