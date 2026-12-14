// Package pipeline defines symmetric Unary and Streaming interceptor chains shared
// across Client, Server, and Peer endpoints.
package pipeline

import (
	"context"

	"github.com/argos-io/argos/core/message"
)

// Handler handles a single Unary or OneWay message envelope.
type Handler func(ctx context.Context, req *message.Envelope) (*message.Envelope, error)

// Middleware wraps a Unary/OneWay Handler.
type Middleware func(next Handler) Handler

// Stream represents a bidirectional sequence of message.Envelopes inside the pipeline.
type Stream interface {
	Context() context.Context
	Meta() message.Metadata
	Session() message.SessionView
	Send(msg *message.Envelope) error
	Recv() (*message.Envelope, error)
	CloseSend() error
}

// StreamHandler processes a streaming interaction over Stream.
type StreamHandler func(ctx context.Context, s Stream) error

// StreamMiddleware wraps a StreamHandler.
type StreamMiddleware func(next StreamHandler) StreamHandler

// Interceptor unifies Unary and Stream middleware into a single reusable plugin interface.
type Interceptor interface {
	WrapUnary(next Handler) Handler
	WrapStream(next StreamHandler) StreamHandler
}

// FuncInterceptor adapts optional unary and stream middleware functions into an Interceptor.
type FuncInterceptor struct {
	Unary  Middleware
	Stream StreamMiddleware
}

func (f FuncInterceptor) WrapUnary(next Handler) Handler {
	if f.Unary == nil {
		return next
	}
	return f.Unary(next)
}

func (f FuncInterceptor) WrapStream(next StreamHandler) StreamHandler {
	if f.Stream == nil {
		return next
	}
	return f.Stream(next)
}

// Chain applies mws to h so that mws[0] runs outermost.
func Chain(h Handler, mws ...Middleware) Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i](h)
		}
	}
	return h
}

// ChainStream applies mws to h so that mws[0] runs outermost.
func ChainStream(h StreamHandler, mws ...StreamMiddleware) StreamHandler {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i](h)
		}
	}
	return h
}

// ApplyUnary applies interceptors to h so that interceptors[0] runs outermost.
func ApplyUnary(h Handler, interceptors ...Interceptor) Handler {
	for i := len(interceptors) - 1; i >= 0; i-- {
		if interceptors[i] != nil {
			h = interceptors[i].WrapUnary(h)
		}
	}
	return h
}

// ApplyStream applies interceptors to h so that interceptors[0] runs outermost.
func ApplyStream(h StreamHandler, interceptors ...Interceptor) StreamHandler {
	for i := len(interceptors) - 1; i >= 0; i-- {
		if interceptors[i] != nil {
			h = interceptors[i].WrapStream(h)
		}
	}
	return h
}
