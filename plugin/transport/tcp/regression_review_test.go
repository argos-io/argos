package tcptransport

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/argos-io/argos/core/server"
	"github.com/argos-io/argos/plugin/codec/binary"
)

type pipeListener struct{ ch chan net.Conn }

func (l *pipeListener) Accept() (net.Conn, error) {
	c, ok := <-l.ch
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l *pipeListener) Close() error {
	select {
	case <-l.ch:
	default:
		close(l.ch)
	}
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestIdleTCPDrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tr := newServerTransport("argos-bin")
		l := &pipeListener{ch: make(chan net.Conn)}
		tr.listener = l
		srv := server.New(server.WithTransports(tr), server.WithProtocols(binary.NewProtocol()))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go srv.Serve(ctx)
		a, b := net.Pipe()
		defer b.Close()
		l.ch <- a
		synctest.Wait()
		d, dc := context.WithTimeout(t.Context(), time.Minute)
		defer dc()
		now := time.Now()
		err := srv.Drain(d)
		if err != nil || time.Since(now) != 0 {
			t.Fatalf("idle drain time=%v error=%v", time.Since(now), err)
		}
	})
}
