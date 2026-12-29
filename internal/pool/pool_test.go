package pool

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/scalene/dbproxy/internal/wire"
)

func mockPGServer(t *testing.T) func(ctx context.Context, addr string) (net.Conn, error) {
	t.Helper()
	return func(ctx context.Context, addr string) (net.Conn, error) {
		cSide, sSide := net.Pipe()
		go func() {
			defer sSide.Close()
			if _, err := wire.ReadStartup(sSide); err != nil {
				return
			}
			// Send AuthenticationOk ('R' 0) + ParameterStatus ('S') + ReadyForQuery ('Z' 'I')
			authOk := make([]byte, 4)
			binary.BigEndian.PutUint32(authOk, 0)
			_ = wire.WriteFrame(sSide, wire.Frame{Type: 'R', Payload: authOk})
			_ = wire.WriteFrame(sSide, wire.Frame{Type: 'S', Payload: []byte("server_version\x0016.0\x00")})
			_ = wire.WriteFrame(sSide, wire.Frame{Type: 'Z', Payload: []byte{'I'}})

			for {
				f, err := wire.ReadFrame(sSide)
				if err != nil || f.Type == 'X' {
					return
				}
				_ = wire.WriteFrame(sSide, wire.Frame{Type: 'C', Payload: []byte("OK\x00")})
				_ = wire.WriteFrame(sSide, wire.Frame{Type: 'Z', Payload: []byte{'I'}})
			}
		}()
		return cSide, nil
	}
}

func TestPoolBoundsAndReuse(t *testing.T) {
	p, err := NewWithDialer(Config{
		User:     "postgres",
		Database: "postgres",
		MaxConns: 2,
	}, mockPGServer(t))
	if err != nil {
		t.Fatalf("NewWithDialer: %v", err)
	}
	defer p.Close()

	c1, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire c1: %v", err)
	}
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire c2: %v", err)
	}

	// Pool is saturated (2/2): 3rd Acquire must respect ctx timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := p.Acquire(ctx); !errors.Is(err, ErrAcquireFailed) {
		t.Fatalf("expected ErrAcquireFailed on saturated pool, got %v", err)
	}

	// Release c1 cleanly -> reused by next Acquire without opening a 3rd conn.
	p.Release(c1, false)
	c3, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire c3: %v", err)
	}
	if c3 != c1 {
		t.Fatalf("expected LIFO reuse of c1")
	}

	open, idle := p.Stats()
	if open != 2 || idle != 0 {
		t.Fatalf("unexpected stats: open=%d idle=%d", open, idle)
	}

	// Release c2 dirty -> must be evicted so openConns drops to 1.
	p.Release(c2, true)
	open, idle = p.Stats()
	if open != 1 || idle != 0 {
		t.Fatalf("expected dirty conn eviction (open=1, idle=0), got open=%d idle=%d", open, idle)
	}

	p.Release(c3, false)
	if params := p.StartupParams(); len(params) == 0 {
		t.Fatalf("expected cached StartupParams")
	}
}

func TestPoolConcurrentAcquireRelease(t *testing.T) {
	p, err := NewWithDialer(Config{
		User:       "postgres",
		MaxConns:   4,
		ResetOnPut: true,
	}, mockPGServer(t))
	if err != nil {
		t.Fatalf("NewWithDialer: %v", err)
	}
	defer p.Close()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			c, err := p.Acquire(ctx)
			if err != nil {
				t.Errorf("Acquire: %v", err)
				return
			}
			time.Sleep(5 * time.Millisecond)
			p.Release(c, false)
		}()
	}
	wg.Wait()

	open, idle := p.Stats()
	if open > 4 || open != idle {
		t.Fatalf("unexpected stats after burst: open=%d idle=%d", open, idle)
	}
}

