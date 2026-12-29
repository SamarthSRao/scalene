package pool

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/scalene/dbproxy/internal/wire"
)

var (
	ErrPoolClosed    = errors.New("pool: closed")
	ErrAcquireFailed = errors.New("pool: acquire failed")
)

type Config struct {
	Addr        string
	User        string
	Password    string
	Database    string
	MaxConns    int
	DialTimeout time.Duration
	ResetOnPut  bool // If true, runs DISCARD ALL before returning clean conns
}

// Conn wraps a single pre-authenticated backend Postgres TCP connection.
type Conn struct {
	raw        net.Conn
	createdAt  time.Time
	lastUsedAt time.Time
	prepared   map[string]bool
}

func (c *Conn) NetConn() net.Conn { return c.raw }

func (c *Conn) HasPrepared(name string) bool {
	return name != "" && c.prepared[name]
}

func (c *Conn) MarkPrepared(name string) {
	if name == "" {
		return
	}
	if c.prepared == nil {
		c.prepared = make(map[string]bool)
	}
	c.prepared[name] = true
}

func (c *Conn) ClearPrepared(name string) {
	if name == "" {
		return
	}
	delete(c.prepared, name)
}

// Pool is a bounded, transaction-level connection pool for a single Postgres instance.
type Pool struct {
	cfg    Config
	dialFn func(ctx context.Context, addr string) (net.Conn, error)

	mu         sync.Mutex
	cond       *sync.Cond
	idle       []*Conn
	openConns  int
	closed     bool
	startupEnv []wire.Frame // ParameterStatus ('S') + BackendKeyData ('K') captured from backend
}

func New(cfg Config) (*Pool, error) {
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 16
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}

	p := &Pool{
		cfg: cfg,
		dialFn: func(ctx context.Context, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: cfg.DialTimeout}
			return d.DialContext(ctx, "tcp", addr)
		},
	}
	p.cond = sync.NewCond(&p.mu)
	return p, nil
}

// NewWithDialer is used by tests to inject an in-memory or custom dialer.
func NewWithDialer(cfg Config, dialFn func(ctx context.Context, addr string) (net.Conn, error)) (*Pool, error) {
	p, err := New(cfg)
	if err != nil {
		return nil, err
	}
	p.dialFn = dialFn
	return p, nil
}

// Acquire borrows a clean, authenticated backend connection, blocking until one is
// available, a new one can be dialed (within MaxConns), or ctx expires.
func (p *Pool) Acquire(ctx context.Context) (*Conn, error) {
	// Wake waiters if ctx is cancelled while waiting on p.cond.
	stopWatch := context.AfterFunc(ctx, func() {
		p.mu.Lock()
		p.cond.Broadcast()
		p.mu.Unlock()
	})
	defer stopWatch()

	p.mu.Lock()
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, fmt.Errorf("%w: %v", ErrAcquireFailed, err)
		}

		// 1. Fast path: pop an idle connection (LIFO keeps warm cache/buffers).
		if n := len(p.idle); n > 0 {
			c := p.idle[n-1]
			p.idle[n-1] = nil
			p.idle = p.idle[:n-1]
			p.mu.Unlock()
			return c, nil
		}

		// 2. Capacity available: reserve a slot and dial outside the mutex.
		if p.openConns < p.cfg.MaxConns {
			p.openConns++
			p.mu.Unlock()

			c, err := p.dialAndAuth(ctx)
			if err != nil {
				p.mu.Lock()
				p.openConns--
				p.cond.Signal()
				p.mu.Unlock()
				return nil, err
			}
			return c, nil
		}

		// 3. Saturated: wait for Release or ctx cancellation.
		p.cond.Wait()
	}
}

// Release returns a connection to the pool. If dirty is true (mid-tx, error, or
// timeout), the connection is destroyed instead of reused to prevent state leakage.
func (p *Pool) Release(c *Conn, dirty bool) {
	if c == nil {
		return
	}

	if !dirty && p.cfg.ResetOnPut {
		if err := p.resetConn(c); err != nil {
			dirty = true
		}
	}

	p.mu.Lock()
	if dirty || p.closed {
		p.openConns--
		p.cond.Signal()
		p.mu.Unlock()
		_ = c.raw.Close()
		return
	}

	c.lastUsedAt = time.Now()
	p.idle = append(p.idle, c)
	p.cond.Signal()
	p.mu.Unlock()
}

// StartupParams returns cached backend ParameterStatus frames to replay to new clients.
func (p *Pool) StartupParams() []wire.Frame {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]wire.Frame, len(p.startupEnv))
	copy(out, p.startupEnv)
	return out
}

// Stats returns (openConns, idleConns).
func (p *Pool) Stats() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.openConns, len(p.idle)
}

// Close closes all idle connections and prevents new Acquires.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.openConns -= len(idle)
	p.cond.Broadcast()
	p.mu.Unlock()

	for _, c := range idle {
		_ = wire.WriteFrame(c.raw, wire.Frame{Type: 'X'})
		_ = c.raw.Close()
	}
}

func (p *Pool) resetConn(c *Conn) error {
	_ = c.raw.SetDeadline(time.Now().Add(2 * time.Second))
	defer c.raw.SetDeadline(time.Time{})

	if err := wire.WriteFrame(c.raw, wire.Frame{Type: 'Q', Payload: []byte("DISCARD ALL\x00")}); err != nil {
		return err
	}
	for {
		f, err := wire.ReadFrame(c.raw)
		if err != nil {
			return err
		}
		if f.Type == 'E' {
			return errors.New("pool: DISCARD ALL failed")
		}
		if f.Type == 'Z' {
			if len(f.Payload) == 0 || f.Payload[0] != 'I' {
				return errors.New("pool: conn not idle after DISCARD ALL")
			}
			c.prepared = nil
			return nil
		}
	}
}

func (p *Pool) dialAndAuth(ctx context.Context) (*Conn, error) {
	raw, err := p.dialFn(ctx, p.cfg.Addr)
	if err != nil {
		return nil, err
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = raw.SetDeadline(deadline)
	} else {
		_ = raw.SetDeadline(time.Now().Add(p.cfg.DialTimeout))
	}

	startup := buildStartupPacket(p.cfg.User, p.cfg.Database)
	if _, err := raw.Write(startup); err != nil {
		_ = raw.Close()
		return nil, err
	}

	var env []wire.Frame
	for {
		f, err := wire.ReadFrame(raw)
		if err != nil {
			_ = raw.Close()
			return nil, err
		}

		switch f.Type {
		case 'R':
			if err := handleAuth(raw, f.Payload, p.cfg.User, p.cfg.Password); err != nil {
				_ = raw.Close()
				return nil, err
			}
		case 'S', 'K':
			env = append(env, f)
		case 'E':
			_ = raw.Close()
			return nil, fmt.Errorf("pool: backend auth error: %s", string(f.Payload))
		case 'Z':
			_ = raw.SetDeadline(time.Time{})
			p.mu.Lock()
			if len(p.startupEnv) == 0 && len(env) > 0 {
				p.startupEnv = env
			}
			p.mu.Unlock()
			now := time.Now()
			return &Conn{raw: raw, createdAt: now, lastUsedAt: now}, nil
		}
	}
}

func buildStartupPacket(user, database string) []byte {
	var body []byte
	body = append(body, 0, 3, 0, 0) // protocol 3.0 (196608)
	body = append(body, "user\x00"...)
	body = append(body, user...)
	body = append(body, 0)
	if database != "" {
		body = append(body, "database\x00"...)
		body = append(body, database...)
		body = append(body, 0)
	}
	body = append(body, 0) // terminator

	pkt := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body)
	return pkt
}

func handleAuth(raw net.Conn, payload []byte, user, password string) error {
	if len(payload) < 4 {
		return errors.New("pool: malformed auth frame")
	}
	authType := binary.BigEndian.Uint32(payload[:4])
	switch authType {
	case 0: // AuthenticationOk
		return nil
	case 3: // CleartextPassword
		p := append([]byte(password), 0)
		return wire.WriteFrame(raw, wire.Frame{Type: 'p', Payload: p})
	case 5: // MD5Password
		if len(payload) < 8 {
			return errors.New("pool: malformed md5 salt")
		}
		salt := payload[4:8]
		inner := md5Hex(password + user)
		outer := "md5" + md5HexBytes(append([]byte(inner), salt...))
		return wire.WriteFrame(raw, wire.Frame{Type: 'p', Payload: append([]byte(outer), 0)})
	default:
		return fmt.Errorf("pool: unsupported auth type %d (use trust, password, or md5)", authType)
	}
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func md5HexBytes(b []byte) string {
	sum := md5.Sum(b)
	return hex.EncodeToString(sum[:])
}

