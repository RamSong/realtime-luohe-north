// Package transport handles upgrades and bounded WebSocket I/O.
package transport

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/room"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
	"github.com/coder/websocket"
)

type bucket struct {
	last   time.Time
	tokens float64
}

func (b *bucket) allow(now time.Time, rate, burst float64) bool {
	if b.last.IsZero() {
		b.tokens = burst
	} else {
		b.tokens = min(burst, b.tokens+now.Sub(b.last).Seconds()*rate)
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

type Server struct {
	r                 *room.Room
	api               core.API
	origin            string
	pending, consumes chan struct{}
	mu                sync.Mutex
	sources           map[string]*bucket
	sessions          map[*room.Peer]*websocket.Conn
	stopping          bool
	wg                sync.WaitGroup
}

func New(r *room.Room, api core.API, origin string) *Server {
	return &Server{r: r, api: api, origin: origin, pending: make(chan struct{}, 16), consumes: make(chan struct{}, 8), sources: map[string]*bucket{}, sessions: map[*room.Peer]*websocket.Conn{}}
}
func (s *Server) track(p *room.Peer, addr string) bool {
	host, _, _ := net.SplitHostPort(addr)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping {
		return false
	}
	b := s.sources[host]
	if b == nil {
		if len(s.sources) >= 4096 {
			for k, v := range s.sources {
				if now.Sub(v.last) > time.Minute {
					delete(s.sources, k)
				}
			}
			if len(s.sources) >= 4096 {
				return false
			}
		}
		b = &bucket{}
		s.sources[host] = b
	}
	if !b.allow(now, 16, 32) {
		return false
	}
	select {
	case s.pending <- struct{}{}:
	default:
		return false
	}
	s.wg.Add(1)
	s.sessions[p] = nil
	return true
}
func (s *Server) Shutdown(ctx context.Context) {
	s.r.Drain()
	s.mu.Lock()
	s.stopping = true
	for p := range s.sessions {
		p.Stop(4503, "DRAINING")
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		s.mu.Lock()
		for _, c := range s.sessions {
			if c != nil {
				go c.CloseNow()
			}
		}
		s.mu.Unlock()
	}
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Only a one-use ticket in the first frame authenticates a player.
	r.Header.Del("Cookie")
	r.Header.Del("Authorization")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != "GET" || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" {
		w.WriteHeader(400)
		return
	}
	ready := s.r.View().Ready(time.Now())
	switch r.URL.Path {
	case "/healthz":
		w.WriteHeader(200)
		return
	case "/readyz":
		if ready {
			w.WriteHeader(200)
		} else {
			w.WriteHeader(503)
		}
		return
	case "/v1/ws":
	default:
		w.WriteHeader(404)
		return
	}
	reject := func(code string) {
		s.r.Stats.Rejected.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(core.Codes[code])
		w.Write(wire.JSON(map[string]any{"v": 1, "code": code}))
	}
	if len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != s.origin {
		reject("DENIED")
		return
	}
	if len(r.Header.Values("Sec-WebSocket-Protocol")) != 1 || r.Header.Get("Sec-WebSocket-Protocol") != wire.Protocol {
		reject("VERSION")
		return
	}
	if !ready {
		reject("UNAVAILABLE")
		return
	}
	p := room.NewPeer()
	if !s.track(p, r.RemoteAddr) {
		reject("RATE_LIMIT")
		return
	}
	defer func() { s.mu.Lock(); delete(s.sessions, p); s.mu.Unlock(); s.wg.Done() }()
	var once sync.Once
	release := func() { once.Do(func() { <-s.pending }) }
	defer release()
	var pong atomic.Int64
	start := time.Now()
	// The exact, single Origin was checked above, including scheme and port.
	c, e := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:    []string{wire.Protocol},
		OriginPatterns:  []string{s.origin},
		CompressionMode: websocket.CompressionDisabled,
		OnPongReceived:  func(context.Context, []byte) { pong.Store(time.Since(start).Nanoseconds()) },
	})
	if e != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(512)
	s.mu.Lock()
	s.sessions[p] = c
	s.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var workers sync.WaitGroup
	workers.Go(func() { defer cancel(); s.write(ctx, c, p) })
	workers.Go(func() { s.keepalive(ctx, c, p, start, &pong) })
	var joined bool
	var moves bucket
	var warp, resync time.Time
	timeout := time.AfterFunc(5*time.Second, func() { p.Stop(4401, "TICKET_INVALID") })
	for {
		kind, b, err := c.Read(ctx)
		if err != nil {
			p.Stop(1000, "")
			cancel()
			break
		}
		if !joined {
			if !timeout.Stop() {
				break
			}
			if kind != websocket.MessageText {
				p.Stop(1002, "BAD_REQUEST")
				break
			}
			var j wire.Join
			if wire.Strict(b, &j) != nil || j.T != "join" {
				p.Stop(1002, "BAD_REQUEST")
				break
			}
			if j.V != 1 {
				p.Stop(4409, "VERSION")
				break
			}
			v := s.r.View()
			if j.MapID != v.MapID {
				p.Stop(4409, "MAP_MISMATCH")
				break
			}
			if !wire.Token(j.Ticket, 32) {
				p.Stop(4401, "TICKET_INVALID")
				break
			}
			if !v.Ready(time.Now()) {
				p.Stop(4503, "UNAVAILABLE")
				break
			}
			joined = true
			workers.Go(func() {
				s.consume(ctx, p, v, j.Ticket)
				select {
				case <-p.Accepted:
					release()
				case <-ctx.Done():
				}
			})
			continue
		}
		if !p.Active() {
			p.Stop(1002, "BAD_REQUEST")
			break
		}
		now := time.Now()
		if kind == websocket.MessageBinary {
			// Queued MOVE frames can arrive together after a network stall.
			// Pace this reader only. Peer.Move coalesces them into one pose per tick.
			const rate = 4 * wire.Hz
			for !moves.allow(time.Now(), rate, 32) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second / rate):
				}
			}
			m, err := wire.DecodeMove(b)
			if err != nil || !p.Move(m) {
				p.Stop(1002, "BAD_REQUEST")
				break
			}
			continue
		}
		control, err := wire.DecodeControl(b)
		if err != nil {
			p.Stop(1002, "BAD_REQUEST")
			break
		}
		last := &warp
		if control.T == "resync" {
			last = &resync
		}
		if now.Sub(*last) < time.Second {
			control = wire.Control{T: "error"}
		} else {
			*last = now
		}
		if !p.Control(control) {
			p.Stop(4429, "RATE_LIMIT")
			break
		}
	}
	timeout.Stop()
	workers.Wait()
}
func (s *Server) consume(ctx context.Context, p *room.Peer, v room.View, ticket string) {
	select {
	case s.consumes <- struct{}{}:
	default:
		s.r.Stats.Rejected.Add(1)
		p.Stop(4429, "RATE_LIMIT")
		return
	}
	sent := time.Now()
	g, code := s.api.Consume(ctx, core.Consume{V: 1, Boot: v.Boot, MapID: v.MapID, Ticket: ticket})
	<-s.consumes
	if ctx.Err() != nil || p.Dead() {
		return
	}
	if code != "" {
		switch code {
		case "NODE_AUTH", "UNKNOWN_SERVER", "INSTANCE_BUSY", "VERSION", "MAP_MISMATCH", "DRAINING":
			s.r.Invalidate()
		}
		s.r.Stats.Rejected.Add(1)
		p.Stop(wire.CloseCode(code), code)
		return
	}
	select {
	case s.r.Join <- room.Admission{Peer: p, Boot: v.Boot, MapID: v.MapID, Sent: sent, Grant: g}:
	default:
		s.r.Stats.Rejected.Add(1)
		p.Stop(4429, "RATE_LIMIT")
	}
}
func (s *Server) write(ctx context.Context, c *websocket.Conn, p *room.Peer) {
	send := func(kind websocket.MessageType, b []byte) bool {
		if kind == websocket.MessageText && len(b) > 1024 {
			return false
		}
		deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if c.Write(deadline, kind, b) != nil {
			return false
		}
		s.r.Stats.Bytes.Add(uint64(len(b)))
		return true
	}
	defer p.Stop(1000, "")
	for {
		select {
		case <-ctx.Done():
			return
		case end := <-p.End:
			if end.Code != "" {
				send(websocket.MessageText, wire.Error(end.Code))
			}
			c.Close(websocket.StatusCode(end.Status), end.Code)
			return
		case <-p.Wake:
			if p.Dead() {
				continue
			}
			b := p.Pop()
			for _, text := range b.Text {
				if !send(websocket.MessageText, text) {
					return
				}
			}
			if len(b.Data) > 0 && !send(websocket.MessageBinary, b.Data) {
				return
			}
		}
	}
}
func (s *Server) keepalive(ctx context.Context, c interface{ Ping(context.Context) error }, p *room.Peer, start time.Time, pong *atomic.Int64) {
	timer := time.NewTicker(15 * time.Second)
	defer timer.Stop()
	// Pong deadlines are relative to the most recent Pong, independent of
	// the Ping ticker phase. Keep the callback nonblocking.
	deadline := time.NewTimer(45 * time.Second)
	defer deadline.Stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			left := 45*time.Second - (time.Since(start) - time.Duration(pong.Load()))
			if left <= 0 {
				p.Stop(1008, "")
				return
			}
			deadline.Reset(left)
		case <-timer.C:
			wg.Go(func() {
				ping, cancel := context.WithTimeout(ctx, 45*time.Second)
				defer cancel()
				if c.Ping(ping) != nil && ctx.Err() == nil {
					p.Stop(1008, "")
				}
			})
		}
	}
}
