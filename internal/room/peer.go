package room

import (
	"sync"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type Close struct {
	Status int
	Code   string
}
type Batch struct {
	Text [][]byte
	Data []byte
}

// A Peer is a unique connection generation. Nothing is keyed by a recycled
// socket address, pid or nickname. The reader and writer only touch mailboxes.
type Peer struct {
	mu           sync.Mutex
	dead, active bool
	rev, seq     uint16
	started      bool
	latest       wire.Move
	controls     []wire.Control
	warpPending  bool
	pending      Batch
	Wake         chan struct{}
	End          chan Close
	Accepted     chan struct{}
}

func NewPeer() *Peer {
	return &Peer{Wake: make(chan struct{}, 1), End: make(chan Close, 1), Accepted: make(chan struct{})}
}
func (p *Peer) Stop(status int, code string) { p.mu.Lock(); defer p.mu.Unlock(); p.stop(status, code) }
func (p *Peer) stop(status int, code string) {
	if !p.dead {
		p.dead = true
		p.End <- Close{status, code}
	}
}
func (p *Peer) Dead() bool   { p.mu.Lock(); defer p.mu.Unlock(); return p.dead }
func (p *Peer) Active() bool { p.mu.Lock(); defer p.mu.Unlock(); return p.active && !p.dead }
func (p *Peer) Move(m wire.Move) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.active || p.dead {
		return false
	}
	if p.warpPending || m.Rev != p.rev || !wire.Newer(m.Seq, p.seq) {
		return true
	}
	if !p.started && m.Seq != 1 {
		return false
	}
	p.started = true
	p.latest = m
	p.seq = m.Seq
	return true
}
func (p *Peer) Control(c wire.Control) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dead || !p.active || len(p.controls) >= 8 {
		return false
	}
	if c.T == "warp" {
		if p.warpPending {
			return false
		}
		p.warpPending = true
		p.latest = wire.Move{}
	}
	p.controls = append(p.controls, c)
	return true
}
func (p *Peer) take() (wire.Move, []wire.Control) {
	p.mu.Lock()
	defer p.mu.Unlock()
	m, cs := p.latest, p.controls
	p.latest = wire.Move{}
	p.controls = nil
	return m, cs
}
func (p *Peer) reset(rev, ack uint16) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.latest = wire.Move{}
	p.rev = rev
	p.seq = ack
	p.warpPending = false
}

// Offer preserves ordered control frames. Superseding a queued position
// always promotes its replacement to a full snapshot under the same lock.
func (p *Peer) offer(text [][]byte, s wire.Snapshot, all []wire.Record, send bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dead {
		return false
	}
	if len(p.pending.Text)+len(text) > 256 {
		p.stop(4429, "RATE_LIMIT")
		return true
	}
	p.pending.Text = append(p.pending.Text, text...)
	// Even a control-only tick can remove a pid in the queued snapshot.
	replaced := p.pending.Data != nil
	if replaced {
		send = true
		s.Type = wire.Full
		s.Records = all
	}
	if send {
		data, e := s.Encode()
		if e != nil {
			p.stop(1011, "UNAVAILABLE")
			return false
		}
		p.pending.Data = data
	}
	select {
	case p.Wake <- struct{}{}:
	default:
	}
	return replaced
}
func (p *Peer) Pop() Batch {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.pending
	p.pending = Batch{}
	return b
}

type Admission struct {
	Peer        *Peer
	Boot, MapID string
	Sent        time.Time
	Grant       core.Grant
}
