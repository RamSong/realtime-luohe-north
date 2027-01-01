// Package room owns all authoritative player state on one 10 Hz loop.
package room

import (
	"context"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type Stats struct{ Ticks, Rejected, Corrections, Dropped, Bytes atomic.Uint64 }
type View struct {
	Boot, MapID string
	Last        time.Time
	Leases      []string
	Poses       []core.Position
	Draining    bool
	Limit       int
}

func (v View) Ready(now time.Time) bool {
	return !v.Draining && v.MapID != "" && !v.Last.IsZero() && now.Sub(v.Last) < core.Stale
}

// Renewal contains the exact list sent, so a racing join cannot be renewed
// or revoked by an older request. Only the clock applies these events.
type Renewal struct {
	Map     core.Map
	Request core.Beat
	Result  core.Result
	Sent    time.Time
	Block   bool
	Done    chan struct{}
}
type player struct {
	wire.Record
	auth                                 core.Grant
	peer                                 *Peer
	expires, accepted, lastBad, lastFull time.Time
	budget                               budget
	bad                                  int
	ack                                  uint16
	dirty, full, resync                  bool
	text                                 [][]byte
	visible                              map[uint16]uint32 // pid -> last visible tick
	mask                                 uint64
}
type grantMark struct {
	value int64
	until time.Time
}
type Room struct {
	ID           string
	Max          int
	Stats        Stats
	Join         chan Admission
	Renew        chan Renewal
	fault        chan struct{}
	invalid      atomic.Bool
	localDrain   atomic.Bool
	view         atomic.Pointer[View]
	incoming     atomic.Pointer[exchange]
	visitors     []visitor
	lastExchange time.Time
	state        View
	world        core.Map
	players      []*player
	recent       map[string]grantMark
	pid          uint16
	tick         uint32
	gate         float64
	prev         time.Time
}

func New(id string, maxPlayers int) *Room {
	r := &Room{
		ID: id, Max: maxPlayers, Join: make(chan Admission, 16),
		Renew: make(chan Renewal, 1), fault: make(chan struct{}, 1),
		recent: map[string]grantMark{},
	}
	r.publish()
	return r
}
func (r *Room) View() View {
	v := *r.view.Load()
	v.Draining = v.Draining || r.localDrain.Load() || r.invalid.Load()
	return v
}
func (r *Room) Drain() { r.localDrain.Store(true) }

// Invalidate closes the admission gate immediately, even during a heartbeat.
// The controller must recheck the world before accepting another grant.
func (r *Room) Invalidate() {
	if r.invalid.Swap(true) {
		return
	}
	r.fault <- struct{}{}
}
func (r *Room) publish() {
	v := r.state
	v.Leases = make([]string, len(r.players))
	v.Poses = make([]core.Position, len(r.players))
	for i, p := range r.players {
		v.Leases[i] = p.auth.Lease
		v.Poses[i] = core.PositionOf(p.Record)
	}
	r.view.Store(&v)
}
func (r *Room) renewal(u Renewal, now time.Time) {
	if u.Block {
		r.state.Draining = true
		return
	}
	if u.Request.Boot != r.state.Boot || r.state.MapID != u.Map.ID {
		for _, p := range r.players {
			p.peer.Stop(4409, "MAP_MISMATCH")
		}
		clear(r.recent)
		r.visitors = nil
		r.gate = 0
	}
	r.world = u.Map
	r.state = View{Boot: u.Request.Boot, MapID: u.Map.ID, Limit: min(r.Max, u.Result.Limit), Last: u.Sent, Draining: u.Result.Draining}
	for _, p := range r.players {
		if !now.Before(p.expires) || !slices.Contains(u.Request.Leases, p.auth.Lease) {
			continue
		}
		if slices.Contains(u.Result.Revoke, p.auth.Lease) {
			p.peer.Stop(4401, "AUTH_REQUIRED")
		} else {
			p.expires = u.Sent.Add(core.TTL)
		}
	}
}
func (r *Room) nextPID() uint16 {
	for {
		r.pid = wire.NextRev(r.pid)
		used := slices.ContainsFunc(r.visitors, func(v visitor) bool { return v.PID == r.pid })
		for _, p := range r.players {
			if _, visible := p.visible[r.pid]; p.PID == r.pid || visible {
				used = true
				break
			}
		}
		if !used {
			return r.pid
		}
	}
}
func (r *Room) admit(a Admission, now time.Time) {
	g := a.Grant
	peer := a.Peer
	reject := func(status int, code string) { r.Stats.Rejected.Add(1); peer.Stop(status, code) }
	if peer.Dead() {
		return
	}
	if r.localDrain.Load() || r.state.Draining {
		reject(4503, "DRAINING")
		return
	}
	if !r.state.Ready(now) || r.invalid.Load() || a.Boot != r.state.Boot || a.MapID != r.state.MapID || !now.Before(a.Sent.Add(core.TTL)) {
		reject(4503, "UNAVAILABLE")
		return
	}
	spawn, ok := r.world.World.Spot(g.Spawn)
	if !ok || !g.Valid() {
		reject(4503, "UNAVAILABLE")
		return
	}
	if mark := r.recent[g.Subject]; mark.value >= g.Grant {
		reject(4410, "")
		return
	}
	old := -1
	for i, p := range r.players {
		if p.auth.Subject == g.Subject {
			if g.Grant <= p.auth.Grant {
				reject(4410, "")
				return
			}
			old = i
		}
		if p.auth.Lease == g.Lease {
			reject(4401, "TICKET_INVALID")
			return
		}
	}
	r.recent[g.Subject] = grantMark{g.Grant, now.Add(core.TTL)}
	if old < 0 && len(r.players) >= r.state.Limit {
		reject(4503, "FULL")
		return
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if peer.dead {
		return
	}
	pid := r.nextPID()
	if old >= 0 {
		r.players[old].peer.Stop(4410, "")
		r.players = slices.Delete(r.players, old, old+1)
	}
	p := &player{
		Record: wire.Record{PID: pid, Rev: 1, Pose: spawn, Layer: Layer(spawn)},
		auth:   g, peer: peer, expires: a.Sent.Add(core.TTL), accepted: now,
		budget: budget{horizontal: 2, vertical: 2}, visible: map[uint16]uint32{},
		full: true, dirty: true,
	}
	p.text = append(p.text, wire.JSON(map[string]any{"t": "welcome", "v": 1, "serverId": r.ID, "pid": pid, "hz": wire.Hz, "rev": 1, "canFly": g.Fly}))
	r.players = append(r.players, p)
	slices.SortFunc(r.players, func(x, y *player) int { return int(x.PID) - int(y.PID) })
	peer.active = true
	peer.rev = 1
	close(peer.Accepted)
}
func (r *Room) Step(now time.Time) {
	dt := .1
	steps := uint32(1)
	if !r.prev.IsZero() {
		elapsed := now.Sub(r.prev)
		dt = max(0, min(.3, elapsed.Seconds()))
		steps = max(1, uint32(elapsed.Round(100*time.Millisecond)/(100*time.Millisecond)))
	}
	r.prev = now
	r.tick += steps
	var done chan struct{}
	select {
	case u := <-r.Renew:
		r.renewal(u, now)
		done = u.Done
	default:
	}
	for key, m := range r.recent {
		if !now.Before(m.until) {
			delete(r.recent, key)
		}
	}
	r.players = slices.DeleteFunc(r.players, func(p *player) bool {
		if !now.Before(p.expires) {
			p.peer.Stop(4401, "AUTH_REQUIRED")
		}
		return p.peer.Dead()
	})
	for n := len(r.Join); n > 0; n-- {
		r.admit(<-r.Join, now)
	}
	for _, p := range r.players {
		r.advance(p, now)
	}
	r.players = slices.DeleteFunc(r.players, func(p *player) bool { return p.peer.Dead() })
	target := r.project(now)
	for i, p := range r.players {
		target = target || triggers(p.Pose)
		p.mask = 1 << i
		for j, q := range r.players[:i] {
			_, was := p.visible[q.PID]
			if nearby(p.Record, q.Record, was) {
				p.mask |= 1 << j
				q.mask |= 1 << i
			}
		}
	}
	before := byte(math.Round(r.gate * 255))
	if target {
		r.gate = min(1, r.gate+dt*1.8)
	} else {
		r.gate = max(0, r.gate-dt*1.8)
	}
	gate := byte(math.Round(r.gate * 255))
	for _, p := range r.players {
		r.broadcast(p, now, gate, gate != before)
	}
	for _, p := range r.players {
		p.dirty = false
	}
	r.publish()
	r.Stats.Ticks.Add(1)
	if done != nil {
		close(done)
	}
}
func (r *Room) broadcast(p *player, now time.Time, gate byte, gateChanged bool) {
	var all, delta [64]wire.Record
	var n, k int
	var adds uint64
	if now.Sub(p.lastFull) >= time.Second || r.tick%wire.Hz == 0 {
		p.full = true
	}
	for i, q := range r.players {
		if p.mask&(1<<i) == 0 {
			continue
		}
		_, was := p.visible[q.PID]
		add := p != q && !was
		if add {
			adds |= 1 << i
		}
		if p != q {
			p.visible[q.PID] = r.tick
		}
		all[n] = q.Record
		n++
		if q.dirty || add {
			delta[k] = q.Record
			k++
		}
	}
	var arrivals []visitor
	for _, q := range r.visitors {
		if n == len(all) {
			break
		}
		_, was := p.visible[q.PID]
		if q.PID == 0 || !nearby(p.Record, q.Record, was) {
			continue
		}
		p.visible[q.PID] = r.tick
		if !was || p.resync {
			arrivals = append(arrivals, q)
		}
		all[n] = q.Record
		n++
		if q.dirty || !was {
			delta[k] = q.Record
			k++
		}
	}
	var removed []uint16
	for id, tick := range p.visible {
		if tick != r.tick {
			removed = append(removed, id)
			delete(p.visible, id)
		}
	}
	slices.Sort(removed)
	for _, id := range removed {
		p.text = append(p.text, wire.JSON(map[string]any{"t": "remove", "pid": id}))
	}
	for i, q := range r.players {
		if q != p && p.mask&(1<<i) != 0 && (p.resync || adds&(1<<i) != 0) {
			p.text = append(p.text, wire.JSON(map[string]any{"t": "add", "pid": q.PID, "name": q.auth.Name}))
		}
	}
	for _, v := range arrivals {
		p.text = append(p.text, wire.JSON(map[string]any{"t": "add", "pid": v.PID, "name": v.name}))
	}
	send := p.full || k > 0 || gateChanged
	if send || len(p.text) > 0 {
		s := wire.Snapshot{Type: wire.Delta, Tick: r.tick, Ack: p.ack, Gate: gate, Records: delta[:k]}
		if p.full {
			s.Type = wire.Full
			s.Records = all[:n]
			p.lastFull = now
		}
		if p.peer.offer(p.text, s, all[:n], send) {
			r.Stats.Dropped.Add(1)
		}
	}
	p.full = false
	p.resync = false
	p.text = nil
}
func (r *Room) Run(ctx context.Context) {
	timer := time.NewTicker(time.Second / wire.Hz)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			r.Step(time.Now())
		}
	}
}
