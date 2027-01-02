package room

import (
	"math"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func Layer(p wire.Pose) uint8 {
	if p.Motion >= wire.Jump {
		return 255
	}
	if p.X > 6283 && p.X < 13350 && p.Z > -3562 && p.Z < -2347 {
		floor := int(math.Round(float64(p.Y-60) / 382))
		if floor >= 0 && floor <= 3 && abs(p.Y-60-floor*382) <= 25 {
			return uint8(floor)
		}
		return 255
	}
	return 254
}
func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
func nearby(a, b wire.Record, was bool) bool {
	dy := int64(a.Y - b.Y)
	if a.Layer < 4 && b.Layer < 4 && a.Layer != b.Layer {
		return false
	}
	if (a.Layer < 4 || b.Layer < 4) && abs(int(dy)) > 220 {
		return false
	}
	dx, dz := int64(a.X-b.X), int64(a.Z-b.Z)
	r := int64(6000)
	if was {
		r = 6800
	}
	return dx*dx+dy*dy+dz*dz <= r*r
}
func triggers(p wire.Pose) bool { return p.Y < 300 && abs(p.Z-1600) < 1080 && abs(p.X) < 1460 }

// Arrival times include network stalls and skipped samples. The browser owns
// movement physics. The room checks the resulting pose and flight permission.
func (p *player) validate(w core.World, to wire.Pose) bool {
	return to.Valid() && w.Contains(to) && (to.Motion != wire.Fly || p.auth.Fly)
}
func (p *player) reset(to wire.Pose, reason string, now time.Time) {
	p.Pose = to
	p.Rev = wire.NextRev(p.Rev)
	p.accepted = now
	p.full = true
	p.dirty = true
	p.peer.reset(p.Rev, p.ack)
	p.text = append(p.text, wire.JSON(map[string]any{"t": "reset", "rev": p.Rev, "reason": reason}))
}
func (r *Room) advance(p *player, now time.Time) {
	m, cs := p.peer.take()
	for _, c := range cs {
		switch c.T {
		case "warp":
			if to, ok := r.world.World.Spot(c.ID); ok {
				p.reset(to, "warp", now)
			} else {
				p.peer.reset(p.Rev, p.ack)
				p.text = append(p.text, wire.Error("BAD_REQUEST"))
			}
		case "resync":
			p.full = true
			p.resync = true
		case "error":
			p.text = append(p.text, wire.Error("RATE_LIMIT"))
		}
	}
	if m.Rev == p.Rev && wire.Newer(m.Seq, p.ack) {
		if p.validate(r.world.World, m.Pose) {
			p.Pose = m.Pose
			p.accepted = now
			p.ack = m.Seq
			p.dirty = true
		} else if now.Sub(p.lastBad) >= 400*time.Millisecond {
			p.lastBad = now
			r.Stats.Corrections.Add(1)
			p.text = append(p.text, wire.Error("BAD_MOVE"))
			p.reset(p.Pose, "correct", now)
		}
	}
	if (p.Motion == wire.Walk || p.Motion == wire.Run) && now.Sub(p.accepted) >= 500*time.Millisecond {
		p.Motion = wire.Idle
		p.dirty = true
	}
	p.Layer = Layer(p.Pose)
}
