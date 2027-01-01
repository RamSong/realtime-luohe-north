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

// Balances are centimeters. Quantization slack belongs to the bucket cap,
// never to an individual packet. Waiting can buy at most 300 ms of travel.
type budget struct {
	horizontal, vertical float64
	jumpStart            time.Time
	jumpY                int
}

func speed(m uint8) float64 {
	switch m {
	case wire.Fly:
		return 2000
	case wire.Run, wire.Jump, wire.Fall:
		return 960
	default:
		return 335
	}
}
func (p *player) validate(w core.World, to wire.Pose, now time.Time) bool {
	from := p.Pose
	if !w.Contains(to) || !to.Valid() || to.Motion == wire.Fly && !p.auth.Fly {
		return false
	}
	dt := min(.3, max(0, now.Sub(p.accepted).Seconds()))
	v := max(speed(from.Motion), speed(to.Motion))
	vy := 500.0
	dy := to.Y - from.Y
	if from.Motion == wire.Fly || to.Motion == wire.Fly {
		vy = 1400
	} else if dy < 0 {
		vy = 1500
	}
	b := p.budget
	b.horizontal = min(v*.3+2, b.horizontal+dt*v) - math.Hypot(float64(to.X-from.X), float64(to.Z-from.Z))
	b.vertical = min(vy*.3+2, b.vertical+dt*vy) - math.Abs(float64(dy))
	if b.horizontal < 0 || b.vertical < 0 {
		return false
	}
	if to.Motion == wire.Jump {
		if from.Motion == wire.Fly || from.Motion == wire.Fall || dy < -2 {
			return false
		}
		if from.Motion != wire.Jump {
			b.jumpStart = now
			b.jumpY = from.Y
		}
		if now.Sub(b.jumpStart) > 600*time.Millisecond || to.Y-b.jumpY > 90 {
			return false
		}
	} else if to.Motion == wire.Fall && from.Motion == wire.Fall && dy > 2 {
		return false
	}
	p.budget = b
	return true
}
func (p *player) reset(to wire.Pose, reason string, now time.Time) {
	p.Pose = to
	p.Rev = wire.NextRev(p.Rev)
	p.accepted = now
	p.budget = budget{horizontal: 2, vertical: 2}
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
		if p.validate(r.world.World, m.Pose, now) {
			p.Pose = m.Pose
			p.accepted = now
			p.ack = m.Seq
			p.dirty = true
		} else {
			if now.Sub(p.lastBad) > 3*time.Second {
				p.bad = 0
			}
			p.bad++
			if p.bad >= 5 {
				p.peer.Stop(1008, "BAD_MOVE")
				return
			}
			if p.bad == 1 || now.Sub(p.lastBad) >= 400*time.Millisecond {
				p.lastBad = now
				r.Stats.Corrections.Add(1)
				p.text = append(p.text, wire.Error("BAD_MOVE"))
				p.reset(p.Pose, "correct", now)
			}
		}
	}
	if (p.Motion == wire.Walk || p.Motion == wire.Run) && now.Sub(p.accepted) >= 500*time.Millisecond {
		p.Motion = wire.Idle
		p.dirty = true
	}
	p.Layer = Layer(p.Pose)
}
