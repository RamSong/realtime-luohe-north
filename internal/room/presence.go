package room

import (
	"context"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type exchange struct {
	boot, world string
	sent        time.Time
	people      []core.Visitor
}
type visitor struct {
	wire.Record
	subject, name string
	grant         int64
	dirty         bool
}

// One request at a time, always reading the latest published tick. Remote
// projections never enter the local player, admission or lease lists.
func (r *Room) Share(ctx context.Context, api *core.Client) {
	timer := time.NewTicker(150 * time.Millisecond)
	defer timer.Stop()
	active := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		v := r.View()
		if v.MapID == "" || len(v.Leases) == 0 && !active {
			continue
		}
		sent := time.Now()
		reply, code := api.Exchange(ctx, core.Presence{V: 1, Boot: v.Boot, MapID: v.MapID, Leases: v.Leases, Poses: v.Poses})
		if code != "" {
			continue
		}
		active = len(v.Leases) > 0
		r.incoming.Store(&exchange{v.Boot, v.MapID, sent, reply.People})
	}
}

func (r *Room) project(now time.Time) bool {
	if len(r.players) == 0 || now.Sub(r.lastExchange) > 1500*time.Millisecond {
		r.visitors = nil
	}
	for i := range r.visitors {
		r.visitors[i].dirty = false
	}
	if e := r.incoming.Swap(nil); e != nil && e.boot == r.state.Boot && e.world == r.state.MapID && now.Sub(e.sent) < 1500*time.Millisecond {
		r.lastExchange = e.sent
		next := make([]visitor, 0, len(e.people))
		for _, v := range e.people {
			rec := v.Pose.Record()
			if !r.world.World.Contains(rec.Pose) {
				continue
			}
			rec.Layer = Layer(rec.Pose)
			dirty := true
			for _, old := range r.visitors {
				if old.subject == v.Subject && old.grant == v.Grant && old.name == v.Name {
					rec.PID = old.PID
					dirty = rec != old.Record
					break
				}
			}
			if rec.PID == 0 {
				rec.PID = r.nextPID()
			}
			next = append(next, visitor{rec, v.Subject, v.Name, v.Grant, dirty})
		}
		r.visitors = next
	}
	target := false
	for i := range r.visitors {
		v := &r.visitors[i]
		for _, p := range r.players {
			if p.auth.Subject == v.subject {
				v.PID = 0
				break
			}
		}
		if v.PID != 0 && triggers(v.Pose) {
			target = true
		}
	}
	return target
}
