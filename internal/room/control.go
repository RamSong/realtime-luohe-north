package room

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
)

func (r *Room) apply(ctx context.Context, u Renewal) bool {
	u.Done = make(chan struct{})
	select {
	case <-ctx.Done():
		return false
	case r.Renew <- u:
	}
	select {
	case <-ctx.Done():
		return false
	case <-u.Done:
		return true
	}
}
func (r *Room) beat(v View, boot, id string, drain bool) core.Beat {
	return core.Beat{V: 1, Boot: boot, MapID: id, Max: r.Max, Draining: drain, Leases: v.Leases}
}
func (r *Room) Final(ctx context.Context, api core.API) {
	v := r.View()
	if v.Boot != "" {
		api.Heartbeat(ctx, r.beat(v, v.Boot, v.MapID, true))
	}
}

// Control is the sole heartbeat producer. It never holds a room lock during
// I/O. A failed consume can also invalidate the machine's configuration.
func (r *Room) Control(ctx context.Context, api core.API) {
	boot := core.BootID()
	var m core.Map
	verify := true
	backoff := time.Second
	var wait time.Duration
	var lastCode string
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		case <-r.fault:
			verify = true
			if !r.apply(ctx, Renewal{Block: true}) {
				return
			}
			r.invalid.Store(false)
		}
		v := r.View()
		var code string
		if verify || !v.Ready(time.Now()) {
			var fresh core.Map
			fresh, code = api.World(ctx)
			if code == "" {
				if m.ID != "" && fresh.ID != m.ID {
					if !r.apply(ctx, Renewal{Block: true}) {
						return
					}
					v = r.View()
					if len(v.Leases) > 0 {
						wait = time.Second
						continue
					}
					boot = core.BootID()
				}
				m = fresh
				verify = false
				v = r.View()
			}
		}
		sent := time.Now()
		if code == "" {
			b := r.beat(v, boot, m.ID, r.localDrain.Load())
			var result core.Result
			result, code = api.Heartbeat(ctx, b)
			if code == "" {
				if !r.apply(ctx, Renewal{Map: m, Request: b, Result: result, Sent: sent}) {
					return
				}
				if v.Last.IsZero() || lastCode != "" || v.Draining != result.Draining {
					slog.Info("heartbeat accepted", "draining", result.Draining, "limit", min(r.Max, result.Limit))
				}
				lastCode = ""
				backoff = time.Second
				wait = time.Until(sent.Add(core.HeartbeatInterval))
				continue
			}
		}
		if ctx.Err() != nil {
			return
		}
		if code != lastCode {
			slog.Warn("control plane unavailable", "code", code)
			lastCode = code
		}
		if code != "UNAVAILABLE" && code != "RATE_LIMIT" {
			verify = true
			if !r.apply(ctx, Renewal{Block: true}) {
				return
			}
		}
		if !v.Last.IsZero() && code != "INSTANCE_BUSY" {
			wait = time.Until(sent.Add(core.HeartbeatInterval))
			continue
		}
		if code == "INSTANCE_BUSY" {
			backoff = 10 * time.Second
		}
		wait = backoff - time.Duration(rand.Int64N(int64(backoff/5)))
		backoff = min(10*time.Second, 2*backoff)
	}
}
