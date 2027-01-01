package room

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
)

type simulatedAPI struct {
	core.API
	mu    sync.Mutex
	world core.Map
	beats []core.Beat
	fault string
	reads int
}

func (a *simulatedAPI) World(context.Context) (core.Map, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reads++
	return a.world, ""
}
func (a *simulatedAPI) Heartbeat(_ context.Context, b core.Beat) (core.Result, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.beats = append(a.beats, b)
	return core.Result{V: 1, Limit: 4, TTL: 30000}, a.fault
}
func TestControlClock(t *testing.T) {
	f := testkit.Sample(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r := New("north-01", 32)
		a := &simulatedAPI{world: core.Map{V: 1, ID: f.ID, World: f.World}}
		// Allow API calls while time advances. Inspect and change the model
		// under the same lock used by both simulated HTTP methods.
		a.mu.Lock()
		defer a.mu.Unlock()
		go r.Run(ctx)
		go r.Control(ctx, a)
		advance := func(dt time.Duration) {
			a.mu.Unlock()
			time.Sleep(dt)
			synctest.Wait()
			a.mu.Lock()
		}
		advance(300 * time.Millisecond)
		initial := r.View()
		if !initial.Ready(time.Now()) || initial.Limit != 4 || len(a.beats) != 1 {
			t.Fatal("startup")
		}
		s := sim{now: time.Now(), r: r, u: Renewal{Map: a.world, Request: a.beats[0]}}
		p := s.add(0)
		advance(200 * time.Millisecond)
		advance(10 * time.Second)
		if len(a.beats) != 2 || len(a.beats[1].Leases) != 1 {
			t.Fatal("heartbeat cadence")
		}
		a.fault = "UNAVAILABLE"
		advance(10 * time.Second)
		if !r.View().Ready(time.Now()) {
			t.Fatal("early shutdown")
		}
		advance(10 * time.Second)
		if r.View().Ready(time.Now()) || p.Dead() {
			t.Fatal("staleness")
		}
		advance(10 * time.Second)
		closed(t, p, 4401)
		a.fault = ""
		advance(10 * time.Second)
		if !r.View().Ready(time.Now()) || a.reads < 2 {
			t.Fatal("failed recovery")
		}
		a.fault = "MAP_MISMATCH"
		advance(10 * time.Second)
		if r.View().Ready(time.Now()) {
			t.Fatal("map mismatch")
		}
		a.fault = ""
		a.world.ID = testkit.NewMapID()
		advance(10 * time.Second)
		v := r.View()
		if !v.Ready(time.Now()) || v.Boot == initial.Boot || v.MapID != a.world.ID {
			t.Fatal("map rotation")
		}
		r.Drain()
		advance(10 * time.Second)
		if r.View().Ready(time.Now()) || !a.beats[len(a.beats)-1].Draining {
			t.Fatal("drain")
		}
	})
}
