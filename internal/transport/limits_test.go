package transport

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/room"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
	"github.com/coder/websocket"
)

func TestUnauthenticatedLimits(t *testing.T) {
	m := testkit.Start(t, first)
	m.Delay["consume"] = 1500 * time.Millisecond
	n := startNode(t, m, first, 1)
	n.ready(t)
	var pending []*websocket.Conn
	for range 16 {
		pending = append(pending, n.dial(t, origin, wire.Protocol, 101))
	}
	n.dial(t, origin, wire.Protocol, 429)
	if m.Count("consume") != 0 || len(n.r.View().Leases) != 0 {
		t.Fatal("unverified connection consumed capacity")
	}
	for i := range 9 {
		q := wire.Join{T: "join", V: 1, Ticket: m.Ticket(first, string(rune('a'+i)), 0), MapID: n.r.View().MapID}
		send(t, pending[i], websocket.MessageText, wire.JSON(q))
		if i == 7 {
			until(t, func() bool { return m.Count("consume") == 8 })
		}
	}
	expectError(t, pending[8], "RATE_LIMIT", 4429)
	for i, c := range pending {
		if i != 8 {
			c.CloseNow()
		}
	}
	until(t, func() bool { return len(n.ws.pending) == 0 && len(n.ws.consumes) == 0 })
	if m.Count("consume") != 8 || len(n.r.View().Leases) != 0 {
		t.Fatal("dangling consume")
	}
	m.Lock()
	m.Delay["consume"] = 0
	m.Unlock()
	c := n.join(t, m.Ticket(first, "good", 0))
	welcome(t, c, first, 0)
	send(t, c, websocket.MessageText, wire.JSON(wire.Join{T: "join", V: 1, Ticket: testkit.Random(32), MapID: n.r.View().MapID}))
	expectError(t, c, "BAD_REQUEST", 1002)
}
func TestJoinTimeout(t *testing.T) {
	t.Parallel()
	m := testkit.Start(t, first)
	n := startNode(t, m, first, 32)
	n.ready(t)
	c := n.dial(t, origin, wire.Protocol, 101)
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	_, _, e := c.Read(ctx)
	if e != nil || time.Since(start) < 4800*time.Millisecond {
		t.Fatal("join deadline", e)
	}
	expectError(t, c, "", 4401)
	if m.Count("consume") != 0 {
		t.Fatal("timeout consumed ticket")
	}
}

type fakePing struct{ calls atomic.Int32 }

func (f *fakePing) Ping(context.Context) error { f.calls.Add(1); return nil }
func TestPingClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := room.NewPeer()
		var pong atomic.Int64
		f := &fakePing{}
		go (&Server{}).keepalive(ctx, f, p, time.Now(), &pong)
		time.Sleep(16 * time.Second)
		synctest.Wait()
		if f.calls.Load() != 1 {
			t.Fatal("ping interval")
		}
		pong.Store(int64(16 * time.Second))
		time.Sleep(44 * time.Second)
		synctest.Wait()
		if p.Dead() || f.calls.Load() != 4 {
			t.Fatal("premature ping timeout")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if !p.Dead() {
			t.Fatal("pong timeout")
		}
	})
}
