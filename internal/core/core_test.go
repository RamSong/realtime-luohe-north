package core_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func TestLifecycle(t *testing.T) {
	const id = "north-01"
	ctx := t.Context()
	m := testkit.Start(t, id)
	now := time.Now()
	m.Now = func() time.Time { return now }
	api := core.New(m.Server.URL, id, m.Lines[id].Key)
	if _, code := core.New(m.Server.URL, id, testkit.Random(32)).World(ctx); code != "NODE_AUTH" {
		t.Fatal(code)
	}
	w, code := api.World(ctx)
	if code != "" || !w.Valid() {
		t.Fatal(code)
	}
	b := core.Beat{V: 1, Boot: core.BootID(), MapID: w.ID, Max: 32, Leases: []string{}}
	if _, code = api.Heartbeat(ctx, b); code != "" {
		t.Fatal(code)
	}
	q := core.Consume{V: 1, Boot: b.Boot, MapID: w.ID, Ticket: m.Ticket(id, "a", 0)}
	var wg sync.WaitGroup
	var ok, invalid atomic.Int32
	var grant core.Grant
	for range 8 {
		wg.Go(func() {
			g, e := api.Consume(ctx, q)
			switch e {
			case "":
				if ok.Add(1) == 1 {
					grant = g
				}
			case "TICKET_INVALID":
				invalid.Add(1)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 1 || invalid.Load() != 7 {
		t.Fatal("ticket race")
	}
	q.Ticket = m.Ticket(id, "a", 0)
	newer, e := api.Consume(ctx, q)
	if e != "" || newer.Subject != grant.Subject || newer.Grant <= grant.Grant || newer.Lease == grant.Lease {
		t.Fatal("grant")
	}
	b.Leases = []string{grant.Lease, newer.Lease}
	res, e := api.Heartbeat(ctx, b)
	if e != "" || len(res.Revoke) != 1 || res.Revoke[0] != grant.Lease {
		t.Fatal("superseded lease")
	}
	m.Revoke("a")
	res, e = api.Heartbeat(ctx, b)
	if e != "" || len(res.Revoke) != 2 {
		t.Fatal("logout")
	}
	q.Ticket = m.Ticket(id, "b", 0)
	m.Lock()
	now = now.Add(20 * time.Second)
	m.Unlock()
	if _, e := api.Consume(ctx, q); e != "TICKET_INVALID" {
		t.Fatal("expired ticket")
	}
	b.Boot = core.BootID()
	if _, e := api.Heartbeat(ctx, b); e != "INSTANCE_BUSY" {
		t.Fatal("old instance")
	}
	m.Lock()
	now = now.Add(6 * time.Second)
	m.Unlock()
	if m.Ticket(id, "b", 0) != "" {
		t.Fatal("stale node")
	}
	if _, e := api.Heartbeat(ctx, b); e != "" {
		t.Fatal("restart")
	}
}
func TestWorldAndGrant(t *testing.T) {
	for _, mutate := range []func(*core.Map){func(m *core.Map) { m.V = 2 }, func(m *core.Map) { m.ID = "bad" }, func(m *core.Map) { m.World.Assets = "" }, func(m *core.Map) { m.World.Rules = 2 }, func(m *core.Map) { m.World.Bounds[0] = -32769 }, func(m *core.Map) { m.World.Bounds[4] = -52769 }, func(m *core.Map) { m.World.Spots = m.World.Spots[1:] }, func(m *core.Map) { m.World.Spots[1][0] = 0 }, func(m *core.Map) { m.World.Spots[1][1] = 24901 }, func(m *core.Map) { m.World.Spots[1][4] = 65536 }, func(m *core.Map) { m.World.Spots[1][5] = -89 }} {
		f := testkit.Sample(t)
		m := core.Map{V: 1, ID: f.ID, World: f.World}
		mutate(&m)
		if m.Valid() {
			t.Fatal("invalid map accepted")
		}
	}
	g := core.Grant{V: 1, Lease: testkit.Random(16), Subject: testkit.Random(16), Name: strings.Repeat("校", 32), Grant: 1<<53 - 1, TTL: 30000}
	if !g.Valid() {
		t.Fatal("valid grant")
	}
	for _, mutate := range []func(*core.Grant){func(g *core.Grant) { g.Name += "a" }, func(g *core.Grant) { g.Name = "\n" }, func(g *core.Grant) { g.Name = "" }, func(g *core.Grant) { g.TTL++ }, func(g *core.Grant) { g.Grant++ }, func(g *core.Grant) { g.Grant = 0 }, func(g *core.Grant) { g.Lease += "=" }, func(g *core.Grant) { g.Subject = "" }} {
		bad := g
		mutate(&bad)
		if bad.Valid() {
			t.Fatal("invalid grant")
		}
	}
}
func TestRejectResponses(t *testing.T) {
	f := testkit.Sample(t)
	body := string(wire.JSON(core.Map{V: 1, ID: f.ID, World: f.World}))
	for _, b := range []string{body + body, strings.Replace(body, `"v":1`, `"v":1,"v":1`, 1), strings.Replace(body, `"rules":1`, `"Rules":1`, 1), strings.Replace(body, "3980]", "3980,1]", 1), strings.Repeat(" ", core.MaxBody) + body} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(b))
		}))
		if _, e := core.New(server.URL, "north", testkit.Random(32)).World(t.Context()); e == "" {
			t.Fatal("bad response accepted")
		}
		server.Close()
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); http.Redirect(w, r, "/other", 307) }))
	defer srv.Close()
	if _, e := core.New(srv.URL, "north", testkit.Random(32)).World(t.Context()); e != "UNAVAILABLE" || calls.Load() != 1 {
		t.Fatal("redirect")
	}
}
