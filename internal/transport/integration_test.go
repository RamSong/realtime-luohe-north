package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/room"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
	"github.com/coder/websocket"
)

const origin = "http://localhost:4186"
const first = "north-01"
const second = "north-02"

type node struct {
	r       *room.Room
	api     core.API
	ws      *Server
	http    *httptest.Server
	stop    func()
	cookies atomic.Int32
}

func startNode(t *testing.T, m *testkit.Mock, id string, limit int) *node {
	t.Helper()
	m.Lock()
	key := m.Lines[id].Key
	m.Unlock()
	n := &node{r: room.New(id, limit), api: core.New(m.Server.URL, id, key)}
	n.ws = New(n.r, n.api, origin)
	n.http = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" {
			n.cookies.Add(1)
		}
		n.ws.ServeHTTP(w, r)
	}))
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { n.r.Run(ctx) })
	wg.Go(func() { n.r.Control(ctx, n.api) })
	n.stop = sync.OnceFunc(func() {
		cancel()
		wg.Wait()
		shutdown, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		n.ws.Shutdown(shutdown)
		n.http.Close()
		if n.cookies.Load() != 0 {
			t.Error("business cookie reached real-time server")
		}
	})
	t.Cleanup(n.stop)
	return n
}
func until(t *testing.T, ok func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatal("condition timed out")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
func (n *node) ready(t *testing.T) {
	t.Helper()
	until(t, func() bool { return n.r.View().Ready(time.Now()) })
}
func (n *node) probe(t *testing.T, path string, status int) {
	t.Helper()
	res, e := http.Get(n.http.URL + path)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("%s got %d", path, res.StatusCode)
	}
}
func (n *node) dial(t *testing.T, site, protocol string, status int) *websocket.Conn {
	t.Helper()
	jar, _ := cookiejar.New(nil)
	u, _ := url.Parse(origin)
	jar.SetCookies(u, []*http.Cookie{{Name: "synthetic", Value: "only-local", Path: "/"}})
	if len(jar.Cookies(u)) != 1 {
		t.Fatal("missing test cookie")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	hdr := http.Header{}
	if site != "" {
		hdr.Set("Origin", site)
	}
	c, res, e := websocket.Dial(ctx, "ws"+strings.TrimPrefix(n.http.URL, "http")+"/v1/ws", &websocket.DialOptions{HTTPClient: &http.Client{Jar: jar}, HTTPHeader: hdr, Subprotocols: []string{protocol}})
	if res == nil || res.StatusCode != status || (status == 101) != (e == nil) {
		t.Fatalf("expected upgrade status %d, got %v %v", status, res, e)
	}
	if c != nil {
		t.Cleanup(func() { c.CloseNow() })
		if c.Subprotocol() != wire.Protocol {
			t.Fatal("subprotocol")
		}
	}
	return c
}
func send(t *testing.T, c *websocket.Conn, typ websocket.MessageType, b []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if e := c.Write(ctx, typ, b); e != nil {
		t.Fatal(e)
	}
}
func (n *node) join(t *testing.T, ticket string) *websocket.Conn {
	t.Helper()
	c := n.dial(t, origin, wire.Protocol, 101)
	send(t, c, websocket.MessageText, wire.JSON(wire.Join{T: "join", V: 1, Ticket: ticket, MapID: n.r.View().MapID}))
	return c
}

type message struct {
	T, Code, Reason, Name, ServerID string
	PID, Rev                        uint16
	Hz, V                           int
	CanFly                          bool
	Snapshot                        wire.Snapshot
	Status                          int
}

func read(t *testing.T, c *websocket.Conn) message {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	k, b, e := c.Read(ctx)
	var msg message
	if e != nil {
		msg.Status = int(websocket.CloseStatus(e))
		if msg.Status < 0 {
			t.Fatal(e)
		}
		return msg
	}
	if k == websocket.MessageText {
		if len(b) > 1024 || json.Unmarshal(b, &msg) != nil || strings.Contains(string(b), "lease") || strings.Contains(string(b), "subject") {
			t.Fatal("invalid server text")
		}
	} else {
		msg.T = "snapshot"
		msg.Snapshot, e = wire.DecodeSnapshot(b)
		if e != nil {
			t.Fatal(e)
		}
	}
	return msg
}
func expect(t *testing.T, c *websocket.Conn, tag string) message {
	t.Helper()
	m := read(t, c)
	if m.T != tag {
		t.Fatalf("expected %s, got %s %s %d", tag, m.T, m.Code, m.Status)
	}
	return m
}
func expectError(t *testing.T, c *websocket.Conn, code string, status int) {
	t.Helper()
	if code != "" {
		if got := expect(t, c, "error").Code; got != code {
			t.Fatalf("want %s got %s", code, got)
		}
	}
	if got := read(t, c).Status; got != status {
		t.Fatalf("want %d got %d", status, got)
	}
}
func welcome(t *testing.T, c *websocket.Conn, id string, others int) wire.Snapshot {
	t.Helper()
	w := expect(t, c, "welcome")
	if w.PID == 0 || w.Rev != 1 || w.ServerID != id || w.Hz != 10 || !w.CanFly || w.V != 1 {
		t.Fatal("welcome")
	}
	for range others {
		a := expect(t, c, "add")
		if a.PID == w.PID || a.Name != "校园访客" {
			t.Fatal("add")
		}
	}
	s := expect(t, c, "snapshot").Snapshot
	if s.Type != wire.Full || s.Ack != 0 || len(s.Records) != others+1 {
		t.Fatal("first snapshot")
	}
	return s
}
func waitMessage(t *testing.T, c *websocket.Conn, tag string) message {
	t.Helper()
	for range 12 {
		m := read(t, c)
		if m.T == tag {
			return m
		}
		if m.T != "snapshot" {
			t.Fatalf("waiting for %s got %s %s", tag, m.T, m.Code)
		}
	}
	t.Fatal("missing message")
	return message{}
}
func TestT01T04TwoLines(t *testing.T) {
	m := testkit.Start(t, first, second)
	a, b := startNode(t, m, first, 32), startNode(t, m, second, 32)
	a.ready(t)
	b.ready(t)
	ca := a.join(t, m.Ticket(first, "a", 0))
	welcome(t, ca, first, 0)
	cb := a.join(t, m.Ticket(first, "b", 0))
	s := welcome(t, cb, first, 1)
	add := waitMessage(t, ca, "add")
	if add.PID != s.Records[1].PID {
		t.Fatal("pid")
	}
	expect(t, ca, "snapshot")
	cc := b.join(t, m.Ticket(second, "c", 0))
	welcome(t, cc, second, 0)
	p := s.Records[1].Pose
	p.X += 20
	p.Motion = wire.Walk
	move, _ := (wire.Move{Seq: 1, Rev: 1, Pose: p}).Encode()
	send(t, cb, websocket.MessageBinary, move)
	update := expect(t, ca, "snapshot").Snapshot
	if update.Records[len(update.Records)-1].Pose != p {
		t.Fatal("motion")
	}
	if expect(t, cb, "snapshot").Snapshot.Ack != 1 {
		t.Fatal("ack")
	}
	send(t, cb, websocket.MessageText, []byte(`{"t":"warp","id":4}`))
	if reset := waitMessage(t, cb, "reset"); reset.Reason != "warp" || reset.Rev != 2 {
		t.Fatal("reset")
	}
	expect(t, cb, "remove")
	s = expect(t, cb, "snapshot").Snapshot
	if s.Type != wire.Full || s.Ack != 1 || len(s.Records) != 1 || s.Records[0].Layer != 3 {
		t.Fatal("warp")
	}
	waitMessage(t, ca, "remove")
	send(t, cb, websocket.MessageBinary, move)
	send(t, cb, websocket.MessageText, []byte(`{"t":"resync"}`))
	s = expect(t, cb, "snapshot").Snapshot
	if s.Type != wire.Full || s.Records[0].Rev != 2 {
		t.Fatal("replay")
	}
	send(t, ca, websocket.MessageText, []byte(`{"t":"warp","id":4}`))
	waitMessage(t, ca, "reset")
	expect(t, ca, "add")
	expect(t, ca, "snapshot")
	waitMessage(t, cb, "add")
	expect(t, cb, "snapshot")
	if e := ca.Close(websocket.StatusNormalClosure, ""); e != nil {
		t.Fatal(e)
	}
	waitMessage(t, cb, "remove")
	if s = expect(t, cc, "snapshot").Snapshot; len(s.Records) != 1 {
		t.Fatal("cross-line visibility")
	}
	if m.Count("consume") != 3 || m.Count("world") != 2 {
		t.Fatal("unexpected core traffic")
	}
}
func TestT02Rejections(t *testing.T) {
	m := testkit.Start(t, first, second)
	a, b := startNode(t, m, first, 8), startNode(t, m, second, 8)
	a.ready(t)
	b.ready(t)
	for _, o := range []string{"", "null", origin + "/", "http://127.0.0.1:4186"} {
		a.dial(t, o, wire.Protocol, 403)
	}
	a.dial(t, origin, "other", 409)
	ticket := m.Ticket(first, "test", 0)
	for _, tc := range []struct {
		data   string
		code   string
		status int
	}{
		{`{"t":"join","v":1,"ticket":"abc","mapId":"wrong"}`, "MAP_MISMATCH", 4409},
		{`{"t":"join","v":1,"v":1,"ticket":"a","mapId":"b"}`, "BAD_REQUEST", 1002},
		{`{"t":"join","v":2,"ticket":"a","mapId":"b"}`, "VERSION", 4409},
		{`{"t":"warp","id":4}`, "BAD_REQUEST", 1002},
		{strings.Repeat("x", 513), "", 1009},
	} {
		c := a.dial(t, origin, wire.Protocol, 101)
		send(t, c, websocket.MessageText, []byte(tc.data))
		expectError(t, c, tc.code, tc.status)
	}
	if m.Count("consume") != 0 {
		t.Fatal("invalid join reached core")
	}
	expectError(t, b.join(t, ticket), "TICKET_INVALID", 4401)
	x, y := a.join(t, ticket), a.join(t, ticket)
	one, two := read(t, x), read(t, y)
	if one.T == "error" {
		x, y = y, x
		one, two = two, one
	}
	if one.T != "welcome" || two.Code != "TICKET_INVALID" {
		t.Fatal("ticket replay")
	}
	expectError(t, y, "", 4401)
	expect(t, x, "snapshot")
	fresh := a.join(t, m.Ticket(first, "test", 0))
	s := welcome(t, fresh, first, 0)
	if s.Records[0].PID == one.PID {
		t.Fatal("pid reused")
	}
	expectError(t, x, "", 4410)
	send(t, fresh, websocket.MessageBinary, []byte{1})
	expectError(t, fresh, "BAD_REQUEST", 1002)
	until(t, func() bool { return len(a.r.View().Leases) == 0 })
}
func TestT03LastSeat(t *testing.T) {
	m := testkit.Start(t, first)
	m.Lines[first].Limit = 2
	n := startNode(t, m, first, 32)
	n.ready(t)
	welcome(t, n.join(t, m.Ticket(first, "a", 0)), first, 0)
	x, y := n.join(t, m.Ticket(first, "b", 0)), n.join(t, m.Ticket(first, "c", 0))
	a, b := read(t, x), read(t, y)
	if a.T == "error" {
		a, b = b, a
		y = x
	}
	if a.T != "welcome" || b.Code != "FULL" {
		t.Fatal("seat race")
	}
	expectError(t, y, "", 4503)
	n.probe(t, "/readyz", 200)
	if len(n.r.View().Leases) != 2 {
		t.Fatal("limit")
	}
}
func TestT05T07HealthRestart(t *testing.T) {
	m := testkit.Start(t, first)
	m.Fail["world"] = "UNAVAILABLE"
	n := startNode(t, m, first, 32)
	until(t, func() bool { return m.Count("world") > 0 })
	n.probe(t, "/healthz", 200)
	n.probe(t, "/readyz", 503)
	n.dial(t, origin, wire.Protocol, 503)
	m.Lock()
	delete(m.Fail, "world")
	m.Unlock()
	n.ready(t)
	old := n.r.View().Boot
	c := n.join(t, m.Ticket(first, "a", 0))
	welcome(t, c, first, 0)
	other := startNode(t, m, first, 32)
	until(t, func() bool { return m.Count("heartbeat") >= 2 })
	other.probe(t, "/readyz", 503)
	other.stop()
	m.Restart()
	n.r.Invalidate()
	n.probe(t, "/readyz", 503)
	if waitMessage(t, c, "error").Code != "AUTH_REQUIRED" {
		t.Fatal("revocation")
	}
	expectError(t, c, "", 4401)
	n.r.Drain()
	n.probe(t, "/readyz", 503)
	n.stop()
	m.Restart()
	next := startNode(t, m, first, 32)
	next.ready(t)
	if next.r.View().Boot == old {
		t.Fatal("boot reuse")
	}
	welcome(t, next.join(t, m.Ticket(first, "a", 0)), first, 0)
}
func TestConsumeTimeoutNoRetry(t *testing.T) {
	m := testkit.Start(t, first)
	m.Delay["consume"] = 3 * time.Second
	n := startNode(t, m, first, 32)
	n.ready(t)
	expectError(t, n.join(t, m.Ticket(first, "a", 0)), "UNAVAILABLE", 4503)
	if m.Count("consume") != 1 || len(n.r.View().Leases) != 0 {
		t.Fatal("retry or ghost")
	}
}
func TestSprintBurst(t *testing.T) {
	m := testkit.Start(t, first)
	n := startNode(t, m, first, 2)
	n.ready(t)
	c := n.join(t, m.Ticket(first, "runner", 0))
	p := welcome(t, c, first, 0).Records[0].Pose
	p.Motion = wire.Run
	// More than a full burst, then a regular update on the same connection.
	for seq := uint16(1); seq <= 41; seq++ {
		p.X += 96
		b, err := (wire.Move{Seq: seq, Rev: 1, Pose: p}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		send(t, c, websocket.MessageBinary, b)
		if seq < 40 {
			continue
		}
		for {
			s := expect(t, c, "snapshot").Snapshot
			if s.Ack == seq {
				if len(s.Records) != 1 || s.Records[0].Pose != p || s.Records[0].Rev != 1 {
					t.Fatal("sprint position changed")
				}
				break
			}
		}
	}
}

func TestT06PausedAndControl(t *testing.T) {
	m := testkit.Start(t, first)
	n := startNode(t, m, first, 32)
	n.ready(t)
	slow := n.join(t, m.Ticket(first, "slow", 8))
	welcome(t, slow, first, 0)
	c := n.join(t, m.Ticket(first, "fast", 8))
	s := welcome(t, c, first, 1)
	initial := s.Records[1].Pose
	for i := 1; i <= 7; i++ {
		p := initial
		p.Yaw += uint16(i)
		b, _ := (wire.Move{Seq: uint16(i), Rev: 1, Pose: p}).Encode()
		send(t, c, websocket.MessageBinary, b)
		for {
			s = expect(t, c, "snapshot").Snapshot
			if s.Ack == uint16(i) {
				break
			}
		}
	}
	if s.Gate != 255 {
		t.Fatal("gate")
	}
	send(t, c, websocket.MessageText, []byte(`{"t":"warp","id":99}`))
	if waitMessage(t, c, "error").Code != "BAD_REQUEST" {
		t.Fatal("bad spot")
	}
	send(t, c, websocket.MessageText, []byte(`{"t":"warp","id":3}`))
	if waitMessage(t, c, "error").Code != "RATE_LIMIT" {
		t.Fatal("warp rate")
	}
	slow.CloseNow()
	waitMessage(t, c, "remove")
	until(t, func() bool { return len(n.r.View().Leases) == 1 })
}
