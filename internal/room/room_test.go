package room

import (
	"bytes"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type sim struct {
	r   *Room
	now time.Time
	u   Renewal
}

func simulation(t testing.TB, n int) *sim {
	f := testkit.Sample(t)
	s := &sim{r: New("north-01", n), now: time.Unix(1700000000, 0)}
	s.u = Renewal{Map: core.Map{V: 1, ID: f.ID, World: f.World}, Request: core.Beat{Boot: core.BootID(), MapID: f.ID, Max: n}, Result: core.Result{V: 1, Limit: n, TTL: 30000}}
	s.renew()
	s.step()
	return s
}
func (s *sim) renew() { u := s.u; u.Sent = s.now; u.Request.Leases = s.r.View().Leases; s.r.Renew <- u }
func (s *sim) step()  { s.now = s.now.Add(time.Second / wire.Hz); s.r.Step(s.now) }
func (s *sim) admission(id int) Admission {
	return Admission{Peer: NewPeer(), MapID: s.u.Map.ID, Boot: s.u.Request.Boot, Sent: s.now, Grant: core.Grant{V: 1, Subject: testkit.Random(16), Lease: testkit.Random(16), Grant: 1, Name: "校友", Spawn: id, TTL: 30000}}
}
func (s *sim) add(id int) *Peer { a := s.admission(id); s.r.Join <- a; return a.Peer }
func pop(t testing.TB, p *Peer, controls ...string) wire.Snapshot {
	t.Helper()
	b := p.Pop()
	if len(b.Text) != len(controls) {
		t.Fatalf("got %d controls, expected %v", len(b.Text), controls)
	}
	for i, v := range controls {
		if !bytes.Contains(b.Text[i], []byte(`"t":"`+v+`"`)) {
			t.Fatalf("missing %s", v)
		}
	}
	if b.Data == nil {
		return wire.Snapshot{}
	}
	snap, e := wire.DecodeSnapshot(b.Data)
	if e != nil {
		t.Fatal(e)
	}
	return snap
}
func closed(t *testing.T, p *Peer, status int) {
	t.Helper()
	select {
	case e := <-p.End:
		if e.Status != status {
			t.Fatalf("expected close %d got %d", status, e.Status)
		}
	default:
		t.Fatal("still open")
	}
}
func TestAdmissionOrderAndExpiry(t *testing.T) {
	s := simulation(t, 3)
	later, earlier := s.admission(0), s.admission(0)
	later.Grant.Subject = earlier.Grant.Subject
	later.Grant.Grant = 2
	s.r.Join <- later
	s.r.Join <- earlier
	gone := s.add(0)
	gone.Stop(1000, "")
	s.step()
	closed(t, earlier.Peer, 4410)
	pop(t, later.Peer, "welcome")
	if len(s.r.players) != 1 {
		t.Fatal("ghost")
	}
	s.r.pid = 65535
	p := s.add(0)
	s.renew()
	s.step()
	if s.r.players[1].PID != 2 {
		t.Fatal("pid wrap")
	}
	pop(t, p, "welcome", "add")
	pop(t, later.Peer, "add")
	s.u.Result.Limit = 1
	s.renew()
	s.step()
	overflow := s.add(0)
	s.step()
	closed(t, overflow, 4503)
	if len(s.r.players) != 2 {
		t.Fatal("capacity change evicted players")
	}
	s.u.Result.Revoke = []string{later.Grant.Lease}
	s.renew()
	s.step()
	closed(t, later.Peer, 4401)
	pop(t, p, "remove")
	v := s.r.View()
	if !v.Ready(v.Last.Add(core.Stale-time.Nanosecond)) || v.Ready(v.Last.Add(core.Stale)) {
		t.Fatal("stale threshold")
	}
	s.r.Step(v.Last.Add(25 * time.Second))
	if p.Dead() {
		t.Fatal("early close")
	}
	s.r.Step(v.Last.Add(30 * time.Second))
	closed(t, p, 4401)
}
func TestRenewalOnlySentLeases(t *testing.T) {
	s := simulation(t, 4)
	first := s.add(0)
	s.step()
	s.now = s.now.Add(3 * time.Second)
	s.renew()
	second := s.add(0)
	s.step()
	s.now = s.now.Add(5 * time.Second)
	u := s.u
	u.Sent = s.now
	u.Request.Leases = []string{s.r.players[0].auth.Lease}
	s.r.Renew <- u
	s.step()
	s.r.Step(u.Sent.Add(26 * time.Second))
	closed(t, second, 4401)
	if first.Dead() {
		t.Fatal("first lease was not renewed")
	}
}
func TestMotionAndWrap(t *testing.T) {
	s := simulation(t, 4)
	a := s.add(0)
	s.step()
	w := pop(t, a, "welcome")
	p := w.Records[0].Pose
	p.Motion = wire.Walk
	p.X += 15
	a.Move(wire.Move{Seq: 1, Rev: 1, Pose: p})
	p.X += 10
	a.Move(wire.Move{Seq: 2, Rev: 1, Pose: p})
	a.Move(wire.Move{Seq: 1, Rev: 1})
	s.step()
	w = pop(t, a)
	if w.Ack != 2 || w.Records[0].Pose != p {
		t.Fatal("latest")
	}
	for range 5 {
		s.step()
	}
	if pop(t, a).Records[0].Motion != wire.Idle {
		t.Fatal("idle")
	}
	p.X = 24901
	a.Move(wire.Move{Seq: 3, Rev: 1, Pose: p})
	s.step()
	w = pop(t, a, "error", "reset")
	if w.Ack != 2 || w.Type != wire.Full || w.Records[0].Rev != 2 || w.Records[0].X != -1055 {
		t.Fatal("correction")
	}
	a.Control(wire.Control{T: "warp", ID: 4})
	s.step()
	w = pop(t, a, "reset")
	p = w.Records[0].Pose
	a.Move(wire.Move{Seq: 4, Rev: 2})
	s.step()
	pop(t, a)
	if s.r.players[0].Pose != p || p.Y != 1206 {
		t.Fatal("old rev")
	}
	s.r.players[0].ack = 65535
	a.seq = 65535
	for _, seq := range []uint16{0, 1} {
		a.Move(wire.Move{Seq: seq, Rev: 3, Pose: p})
		s.step()
		if pop(t, a).Ack != seq {
			t.Fatal("wrap")
		}
	}
	p.Motion = wire.Fly
	a.Move(wire.Move{Seq: 2, Rev: 3, Pose: p})
	s.step()
	pop(t, a, "error", "reset")
}
func TestBudget(t *testing.T) {
	s := simulation(t, 2)
	s.add(0)
	s.step()
	p := s.r.players[0]
	w := s.r.world.World
	to := p.Pose
	to.Motion = wire.Run
	to.X += 295
	if p.validate(w, to, s.now.Add(time.Hour)) {
		t.Fatal("banked speed")
	}
	to.X = p.X + 98
	if !p.validate(w, to, s.now.Add(100*time.Millisecond)) {
		t.Fatal("legal run")
	}
	p.Pose = to
	p.accepted = s.now.Add(100 * time.Millisecond)
	to.X += 98
	if p.validate(w, to, s.now.Add(200*time.Millisecond)) {
		t.Fatal("repeated slack")
	}
	to = p.Pose
	to.Motion = wire.Jump
	to.Y += 40
	if !p.validate(w, to, s.now.Add(200*time.Millisecond)) {
		t.Fatal("jump")
	}
	p.Pose = to
	to.Y += 55
	if p.validate(w, to, s.now.Add(400*time.Millisecond)) {
		t.Fatal("unbounded jump")
	}
	to.Motion = wire.Fall
	to.Y -= 80
	if !p.validate(w, to, s.now.Add(400*time.Millisecond)) {
		t.Fatal("fall")
	}
}
func TestLayersGateAndHysteresis(t *testing.T) {
	a := wire.Record{Pose: wire.Pose{X: 7336, Y: 60, Z: -3255}}
	b := a
	b.Y = 1206
	b.Layer = Layer(b.Pose)
	if Layer(a.Pose) != 0 || b.Layer != 3 || nearby(a, b, true) {
		t.Fatal("floor")
	}
	b.Y = 190
	b.Layer = Layer(b.Pose)
	if b.Layer != 255 || !nearby(a, b, false) {
		t.Fatal("stairs")
	}
	b.Y = 300
	if nearby(a, b, true) {
		t.Fatal("high flight")
	}
	b.Motion = wire.Fly
	b.Y = 60
	if Layer(b.Pose) != 255 {
		t.Fatal("flight")
	}
	a = wire.Record{Layer: 254}
	b = wire.Record{Layer: 254, Pose: wire.Pose{X: 6300}}
	if nearby(a, b, false) || !nearby(a, b, true) {
		t.Fatal("hysteresis")
	}
	b.X = 6801
	if nearby(a, b, true) {
		t.Fatal("exit")
	}
	s := simulation(t, 3)
	p, q := s.add(0), s.add(8)
	s.step()
	if pop(t, p, "welcome", "add").Gate != 46 || pop(t, q, "welcome", "add").Gate != 46 {
		t.Fatal("gate speed")
	}
	for range 5 {
		s.step()
	}
	if pop(t, p).Gate != 255 {
		t.Fatal("gate open")
	}
	q.Stop(1000, "")
	s.step()
	if pop(t, p, "remove").Gate != 209 {
		t.Fatal("gate close")
	}
}
func TestRemovedPlayerCannotReappearInQueuedPosition(t *testing.T) {
	s := simulation(t, 2)
	a, b := s.add(0), s.add(0)
	s.step()
	b.Stop(1000, "")
	s.step()
	got := pop(t, a, "welcome", "add", "remove")
	if got.Type != wire.Full || len(got.Records) != 1 || got.Records[0].PID != 1 {
		t.Fatal("stale queued position after remove")
	}
}

func TestBackpressure(t *testing.T) {
	s := simulation(t, 3)
	slow, fast := s.add(0), s.add(0)
	s.step()
	pop(t, fast, "welcome", "add")
	p := s.r.players[1].Pose
	for seq := 1; seq <= 30; seq++ {
		p.Yaw++
		fast.Move(wire.Move{Seq: uint16(seq), Rev: 1, Pose: p})
		s.step()
		if pop(t, fast).Ack != uint16(seq) {
			t.Fatal("blocked")
		}
	}
	got := pop(t, slow, "welcome", "add")
	if got.Type != wire.Full || len(got.Records) != 2 || got.Records[1].Pose != p || s.r.Stats.Dropped.Load() != 30 {
		t.Fatal("incomplete replacement")
	}
	for range 257 {
		slow.Control(wire.Control{T: "resync"})
		s.step()
		fast.Pop()
	}
	closed(t, slow, 4429)
}
