package room

import (
	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"testing"
	"time"
)

func TestVisitorProjection(t *testing.T) {
	s := simulation(t, 1)
	p := s.add(0)
	s.step()
	pop(t, p, "welcome")
	view := s.r.View()
	v := core.Visitor{Subject: testkit.Random(16), Grant: 1, Name: "校友乙", Pose: view.Poses[0]}
	send := func() { s.r.incoming.Store(&exchange{view.Boot, view.MapID, s.now, []core.Visitor{v}}); s.step() }
	send()
	a := pop(t, p, "add")
	if len(a.Records) != 1 || a.Records[0].PID == s.r.players[0].PID || len(s.r.View().Leases) != 1 || len(s.r.View().Poses) != 1 {
		t.Fatal("visitor identity or echo")
	}
	v.Pose[0]++
	send()
	b := pop(t, p)
	if len(b.Records) != 1 || b.Records[0].PID != a.Records[0].PID || b.Records[0].X != v.Pose[0] {
		t.Fatal("projection update")
	}
	v.Grant++
	send()
	pop(t, p, "remove", "add")
	s.now = s.now.Add(2 * time.Second)
	s.step()
	pop(t, p, "remove")
	v.Subject = s.r.players[0].auth.Subject
	send()
	pop(t, p)
	if len(s.r.players[0].visible) != 0 {
		t.Fatal("self projection")
	}
}
