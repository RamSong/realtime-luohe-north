//go:build linux

package room

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func crowd(t testing.TB, n int, spread bool) *sim {
	s := simulation(t, 64)
	for i := range n {
		if len(s.r.Join) == cap(s.r.Join) {
			s.step()
		}
		spot := 0
		if spread {
			spot = i % 10
		}
		s.add(spot)
	}
	s.step()
	if len(s.r.players) != n {
		t.Fatal("incomplete crowd")
	}
	for _, p := range s.r.players {
		p.peer.Pop()
	}
	s.r.Stats.Dropped.Store(0)
	return s
}
func rotate(s *sim) {
	for _, p := range s.r.players {
		pose := p.Pose
		pose.Yaw += 25
		if !p.peer.Move(wire.Move{Seq: p.ack + 1, Rev: p.Rev, Pose: pose}) {
			panic("bad movement")
		}
	}
}
func BenchmarkTick(b *testing.B) {
	for _, n := range []int{2, 10, 32, 64} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := crowd(b, n, false)
			for b.Loop() {
				if s.r.tick%100 == 0 {
					s.renew()
				}
				rotate(s)
				s.step()
				for _, p := range s.r.players {
					p.peer.Pop()
				}
			}
		})
	}
}
func usage() (float64, int64) {
	var u syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &u)
	return float64(u.Utime.Nano()+u.Stime.Nano()) / 1e6, u.Maxrss
}

// Report 60 simulated seconds per case. Input, room and mailbox costs count
// toward CPU. Tick percentiles measure just the authoritative Step call.
func TestCapacity(t *testing.T) {
	if os.Getenv("CAMPUS_LOAD") != "1" {
		t.Skip("set CAMPUS_LOAD=1 for capacity report")
	}
	const ticks = 600
	for _, n := range []int{2, 10, 32, 64} {
		for _, mode := range []string{"spread", "crowd", "idle", "churn", "slow", "outage"} {
			s := crowd(t, n, mode == "spread")
			var samples [ticks]int64
			var bytes, online int64
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			startCPU, _ := usage()
			start := time.Now()
			for i := range ticks {
				if i%100 == 0 {
					s.renew()
				}
				if mode != "idle" {
					rotate(s)
				}
				if mode == "churn" && i%3 == 0 {
					s.r.players[0].peer.Stop(1000, "")
					s.add(0)
				}
				if mode == "outage" && i%100 == 10 {
					for _, p := range s.r.players[:n/2] {
						p.peer.Stop(1000, "")
					}
				}
				if mode == "outage" && i%100 >= 30 && len(s.r.players) < n {
					for range min(16, n-len(s.r.players)) {
						s.add(0)
					}
				}
				tick := time.Now()
				s.step()
				samples[i] = time.Since(tick).Nanoseconds()
				online += int64(len(s.r.players))
				for j, p := range s.r.players {
					if mode == "slow" && j == 0 && i%10 != 9 {
						continue
					}
					b := p.peer.Pop()
					bytes += int64(len(b.Data))
					for _, msg := range b.Text {
						bytes += int64(len(msg))
					}
				}
			}
			ms := float64(time.Since(start)) / 1e6
			endCPU, rss := usage()
			runtime.ReadMemStats(&after)
			slices.Sort(samples[:])
			q := func(p int) float64 { return float64(samples[ticks*p/100-1]) / 1e6 }
			stats := &s.r.Stats
			t.Logf("|%d|%s|%.1f|%.2f|%.2f|%d|%d|%d|%d|%d|%.4f|%.4f|%.4f|%d|%d|%d|", n, mode, float64(online)/ticks, ms, endCPU-startCPU, rss, after.HeapAlloc/1024, runtime.NumGoroutine(), after.NumGC-before.NumGC, bytes*wire.Hz/ticks, q(50), q(95), q(99), stats.Rejected.Load(), stats.Corrections.Load(), stats.Dropped.Load())
			if len(s.r.players) != n || stats.Corrections.Load() != 0 || stats.Rejected.Load() != 0 || (mode == "slow") != (stats.Dropped.Load() > 0) {
				t.Fatal("unexpected capacity outcome")
			}
		}
	}
}
