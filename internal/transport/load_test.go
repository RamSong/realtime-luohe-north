package transport

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
	"github.com/coder/websocket"
)

// This test cannot be pointed at an external target. Both servers are
// allocated by httptest and all tickets and credentials are ephemeral.
func TestLoopbackLoad(t *testing.T) {
	if os.Getenv("CAMPUS_LOAD") != "1" {
		t.Skip("set CAMPUS_LOAD=1 for 64-client loopback test")
	}
	const count, steps = 64, 160
	core := testkit.Start(t, first)
	node := startNode(t, core, first, count)
	node.ready(t)
	ctx, cancel := context.WithCancel(t.Context())
	var clients []*websocket.Conn
	var wg sync.WaitGroup
	var finished, failures atomic.Int32
	defer func() {
		cancel()
		for _, c := range clients {
			c.CloseNow()
		}
		wg.Wait()
	}()
	var pose wire.Pose
	for i := range count {
		c := node.join(t, core.Ticket(first, fmt.Sprintf("bot%d", i), 0))
		clients = append(clients, c)
		pose = welcome(t, c, first, i).Records[i].Pose
		wg.Go(func() {
			for {
				typ, b, e := c.Read(ctx)
				if e != nil {
					if ctx.Err() == nil {
						failures.Add(1)
					}
					return
				}
				if typ == websocket.MessageBinary {
					snap, e := wire.DecodeSnapshot(b)
					if e != nil {
						failures.Add(1)
						return
					}
					if snap.Ack == steps {
						finished.Add(1)
						return
					}
				}
			}
		})
	}
	begin := time.Now()
	startBytes := node.r.Stats.Bytes.Load()
	tick := time.NewTicker(time.Second / 10)
	defer tick.Stop()
	for i := 1; i <= steps; i++ {
		<-tick.C
		pose.Yaw += 30
		b, e := (wire.Move{Seq: uint16(i), Rev: 1, Pose: pose}).Encode()
		if e != nil {
			t.Fatal(e)
		}
		for _, c := range clients {
			send(t, c, websocket.MessageBinary, b)
		}
	}
	until(t, func() bool { return finished.Load() == count || failures.Load() > 0 })
	elapsed := time.Since(begin)
	w, h, c := core.Count("world"), core.Count("heartbeat"), core.Count("consume")
	t.Logf("clients=%d moves=%d elapsed=%s payload=%.0f B/s world=%d heartbeat=%d consume=%d finalAck=%d corrections=%d dropped=%d", count, count*steps, elapsed, float64(node.r.Stats.Bytes.Load()-startBytes)/elapsed.Seconds(), w, h, c, finished.Load(), node.r.Stats.Corrections.Load(), node.r.Stats.Dropped.Load())
	if failures.Load() != 0 || w != 1 || c != count || h > 4 || node.r.Stats.Corrections.Load() != 0 || node.r.Stats.Rejected.Load() != 0 {
		t.Fatal("unexpected live result")
	}
}
