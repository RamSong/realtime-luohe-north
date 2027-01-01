package wire_test

import (
	"bytes"
	"encoding/hex"
	"math"
	"reflect"
	"testing"

	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func TestVectors(t *testing.T) {
	f := testkit.Sample(t)
	p := wire.Pose{X: 7336, Y: 1206, Z: -3255, Yaw: 49152, Pitch: -16, Motion: wire.Walk}
	poses := map[int]wire.Pose{0: p, 2: {X: -1080, Y: 5, Z: 3945, Yaw: 61773, Pitch: 9}, 3: {X: -15100, Y: 6500, Z: -41500, Motion: 5}, 4: {X: 24900, Z: 3980}}
	for i, h := range f.Frames {
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		if want, ok := poses[i]; ok {
			m, e := wire.DecodeMove(b)
			if e != nil || m.Seq != 184 || m.Rev != 2 || m.Pose != want {
				t.Fatal(i, m, e)
			}
			got, e := m.Encode()
			if e != nil || !bytes.Equal(got, b) {
				t.Fatal(i)
			}
		} else {
			want := wire.Snapshot{Type: wire.Full, Tick: 9150, Ack: 184, Gate: 255, Records: []wire.Record{{PID: 27, Rev: 2, Pose: p, Layer: 3}}}
			if i == 5 {
				want = wire.Snapshot{Type: wire.Delta, Tick: 9151, Ack: 184, Gate: 128, Records: []wire.Record{}}
			}
			s, e := wire.DecodeSnapshot(b)
			if e != nil || !reflect.DeepEqual(s, want) {
				t.Fatal(i, s, e)
			}
			got, e := s.Encode()
			if e != nil || !bytes.Equal(got, b) {
				t.Fatal(i)
			}
		}
	}
	q, e := wire.Quantize(73.36, 12.06, -32.55, -math.Pi/2, -.25, 1, f.World.Bounds)
	if e != nil || q != p {
		t.Fatal(q, e)
	}
}
