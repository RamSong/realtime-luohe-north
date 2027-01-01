package wire_test

import (
	"bytes"
	"encoding/hex"
	"math"
	"testing"

	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func TestRejectFrames(t *testing.T) {
	f := testkit.Sample(t)
	m, _ := hex.DecodeString(f.Frames[0])
	s, _ := hex.DecodeString(f.Frames[1])
	change := func(b []byte, i int, v byte) []byte { c := bytes.Clone(b); c[i] = v; return c }
	for i, b := range [][]byte{m[:14], append(bytes.Clone(m), 0), change(m, 0, 2), change(m, 14, 6), change(m, 13, 128), change(m, 3, 0)} {
		if _, e := wire.DecodeMove(b); e == nil {
			t.Fatal("move", i)
		}
	}
	for i, b := range [][]byte{s[:23], append(bytes.Clone(s), 0), change(s, 0, 3), change(s, 8, 65), append(change(s, 8, 2), s[9:]...), change(s, 23, 4), change(s, 21, 128), change(s, 22, 6), change(s, 9, 0)} {
		if r, e := wire.DecodeSnapshot(b); e == nil || len(r.Records) != 0 {
			t.Fatal("snapshot", i)
		}
	}
	for _, v := range []float64{math.Inf(1), math.NaN(), 249.01, -151.01} {
		if _, e := wire.Quantize(v, 0, 0, 0, 0, 0, f.World.Bounds); e == nil {
			t.Fatal("bounds")
		}
	}
	p, e := wire.Quantize(-.005, .005, -.005, math.Pi, 2, 0, f.World.Bounds)
	a, b := p.Angles()
	if e != nil || p.X != -1 || p.Y != 1 || p.Z != -1 || a != -math.Pi || b != 1.43 {
		t.Fatal(p)
	}
	if wire.NextRev(65535) != 1 || wire.Newer(0, 1) || wire.Newer(32768, 0) || !wire.Newer(0, 65535) || !wire.NewerTick(0, math.MaxUint32) || wire.NewerTick(0, 0) {
		t.Fatal("serial arithmetic")
	}
}
func TestStrict(t *testing.T) {
	for _, b := range []string{`{"t":"warp","ID":1}`, `{"t":"warp","id":1,"x":0}`, `{"t":"warp","id":1,"\u0069d":2}`, `{"t":"warp","id":null}`, `{"t":"warp","id":1} {}`, `{"t":"warp"}`, `{"t":"warp","id":"1"}`, `{"t":"resync","id":1}`, `{"t":"warp","id":1.5}`} {
		if _, e := wire.DecodeControl([]byte(b)); e == nil {
			t.Fatal(b)
		}
	}
}
func FuzzDecode(f *testing.F) {
	for _, v := range testkit.Sample(f).Frames {
		b, _ := hex.DecodeString(v)
		f.Add(b)
	}
	f.Add([]byte(`{"t":"resync"}`))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		if m, e := wire.DecodeMove(b); e == nil {
			out, e := m.Encode()
			if e != nil || !bytes.Equal(b, out) {
				t.Fatal("move")
			}
		}
		if s, e := wire.DecodeSnapshot(b); e == nil {
			out, e := s.Encode()
			if e != nil || !bytes.Equal(b, out) {
				t.Fatal("snapshot")
			}
		}
		if len(b) <= 512 {
			wire.DecodeControl(b)
			var j wire.Join
			wire.Strict(b, &j)
		}
	})
}
func BenchmarkDecodeMove(b *testing.B) {
	data, _ := hex.DecodeString(testkit.Sample(b).Frames[0])
	for b.Loop() {
		wire.DecodeMove(data)
	}
}
func BenchmarkFull64(b *testing.B) {
	s := wire.Snapshot{Type: wire.Full, Records: make([]wire.Record, 64)}
	for i := range s.Records {
		s.Records[i].PID = uint16(i + 1)
		s.Records[i].Rev = 1
	}
	for b.Loop() {
		s.Encode()
	}
}
