// Package wire defines the application messages of campus.rt.v1.
package wire

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	Protocol   = "campus.rt.v1"
	Hz         = 10
	MaxPlayers = 64
	MoveSize   = 15
	Header     = 9
	RecordSize = 15
	MaxFrame   = Header + MaxPlayers*RecordSize
	Delta      = 0x81
	Full       = 0x82
	zOffset    = 20000
)
const (
	Idle uint8 = iota
	Walk
	Run
	Jump
	Fall
	Fly
)

var le = binary.LittleEndian
var ErrFrame = errors.New("invalid frame")

type Pose struct {
	X, Y, Z int // unshifted centimeters
	Yaw     uint16
	Pitch   int8
	Motion  uint8
}
type Move struct {
	Seq, Rev uint16
	Pose
}
type Record struct {
	PID, Rev uint16
	Pose
	Layer uint8
}
type Snapshot struct {
	Type    byte
	Tick    uint32
	Ack     uint16
	Gate    byte
	Records []Record
}

func Newer(seq, last uint16) bool   { d := seq - last; return d > 0 && d < 32768 }
func NewerTick(t, last uint32) bool { d := t - last; return d > 0 && d < 1<<31 }
func NextRev(r uint16) uint16 {
	if r == 65535 {
		return 1
	}
	return r + 1
}
func (p Pose) Valid() bool {
	return p.X >= -32768 && p.X <= 32767 && p.Y >= -32768 && p.Y <= 32767 && p.Z >= -32768-zOffset && p.Z <= 32767-zOffset && p.Motion <= Fly && p.Pitch >= -88 && p.Pitch <= 92
}
func Quantize(x, y, z, yaw, pitch float64, motion uint8, bounds [6]int) (Pose, error) {
	for i, v := range [...]float64{x, y, z, yaw, pitch} {
		if math.IsNaN(v) || math.IsInf(v, 0) || (i < 3 && (v < float64(bounds[2*i])/100 || v > float64(bounds[2*i+1])/100)) {
			return Pose{}, ErrFrame
		}
	}
	yaw = math.Mod(yaw, 2*math.Pi)
	if yaw >= math.Pi {
		yaw -= 2 * math.Pi
	} else if yaw < -math.Pi {
		yaw += 2 * math.Pi
	}
	p := Pose{int(math.Round(x * 100)), int(math.Round(y * 100)), int(math.Round(z * 100)), uint16(int(math.Round(yaw * 65536 / (2 * math.Pi)))), int8(math.Round(min(1.43, max(-1.38, pitch)) * 64)), motion}
	if !p.Valid() {
		return Pose{}, ErrFrame
	}
	return p, nil
}
func (p Pose) Angles() (float64, float64) {
	return float64(int16(p.Yaw)) * 2 * math.Pi / 65536, min(1.43, max(-1.38, float64(p.Pitch)/64))
}
func putPose(b []byte, p Pose) {
	le.PutUint16(b, uint16(p.X))
	le.PutUint16(b[2:], uint16(p.Y))
	le.PutUint16(b[4:], uint16(p.Z+zOffset))
	le.PutUint16(b[6:], p.Yaw)
	b[8] = byte(p.Pitch)
	b[9] = p.Motion
}
func pose(b []byte) Pose {
	return Pose{int(int16(le.Uint16(b))), int(int16(le.Uint16(b[2:]))), int(int16(le.Uint16(b[4:]))) - zOffset, le.Uint16(b[6:]), int8(b[8]), b[9]}
}
func (m Move) Encode() ([]byte, error) {
	if m.Rev == 0 || !m.Pose.Valid() {
		return nil, ErrFrame
	}
	b := make([]byte, MoveSize)
	b[0] = 1
	le.PutUint16(b[1:], m.Seq)
	le.PutUint16(b[3:], m.Rev)
	putPose(b[5:], m.Pose)
	return b, nil
}
func DecodeMove(b []byte) (Move, error) {
	if len(b) != MoveSize || b[0] != 1 {
		return Move{}, ErrFrame
	}
	m := Move{le.Uint16(b[1:]), le.Uint16(b[3:]), pose(b[5:])}
	if m.Rev == 0 || !m.Pose.Valid() {
		return Move{}, ErrFrame
	}
	return m, nil
}
func (s Snapshot) valid() bool {
	if (s.Type != Delta && s.Type != Full) || len(s.Records) > MaxPlayers {
		return false
	}
	var seen [1024]uint64
	for _, r := range s.Records {
		bit := uint64(1) << (r.PID % 64)
		slot := r.PID / 64
		if r.PID == 0 || r.Rev == 0 || !r.Pose.Valid() || r.Layer > 3 && r.Layer < 254 || seen[slot]&bit != 0 {
			return false
		}
		seen[slot] |= bit
	}
	return true
}
func (s Snapshot) Encode() ([]byte, error) {
	if !s.valid() {
		return nil, ErrFrame
	}
	b := make([]byte, Header+len(s.Records)*RecordSize)
	b[0] = s.Type
	le.PutUint32(b[1:], s.Tick)
	le.PutUint16(b[5:], s.Ack)
	b[7] = s.Gate
	b[8] = byte(len(s.Records))
	for i, r := range s.Records {
		dst := b[Header+i*RecordSize:]
		le.PutUint16(dst, r.PID)
		le.PutUint16(dst[2:], r.Rev)
		putPose(dst[4:], r.Pose)
		dst[14] = r.Layer
	}
	return b, nil
}
func DecodeSnapshot(b []byte) (Snapshot, error) {
	if len(b) < Header || b[8] > MaxPlayers || len(b) != Header+int(b[8])*RecordSize {
		return Snapshot{}, ErrFrame
	}
	s := Snapshot{b[0], le.Uint32(b[1:]), le.Uint16(b[5:]), b[7], make([]Record, int(b[8]))}
	for i := range s.Records {
		src := b[Header+i*RecordSize:]
		s.Records[i] = Record{le.Uint16(src), le.Uint16(src[2:]), pose(src[4:]), src[14]}
	}
	if !s.valid() {
		return Snapshot{}, ErrFrame
	}
	return s, nil
}
