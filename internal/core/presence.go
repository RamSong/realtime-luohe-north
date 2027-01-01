package core

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

// Position uses signed world centimeters, without the MOVE z-offset.
type Position [7]int

func PositionOf(r wire.Record) Position {
	return Position{r.X, r.Y, r.Z, int(r.Yaw), int(r.Pitch), int(r.Motion), int(r.Rev)}
}
func (p Position) Record() wire.Record {
	return wire.Record{Rev: uint16(p[6]), Pose: wire.Pose{X: p[0], Y: p[1], Z: p[2], Yaw: uint16(p[3]), Pitch: int8(p[4]), Motion: uint8(p[5])}}
}

type Presence struct {
	V      int        `json:"v"`
	Boot   string     `json:"bootId"`
	MapID  string     `json:"mapId"`
	Leases []string   `json:"leases"`
	Poses  []Position `json:"poses"`
}
type Visitor struct {
	Subject string   `json:"subject"`
	Grant   int64    `json:"grant"`
	Name    string   `json:"name"`
	Pose    Position `json:"pose"`
}
type Nearby struct {
	V      int       `json:"v"`
	People []Visitor `json:"people"`
}

func (c *Client) Exchange(ctx context.Context, b Presence) (Nearby, string) {
	var n Nearby
	if code := c.call(ctx, "presence", b, &n); code != "" {
		return Nearby{}, code
	}
	if n.V != 1 {
		return Nearby{}, "VERSION"
	}
	seen := map[string]bool{}
	for _, v := range n.People {
		r := v.Pose.Record()
		if !wire.Token(v.Subject, 16) || seen[v.Subject] || v.Grant < 1 || v.Name == "" || utf8.RuneCountInString(v.Name) > 32 || strings.IndexFunc(v.Name, unicode.IsControl) >= 0 || !r.Pose.Valid() || r.Rev == 0 || PositionOf(r) != v.Pose {
			return Nearby{}, "VERSION"
		}
		seen[v.Subject] = true
	}
	return n, ""
}
