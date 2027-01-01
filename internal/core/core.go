// Package core implements the authenticated control plane. All HTTP failures
// are reduced to protocol codes before crossing into the data plane.
package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

const (
	Prefix            = "/internal/rt/v1/"
	MaxBody           = 16 << 10
	Timeout           = 2 * time.Second
	HeartbeatInterval = 10 * time.Second
	Stale             = 20 * time.Second
	TTL               = 30 * time.Second
)

var Codes = map[string]int{
	"BAD_REQUEST": 400, "AUTH_REQUIRED": 401, "NODE_AUTH": 401, "TICKET_INVALID": 401,
	"DENIED": 403, "UNKNOWN_SERVER": 404, "MAP_MISMATCH": 409, "INSTANCE_BUSY": 409,
	"FULL": 409, "DRAINING": 409, "VERSION": 409, "TOO_LARGE": 413, "RATE_LIMIT": 429, "UNAVAILABLE": 503,
}

func BootID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type World struct {
	ID     string   `json:"worldId"`
	Assets string   `json:"assetSetSha256"`
	Rules  int      `json:"rules"`
	Bounds [6]int   `json:"boundsCm"`
	Spots  [][6]int `json:"spots"`
}
type Map struct {
	V     int    `json:"v"`
	ID    string `json:"mapId"`
	World World  `json:"world"`
}

func (w World) Contains(p wire.Pose) bool {
	b := w.Bounds
	return p.X >= b[0] && p.X <= b[1] && p.Y >= b[2] && p.Y <= b[3] && p.Z >= b[4] && p.Z <= b[5]
}
func (w World) Spot(id int) (wire.Pose, bool) {
	for _, s := range w.Spots {
		if s[0] == id {
			return wire.Pose{X: s[1], Y: s[2], Z: s[3], Yaw: uint16(s[4]), Pitch: int8(s[5])}, true
		}
	}
	return wire.Pose{}, false
}
func (m Map) Valid() bool {
	w := m.World
	b := w.Bounds
	if m.V != 1 || !wire.MapPattern.MatchString(m.ID) || w.ID != "luohe-north" || !wire.MapPattern.MatchString(w.Assets) || w.Rules != 1 || b[0] >= b[1] || b[2] >= b[3] || b[4] >= b[5] {
		return false
	}
	for i := 0; i < 2; i++ {
		if !(wire.Pose{X: b[i], Y: b[i+2], Z: b[i+4]}).Valid() {
			return false
		}
	}
	var seen [10]bool
	for _, s := range w.Spots {
		if s[0] < 0 || s[0] > 9 || seen[s[0]] || s[4] < 0 || s[4] > 65535 || s[5] < -88 || s[5] > 92 {
			return false
		}
		p, _ := w.Spot(s[0])
		if !w.Contains(p) {
			return false
		}
		seen[s[0]] = true
	}
	return seen[0]
}

type Beat struct {
	V        int      `json:"v"`
	Boot     string   `json:"bootId"`
	MapID    string   `json:"mapId"`
	Max      int      `json:"max"`
	Draining bool     `json:"draining"`
	Leases   []string `json:"leases"`
}
type Result struct {
	V        int      `json:"v"`
	Limit    int      `json:"limit"`
	Draining bool     `json:"draining"`
	Revoke   []string `json:"revoke"`
	TTL      int      `json:"leaseTtlMs"`
}
type Consume struct {
	V      int    `json:"v"`
	Boot   string `json:"bootId"`
	MapID  string `json:"mapId"`
	Ticket string `json:"ticket"`
}
type Grant struct {
	V       int    `json:"v"`
	Lease   string `json:"lease"`
	Subject string `json:"subject"`
	Grant   int64  `json:"grant"`
	Name    string `json:"name"`
	Spawn   int    `json:"spawnId"`
	Fly     bool   `json:"canFly"`
	TTL     int    `json:"leaseTtlMs"`
}

func (g Grant) Valid() bool {
	return g.V == 1 && wire.Token(g.Lease, 16) && wire.Token(g.Subject, 16) &&
		g.Grant > 0 && g.Grant <= 1<<53-1 && g.Name != "" &&
		utf8.RuneCountInString(g.Name) <= 32 && strings.IndexFunc(g.Name, unicode.IsControl) < 0 &&
		g.Spawn >= 0 && g.Spawn <= 9 && g.TTL == int(TTL.Milliseconds())
}

type API interface {
	World(context.Context) (Map, string)
	Heartbeat(context.Context, Beat) (Result, string)
	Consume(context.Context, Consume) (Grant, string)
}
type Client struct {
	origin, id, key string
	http            *http.Client
}

func New(origin, id, key string) *Client {
	client := &http.Client{
		Timeout: Timeout,
		Transport: &http.Transport{
			MaxIdleConnsPerHost:    10,
			IdleConnTimeout:        time.Minute,
			MaxResponseHeaderBytes: MaxBody,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{origin: origin, id: id, key: key, http: client}
}
func (c *Client) call(ctx context.Context, path string, in, out any) string {
	method := http.MethodGet
	var body io.Reader
	if in != nil {
		b := wire.JSON(in)
		if len(b) > MaxBody {
			return "TOO_LARGE"
		}
		body = bytes.NewReader(b)
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+Prefix+path, body)
	if err != nil {
		return "UNAVAILABLE"
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("X-Campus-Node", c.id)
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return "UNAVAILABLE"
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, MaxBody+1))
	typ, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || len(data) > MaxBody || typ != "application/json" {
		return "UNAVAILABLE"
	}
	if res.StatusCode != 200 {
		var e struct {
			V    int    `json:"v"`
			Code string `json:"code"`
		}
		if wire.Strict(data, &e) == nil && e.V == 1 && Codes[e.Code] == res.StatusCode {
			return e.Code
		}
		return "UNAVAILABLE"
	}
	if wire.Strict(data, out) != nil {
		return "UNAVAILABLE"
	}
	return ""
}
func (c *Client) World(ctx context.Context) (m Map, code string) {
	code = c.call(ctx, "world", nil, &m)
	if code == "" && !m.Valid() {
		code = "VERSION"
	}
	return
}
func (c *Client) Heartbeat(ctx context.Context, b Beat) (r Result, code string) {
	code = c.call(ctx, "heartbeat", b, &r)
	if code != "" {
		return
	}
	if r.V != 1 || r.Limit < 1 || r.Limit > 64 || r.TTL != int(TTL.Milliseconds()) {
		return r, "UNAVAILABLE"
	}
	sent := make(map[string]bool, len(b.Leases))
	for _, l := range b.Leases {
		sent[l] = true
	}
	for _, l := range r.Revoke {
		if !sent[l] {
			return r, "UNAVAILABLE"
		}
		delete(sent, l)
	}
	return
}
func (c *Client) Consume(ctx context.Context, q Consume) (g Grant, code string) {
	code = c.call(ctx, "consume", q, &g)
	if code == "" && !g.Valid() {
		code = "UNAVAILABLE"
	}
	return
}
