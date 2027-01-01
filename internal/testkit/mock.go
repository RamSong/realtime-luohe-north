// Package testkit provides a loopback-only synthetic core for Go tests.
package testkit

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type Fixture struct {
	Protocol  string         `json:"protocol"`
	ID        string         `json:"mapId"`
	World     core.World     `json:"world"`
	Frames    [6]string      `json:"frames"`
	Errors    map[string]int `json:"errors"`
	Scenarios [7]string      `json:"scenarios"`
}

func Sample(t testing.TB) Fixture {
	t.Helper()
	b, e := os.ReadFile("../../testdata/campus-rt-v1.json")
	if e != nil {
		t.Fatal(e)
	}
	var f Fixture
	// The fixture also carries the HTTP error map, which is never a wire field.
	// Require a byte-identical round trip including ordering and the single LF.
	if json.Unmarshal(b, &f) != nil || f.Protocol != wire.Protocol || !bytes.Equal(b, append(wire.JSON(f), '\n')) {
		t.Fatal("malformed fixture")
	}
	row := func(x any) string { return strings.ReplaceAll(string(wire.JSON(x)), ",", ", ") }
	if !bytes.Equal(wire.JSON(f.Errors), wire.JSON(core.Codes)) || f.Scenarios[6] == "" {
		t.Fatal("control codes or joint scenarios differ")
	}
	w := f.World
	var rows []string
	for _, s := range w.Spots {
		rows = append(rows, row(s))
	}
	raw := fmt.Sprintf(`{
  "worldId": %q,
  "assetSetSha256": %q,
  "rules": %d,
  "boundsCm": %s,
  "spots": [
    %s
  ]
}`, w.ID, w.Assets, w.Rules, row(w.Bounds), strings.Join(rows, ",\n    "))
	if fmt.Sprintf("%x", sha256.Sum256([]byte(raw))) != f.ID || fmt.Sprintf("%x", sha256.Sum256([]byte(`{"files":[]}`))) != w.Assets {
		t.Fatal("sample digest mismatch")
	}
	return f
}
func Random(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

type Line struct {
	Key, Boot    string
	Seen         time.Time
	Limit        int
	Drain, Local bool
	Online       int
}
type ticket struct {
	node, boot, world, account string
	expires                    time.Time
	spawn                      int
}
type lease struct {
	node, boot, account string
	expires             time.Time
}
type Mock struct {
	sync.Mutex
	Server   *httptest.Server
	Map      core.Map
	Lines    map[string]*Line
	Calls    map[string]int
	Fail     map[string]string
	Delay    map[string]time.Duration
	Now      func() time.Time
	tickets  map[[32]byte]ticket
	subjects map[string]string
	leases   map[string]lease
	grants   int64
}

func Start(t testing.TB, ids ...string) *Mock {
	f := Sample(t)
	m := &Mock{Now: time.Now, Map: core.Map{V: 1, ID: f.ID, World: f.World}, Lines: map[string]*Line{}, Calls: map[string]int{}, Fail: map[string]string{}, Delay: map[string]time.Duration{}}
	for _, id := range ids {
		m.Lines[id] = &Line{Key: Random(32), Limit: 64}
	}
	m.Restart()
	m.Server = httptest.NewServer(m)
	t.Cleanup(m.Server.Close)
	return m
}
func (m *Mock) Restart() {
	m.Lock()
	defer m.Unlock()
	m.tickets = map[[32]byte]ticket{}
	m.subjects = map[string]string{}
	m.leases = map[string]lease{}
	for _, l := range m.Lines {
		l.Boot = ""
		l.Seen = time.Time{}
		l.Online = 0
	}
}
func (m *Mock) Ticket(id, account string, spawn int) string {
	m.Lock()
	defer m.Unlock()
	l := m.Lines[id]
	now := m.Now()
	if l == nil || l.Drain || l.Local || l.Boot == "" || now.Sub(l.Seen) > 25*time.Second {
		return ""
	}
	for k, q := range m.tickets {
		if q.account == account {
			delete(m.tickets, k)
		}
	}
	s := Random(32)
	m.tickets[sha256.Sum256([]byte(s))] = ticket{id, l.Boot, m.Map.ID, account, now.Add(20 * time.Second), spawn}
	return s
}
func (m *Mock) Revoke(account string) {
	m.Lock()
	defer m.Unlock()
	m.revoke(account)
	for k, q := range m.tickets {
		if q.account == account {
			delete(m.tickets, k)
		}
	}
}
func (m *Mock) revoke(account string) {
	for k, q := range m.leases {
		if q.account == account {
			delete(m.leases, k)
		}
	}
}
func (m *Mock) Count(path string) int { m.Lock(); defer m.Unlock(); return m.Calls[path] }

var bootRE = regexp.MustCompile(`^[a-f0-9]{32}$`)

func (m *Mock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	fail := func(code string) {
		w.WriteHeader(core.Codes[code])
		w.Write(wire.JSON(map[string]any{"v": 1, "code": code}))
	}
	path := strings.TrimPrefix(r.URL.Path, core.Prefix)
	if r.URL.Path != core.Prefix+path || !slices.Contains([]string{"world", "heartbeat", "consume"}, path) || r.URL.RawQuery != "" {
		fail("BAD_REQUEST")
		return
	}
	b, e := io.ReadAll(io.LimitReader(r.Body, core.MaxBody+1))
	if len(b) > core.MaxBody {
		fail("TOO_LARGE")
		return
	}
	if e != nil || path == "world" && (r.Method != "GET" || len(b) > 0) || path != "world" && (r.Method != "POST" || r.Header.Get("Content-Type") != "application/json") {
		fail("BAD_REQUEST")
		return
	}
	id := r.Header.Get("X-Campus-Node")
	m.Lock()
	m.Calls[path]++
	delay := m.Delay[path]
	m.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	m.Lock()
	defer m.Unlock()
	l := m.Lines[id]
	if l == nil {
		fail("UNKNOWN_SERVER")
		return
	}
	if subtle.ConstantTimeCompare([]byte("Bearer "+l.Key), []byte(r.Header.Get("Authorization"))) != 1 {
		fail("NODE_AUTH")
		return
	}
	if c := m.Fail[path]; c != "" {
		fail(c)
		return
	}
	now := m.Now()
	switch path {
	case "world":
		w.Write(wire.JSON(m.Map))
	case "heartbeat":
		var q core.Beat
		if wire.Strict(b, &q) != nil || !bootRE.MatchString(q.Boot) || !wire.MapPattern.MatchString(q.MapID) || q.Max < 1 || q.Max > 64 {
			fail("BAD_REQUEST")
			return
		}
		if q.V != 1 {
			fail("VERSION")
			return
		}
		if q.MapID != m.Map.ID {
			fail("MAP_MISMATCH")
			return
		}
		if l.Boot != "" && l.Boot != q.Boot && now.Sub(l.Seen) <= 25*time.Second {
			fail("INSTANCE_BUSY")
			return
		}
		for i, k := range q.Leases {
			if !wire.Token(k, 16) || slices.Contains(q.Leases[:i], k) {
				fail("BAD_REQUEST")
				return
			}
		}
		l.Boot = q.Boot
		l.Seen = now
		l.Local = q.Draining
		l.Online = len(q.Leases)
		rev := []string{}
		for _, k := range q.Leases {
			a, ok := m.leases[k]
			if !ok || a.node != id || a.boot != q.Boot || !now.Before(a.expires) {
				rev = append(rev, k)
				continue
			}
			a.expires = now.Add(core.TTL)
			m.leases[k] = a
		}
		w.Write(wire.JSON(core.Result{V: 1, Limit: l.Limit, Draining: l.Drain, Revoke: rev, TTL: 30000}))
	case "consume":
		var q core.Consume
		if wire.Strict(b, &q) != nil || !bootRE.MatchString(q.Boot) || !wire.MapPattern.MatchString(q.MapID) || !wire.Token(q.Ticket, 32) {
			fail("BAD_REQUEST")
			return
		}
		if q.V != 1 {
			fail("VERSION")
			return
		}
		if q.MapID != m.Map.ID {
			fail("MAP_MISMATCH")
			return
		}
		if l.Drain || l.Local {
			fail("DRAINING")
			return
		}
		k := sha256.Sum256([]byte(q.Ticket))
		a, ok := m.tickets[k]
		if !ok || a.node != id || a.boot != l.Boot || q.Boot != l.Boot || a.world != q.MapID || !now.Before(a.expires) {
			fail("TICKET_INVALID")
			return
		}
		delete(m.tickets, k)
		m.revoke(a.account)
		m.grants++
		if m.subjects[a.account] == "" {
			m.subjects[a.account] = Random(16)
		}
		token := Random(16)
		m.leases[token] = lease{id, q.Boot, a.account, now.Add(core.TTL)}
		w.Write(wire.JSON(core.Grant{V: 1, Lease: token, Subject: m.subjects[a.account], Grant: m.grants, Name: "校园访客", Spawn: a.spawn, Fly: true, TTL: 30000}))
	}
}
func NewMapID() string { b := make([]byte, 32); rand.Read(b); return hex.EncodeToString(b) }
