package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/config"
	"github.com/RamSong/realtime-luohe-north/internal/testkit"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
	"github.com/coder/websocket"
)

func TestSignalShutdown(t *testing.T) {
	if os.Getenv("CAMPUS_TEST_CHILD") == "signal" {
		cfg, e := config.Load("test.env")
		if e != nil {
			t.Fatal(e)
		}
		if e := run(cfg); e != nil {
			t.Fatal(e)
		}
		return
	}
	const id = "north-01"
	const site = "http://localhost:4186"
	m := testkit.Start(t, id)
	dir := t.TempDir()
	ln, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := ln.Addr().String()
	ln.Close()
	for name, data := range map[string]string{"node.key": m.Lines[id].Key, "test.env": "SERVER_ID=" + id + "\nALLOWED_ORIGIN=" + site + "\nNODE_KEY_FILE=node.key\nCORE_ORIGIN=" + m.Server.URL + "\n"} {
		if e := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Second)
	defer cancel()
	exe, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestSignalShutdown$")
	cmd.Dir = dir
	cmd.Env = []string{"CAMPUS_TEST_CHILD=signal", "LISTEN_ADDR=" + addr}
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	for {
		if ctx.Err() != nil {
			t.Fatal("startup timed out")
		}
		res, e := http.Get("http://" + addr + "/readyz")
		if e == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c, _, e := websocket.Dial(ctx, "ws://"+addr+"/v1/ws", &websocket.DialOptions{HTTPHeader: http.Header{"Origin": {site}}, Subprotocols: []string{wire.Protocol}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.CloseNow()
	if e = c.Write(ctx, websocket.MessageText, wire.JSON(wire.Join{T: "join", V: 1, Ticket: m.Ticket(id, "synthetic", 0), MapID: m.Map.ID})); e != nil {
		t.Fatal(e)
	}
	for range 2 {
		if _, _, e = c.Read(ctx); e != nil {
			t.Fatal(e)
		}
	}
	start := time.Now()
	if e = cmd.Process.Signal(syscall.SIGTERM); e != nil {
		t.Fatal(e)
	}
	for {
		_, _, e = c.Read(ctx)
		if e != nil {
			break
		}
	}
	if websocket.CloseStatus(e) != 4503 {
		t.Fatalf("shutdown code %d", websocket.CloseStatus(e))
	}
	if e = cmd.Wait(); e != nil || time.Since(start) > 10*time.Second {
		t.Fatal("shutdown failed", e)
	}
	m.Lock()
	defer m.Unlock()
	if !m.Lines[id].Local || m.Calls["heartbeat"] != 2 {
		t.Fatal("missing draining heartbeat")
	}
}
