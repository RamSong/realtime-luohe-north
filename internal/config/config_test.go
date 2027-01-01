package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RamSong/realtime-luohe-north/internal/testkit"
)

func TestConfiguration(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	key := testkit.Random(32)
	file := filepath.Join(dir, "node.key")
	put := func(path, data string) {
		t.Helper()
		if e := os.WriteFile(path, []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
	}
	put(file, key+"\r\n")
	env := map[string]string{"SERVER_ID": "north-01", "CORE_ORIGIN": "http://localhost:4186", "ALLOWED_ORIGIN": "https://campus.example.org", "NODE_KEY_FILE": file, "LOG_LEVEL": "info", "MAX_PLAYERS": "64", "LISTEN_ADDR": "127.0.0.1:8081"}
	for k, v := range env {
		t.Setenv(k, v)
	}
	c, e := Load("")
	if e != nil || c.Key != key || c.Max != 64 {
		t.Fatal("environment only")
	}
	put("settings", `MAX_PLAYERS=2
SERVER_ID='north-02'
`)
	c, e = Load("settings")
	if e != nil || c.ID != "north-01" || c.Max != 64 {
		t.Fatal("env override")
	}
	t.Setenv("ALLOWED_ORIGIN", "http://192.0.2.7:7321")
	if c, e := Load(""); e != nil || c.Origin != "http://192.0.2.7:7321" {
		t.Fatal("HTTP browser origin with custom port")
	}
	for k, values := range map[string][]string{"ALLOWED_ORIGIN": {"http://site/path", "http://host:0", "ws://host"}, "SERVER_ID": {"UPPER", "1a", "x_1", strings.Repeat("a", 33)}, "LISTEN_ADDR": {"any", "::", "localhost:65536"}, "LOG_LEVEL": {"other"}, "MAX_PLAYERS": {"0", "65", "3.1"}, "CORE_ORIGIN": {"https://site/", "https://u:p@h", "https://host:0", "http://example.org", "https://host?x", "https://host#", "https://host:99999", "https://*.test", "http://localhost.example.org"}} {
		for _, v := range values {
			t.Setenv(k, v)
			if _, e := Load(""); e == nil {
				t.Fatal("accepted invalid", k)
			}
		}
		t.Setenv(k, env[k])
	}
	for _, s := range []string{"bad", key + " ", key + "=", key + "\n\n", testkit.Random(31)} {
		put(file, s)
		if _, e := Load(""); e == nil || strings.Contains(e.Error(), s) {
			t.Fatal("credential validation")
		}
	}
	put(file, key)
	for _, s := range []string{"other=1", "SERVER_ID=a\nSERVER_ID=b", "export SERVER_ID=n"} {
		put("settings", s)
		if _, e := Load("settings"); e == nil {
			t.Fatal("dotenv")
		}
	}
	if _, e := Load("missing"); e == nil {
		t.Fatal("explicit env file")
	}
	if !origin("http://[::1]:1234") || !origin("http://127.0.0.1") {
		t.Fatal("loopback")
	}
}
