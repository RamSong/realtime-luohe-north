package config

import (
	"bufio"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

type Config struct {
	ID, Listen, Origin, Core, Key string
	Share                         bool
	Max                           int
	Level                         slog.Level
}

func Load(path string) (c Config, err error) {
	v := map[string]string{"SERVER_ID": "", "LISTEN_ADDR": "127.0.0.1:8080", "ALLOWED_ORIGIN": "", "CORE_ORIGIN": "", "NODE_KEY_FILE": "", "MAX_PLAYERS": "32", "LOG_LEVEL": "info", "SYNC_PLAYERS": "false"}
	optional := path == ""
	if optional {
		path = ".env"
	}
	f, e := os.Open(path)
	if e != nil && !(optional && os.IsNotExist(e)) {
		return c, errors.New("cannot open env file")
	}
	if f != nil {
		defer f.Close()
		seen := map[string]bool{}
		s := bufio.NewScanner(f)
		for s.Scan() {
			line := strings.TrimSpace(s.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			k, value, ok := strings.Cut(line, "=")
			k = strings.TrimSpace(k)
			value = strings.TrimSpace(value)
			_, known := v[k]
			if !ok || !known || seen[k] {
				return c, errors.New("invalid or duplicate env key")
			}
			seen[k] = true
			if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[0] == value[len(value)-1] {
				value = value[1 : len(value)-1]
			}
			v[k] = value
		}
		if s.Err() != nil {
			return c, errors.New("cannot read env file")
		}
	}
	for k := range v {
		if val, ok := os.LookupEnv(k); ok {
			v[k] = val
		}
	}
	c.ID = v["SERVER_ID"]
	c.Listen = v["LISTEN_ADDR"]
	c.Origin = v["ALLOWED_ORIGIN"]
	c.Core = v["CORE_ORIGIN"]
	if !wire.ServerPattern.MatchString(c.ID) {
		return c, errors.New("invalid SERVER_ID")
	}
	host, port, e := net.SplitHostPort(c.Listen)
	if e != nil || host != "" && host != "localhost" && net.ParseIP(host) == nil || !validPort(port) {
		return c, errors.New("invalid LISTEN_ADDR")
	}
	if !validOrigin(c.Origin, true) || !origin(c.Core) {
		return c, errors.New("invalid ALLOWED_ORIGIN or CORE_ORIGIN")
	}
	if v["SYNC_PLAYERS"] != "true" && v["SYNC_PLAYERS"] != "false" {
		return c, errors.New("invalid SYNC_PLAYERS")
	}
	c.Share = v["SYNC_PLAYERS"] == "true"
	c.Max, e = strconv.Atoi(v["MAX_PLAYERS"])
	if e != nil || c.Max < 1 || c.Max > 64 {
		return c, errors.New("invalid MAX_PLAYERS")
	}
	switch strings.ToLower(v["LOG_LEVEL"]) {
	case "debug":
		c.Level = slog.LevelDebug
	case "info":
		c.Level = slog.LevelInfo
	case "warn":
		c.Level = slog.LevelWarn
	case "error":
		c.Level = slog.LevelError
	default:
		return c, errors.New("invalid LOG_LEVEL")
	}
	c.Key, err = readKey(v["NODE_KEY_FILE"])
	return
}

var label = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)

func validPort(s string) bool { p, e := strconv.ParseUint(s, 10, 16); return e == nil && p != 0 }

// Machine credentials may travel over HTTP only on loopback. The browser
// origin is a separate, explicitly configured value checked during upgrade.
func origin(s string) bool { return validOrigin(s, false) }
func validOrigin(s string, browser bool) bool {
	u, e := url.Parse(s)
	if e != nil || u.User != nil || u.Hostname() == "" || s != u.Scheme+"://"+u.Host || strings.HasSuffix(u.Host, ":") || u.Port() != "" && !validPort(u.Port()) {
		return false
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	if ip == nil {
		if strings.Contains(u.Host, "[") || len(host) > 253 {
			return false
		}
		for _, part := range strings.Split(host, ".") {
			if !label.MatchString(part) {
				return false
			}
		}
	}
	return u.Scheme == "https" || u.Scheme == "http" && (browser || ip.IsLoopback() || host == "localhost")
}
func readKey(path string) (string, error) {
	invalid := errors.New("invalid or unreadable NODE_KEY_FILE")
	info, e := os.Stat(path)
	if e != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return "", invalid
	}
	f, e := os.Open(path)
	if e != nil {
		return "", invalid
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 4097))
	if e != nil || len(b) > 4096 {
		return "", invalid
	}
	key := strings.TrimSuffix(strings.TrimSuffix(string(b), "\n"), "\r")
	raw, e := base64.RawURLEncoding.Strict().DecodeString(key)
	if e != nil || len(raw) < 32 || base64.RawURLEncoding.EncodeToString(raw) != key {
		return "", invalid
	}
	return key, nil
}
