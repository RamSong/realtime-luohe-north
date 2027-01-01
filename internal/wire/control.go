package wire

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"reflect"
	"regexp"
	"unicode/utf8"
)

var MapPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var ServerPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

func Token(s string, n int) bool {
	if len(s) != base64.RawURLEncoding.EncodedLen(n) {
		return false
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(s)
	return err == nil && len(b) == n
}

// Strict accepts only complete, exactly named, non-null fields. The schema is
// bounded by the target type, so nested attacker input cannot expand it.
func Strict(data []byte, out any) error {
	if !utf8.Valid(data) {
		return ErrFrame
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if !matches(d, reflect.TypeOf(out).Elem()) {
		return ErrFrame
	}
	if _, err := d.Token(); err != io.EOF {
		return ErrFrame
	}
	return json.Unmarshal(data, out)
}
func matches(d *json.Decoder, t reflect.Type) bool {
	x, err := d.Token()
	if err != nil || x == nil {
		return false
	}
	switch t.Kind() {
	case reflect.Struct:
		if x != json.Delim('{') {
			return false
		}
		fields := make(map[string]reflect.Type, t.NumField())
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			fields[f.Tag.Get("json")] = f.Type
		}
		for d.More() {
			k, e := d.Token()
			key, ok := k.(string)
			if e != nil || !ok || fields[key] == nil || !matches(d, fields[key]) {
				return false
			}
			delete(fields, key)
		}
		end, e := d.Token()
		return e == nil && end == json.Delim('}') && len(fields) == 0
	case reflect.Array, reflect.Slice:
		if x != json.Delim('[') {
			return false
		}
		n := 0
		for d.More() {
			n++
			if n > MaxPlayers || !matches(d, t.Elem()) {
				return false
			}
		}
		end, e := d.Token()
		return e == nil && end == json.Delim(']') && (t.Kind() != reflect.Array || n == t.Len())
	default:
		_, nested := x.(json.Delim)
		return !nested // Unmarshal checks scalar types and overflow.
	}
}
func JSON(msg any) []byte {
	b, err := json.Marshal(msg)
	if err != nil {
		panic(err)
	}
	return b
}

type Join struct {
	T      string `json:"t"`
	V      int    `json:"v"`
	Ticket string `json:"ticket"`
	MapID  string `json:"mapId"`
}
type Control struct {
	T  string `json:"t"`
	ID int    `json:"id"`
}

func DecodeControl(b []byte) (Control, error) {
	var tag struct {
		T string `json:"t"`
	}
	if Strict(b, &tag) == nil && tag.T == "resync" {
		return Control{T: tag.T}, nil
	}
	var c Control
	if Strict(b, &c) != nil || c.T != "warp" {
		return Control{}, ErrFrame
	}
	return c, nil
}
func Error(code string) []byte { return JSON(map[string]string{"t": "error", "code": code}) }
func CloseCode(code string) int {
	switch code {
	case "BAD_REQUEST":
		return 1002
	case "TOO_LARGE":
		return 1009
	case "BAD_MOVE":
		return 1008
	case "TICKET_INVALID", "AUTH_REQUIRED":
		return 4401
	case "DENIED":
		return 4403
	case "VERSION", "MAP_MISMATCH":
		return 4409
	case "RATE_LIMIT":
		return 4429
	case "FULL", "DRAINING", "UNAVAILABLE", "NODE_AUTH", "UNKNOWN_SERVER", "INSTANCE_BUSY":
		return 4503
	default:
		return 1011
	}
}
