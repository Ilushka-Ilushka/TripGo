package tripcommands

import (
	"strings"
	"testing"
)

const (
	driver = "8860b315-ec86-42eb-a17c-7c163d721ff5"
	body   = `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73","user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"` + driver + `","price":0,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"issued_at":"2026-08-24T12:00:00Z","future":true}`
)

func TestDecode(t *testing.T) {
	withUnknown := strings.ReplaceAll(strings.Replace(body, `"price":0`, `"price":0,"Price":42`, 1), `"latitude":0`, `"latitude":0,"LATITUDE":100`)
	if got, err := decode([]byte(driver), []byte(withUnknown)); err != nil || got.Data.Price != 0 {
		t.Fatalf("unknown fields changed command: %+v %v", got, err)
	}
	cmd, err := decode([]byte(driver), []byte(body))
	if err != nil || cmd.Data.DriverID.String() != driver || cmd.Data.Price != 0 || cmd.IssuedAt.Hour() != 12 {
		t.Fatalf("decoded %+v: %v", cmd, err)
	}
	for _, tc := range []struct{ name, from, to string }{
		{"missing price", `"price":0,`, ""},
		{"null price", `"price":0`, `"price":null`},
		{"negative price", `"price":0`, `"price":-1`},
		{"missing start", `"start_point"`, `"unknown"`},
		{"missing end", `"end_point"`, `"unknown"`},
		{"missing coordinate", `,"longitude":0`, ""},
		{"null coordinate", `"latitude":0`, `"latitude":null`},
		{"out of bounds", `"latitude":0`, `"latitude":91`},
		{"uuid", "3a7c1e55", "bad"},
		{"user", "5cb72c04", "bad"},
		{"driver", driver, "invalid"},
		{"missing issued_at", `"issued_at"`, `"other"`},
		{"null time", `"2026-08-24T12:00:00Z"`, "null"},
		{"invalid time", "12:00:00Z", "25:00:00Z"},
		{"trailing", body, body + ` {}`},
		{"broken", body, "{"},
		{"tombstone", body, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decode([]byte(driver), []byte(strings.Replace(body, tc.from, tc.to, 1))); err == nil {
				t.Fatal("accepted invalid command")
			}
		})
	}
	for _, key := range []string{"", "5cb72c04-7650-45c9-a79b-bcdba0631e0c"} {
		if _, err := decode([]byte(key), []byte(body)); err == nil {
			t.Fatal("accepted invalid key")
		}
	}
}
