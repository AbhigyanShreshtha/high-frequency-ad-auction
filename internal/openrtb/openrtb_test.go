package openrtb

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDecodeNormalizesAndBoundsDeadline(t *testing.T) {
	body := `{"id":"auction-1","tmax":999,"imp":[{"id":"imp-1","banner":{"w":300,"h":250},"bidfloor":1.25,"bidfloorcur":"USD"}],"site":{"publisher":{"id":"pub-1"}},"device":{"geo":{"country":"in"}},"cur":["USD"]}`
	r := httptest.NewRequest("POST", "/openrtb2/auction", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	now := time.Now()
	got, err := Decode(r, now, DeadlineConfig{Default: 100 * time.Millisecond, Min: 20 * time.Millisecond, Max: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if got.FloorMicros != 1_250_000 || got.Country != "IN" {
		t.Fatalf("normalized request = %#v", got)
	}
	if got.Deadline != now.Add(200*time.Millisecond) {
		t.Fatalf("deadline = %v", got.Deadline)
	}
}

func TestDecodeRejectsMalformedAndMultipleImpressions(t *testing.T) {
	tests := []string{
		`{"id":"a","imp":[`,
		`{"id":"a","imp":[{"id":"i","banner":{"w":1,"h":1}},{"id":"j","banner":{"w":1,"h":1}}],"site":{"publisher":{"id":"p"}},"device":{"geo":{"country":"IN"}}}`,
	}
	for _, body := range tests {
		r := httptest.NewRequest("POST", "/", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		if _, err := Decode(r, time.Now(), DeadlineConfig{Default: time.Second, Min: time.Millisecond, Max: time.Second}); err == nil {
			t.Fatalf("accepted invalid request: %s", body)
		}
	}
}
