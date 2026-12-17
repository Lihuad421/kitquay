package main

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const goodBody = `{"borrower":"Lin","items":["mic"]}`

func send(h http.Handler, path, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "http://127.0.0.1"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestHTTPReplayAndTransitions(t *testing.T) {
	s, _ := fixture()
	h := api(s)
	const path = "/v1/tickets"
	if w := send(h, path, "one", goodBody); w.Code != 201 {
		t.Fatal(w.Code, w.Body)
	}
	if w := send(h, path, "one", goodBody); w.Code != 200 || w.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal(w.Code)
	}
	if w := send(h, path, "one", strings.ReplaceAll(goodBody, "Lin", "Lee")); w.Code != 409 {
		t.Fatal(w.Code)
	}
	for _, test := range []struct {
		uri    string
		status int
	}{
		{"/9/cancel", 404}, {"/1/return", 409}, {"/1/collect", 200}, {"/1/return", 200},
		{"/1/invalid", 400}, {"/-2/return", 400},
	} {
		if w := send(h, path+test.uri, strings.ReplaceAll(test.uri, "/", "-"), ""); w.Code != test.status {
			t.Fatalf("%s: %d, %v", test.uri, w.Code, w.Body)
		}
	}
	statuses(t, s, returned)
}

func TestHTTPBadInput(t *testing.T) {
	s, _ := fixture()
	h := api(s)
	const path = "/v1/tickets"
	for _, text := range []string{"", "[]", goodBody + goodBody, `{"borrower":"A","items":["mic"],"bogus":1}`,
		`{"borrower":"A","borrower":"B","items":["mic"]}`, `{"items":[],"borrower":"A"}`} {
		if w := send(h, path, "bad", text); w.Code != 400 {
			t.Fatal(text, w.Code)
		}
	}
	if w := send(h, path, "", goodBody); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w := send(h, path, "oversized", strings.Repeat("x", 4100)); w.Code != 413 {
		t.Fatal(w.Code)
	}
	if w := send(h, path+"/1/collect", "m", "{}"); w.Code != 400 {
		t.Fatal(w.Code)
	}
	if snapshot(t, s).Revision != 0 {
		t.Fatal("malformed request mutated queue")
	}
}

func TestRejectForeignOriginAndHost(t *testing.T) {
	s, _ := fixture()
	for _, uri := range []string{"http://example.invalid/", "http://localhost:8048/"} {
		r := httptest.NewRequest("GET", uri, nil)
		r.Header.Set("Origin", "http://example.invalid")
		w := httptest.NewRecorder()
		api(s).ServeHTTP(w, r)
		if w.Code != 403 {
			t.Fatal(uri, w.Code)
		}
	}
}

func TestReadDeskAndState(t *testing.T) {
	s, _ := fixture()
	for _, path := range []string{"/", "/v1/state"} {
		w := httptest.NewRecorder()
		api(s).ServeHTTP(w, httptest.NewRequest("GET", "http://localhost:8048"+path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), map[string]string{"/": "KitQuay", "/v1/state": "revision"}[path]) {
			t.Fatal(w.Code)
		}
	}
}

func TestLiveSnapshots(t *testing.T) {
	s, _ := fixture()
	srv := httptest.NewServer(api(s))
	defer srv.Close()
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get(srv.URL + "/v1/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Fatal(got)
	}
	lines := bufio.NewScanner(resp.Body)
	read := func() Snapshot {
		t.Helper()
		for lines.Scan() {
			text := lines.Text()
			if strings.HasPrefix(text, "data: ") {
				var v Snapshot
				if err := json.Unmarshal([]byte(text[6:]), &v); err != nil {
					t.Fatal(err)
				}
				return v
			}
		}
		t.Fatal(lines.Err())
		return Snapshot{}
	}
	if read().Revision != 0 {
		t.Fatal("wrong opening snapshot")
	}
	execute(t, s, "one", request("Lin", "camera"))
	if view := read(); view.Revision != 1 || len(view.Tickets) != 1 {
		t.Fatal(view)
	}
}
