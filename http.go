package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"
)

//go:embed desk.html
var desk []byte

func jsonResponse(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

func fail(w http.ResponseWriter, err error) {
	code := http.StatusBadRequest
	switch {
	case errors.Is(err, errMissing):
		code = http.StatusNotFound
	case errors.Is(err, errConflict):
		code = http.StatusConflict
	case errors.Is(err, errUnavailable):
		code = http.StatusServiceUnavailable
		err = errUnavailable
	}
	jsonResponse(w, code, map[string]string{"error": err.Error()})
}

func localOrigin(r *http.Request) bool {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if host != "127.0.0.1" && host != "localhost" {
		return false
	}
	origin := r.Header.Get("Origin")
	return origin == "" || origin == "http://"+r.Host
}

func api(s *engine) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
		_, _ = w.Write(desk)
	})
	mux.HandleFunc("GET /v1/state", func(w http.ResponseWriter, r *http.Request) {
		view, _, err := s.Observe()
		if err != nil {
			fail(w, err)
			return
		}
		jsonResponse(w, 200, view)
	})
	mux.HandleFunc("GET /v1/events", s.stream)
	mux.HandleFunc("POST /v1/tickets", s.handleAction)
	mux.HandleFunc("POST /v1/tickets/{id}/{action}", s.handleAction)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !localOrigin(r) {
			jsonResponse(w, http.StatusForbidden, map[string]string{"error": "use the local desk origin"})
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func parseAction(r *http.Request, raw []byte) (Action, error) {
	if r.PathValue("id") != "" {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil || id < 1 || len(bytes.TrimSpace(raw)) != 0 ||
			r.PathValue("action") == "enqueue" {
			return Action{}, errInput
		}
		return Action{Kind: r.PathValue("action"), Target: id}, nil
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || !utf8.Valid(raw) {
		return Action{}, fmt.Errorf("%w: expected UTF-8 application/json", errInput)
	}
	// Decode exact keys once each. A duplicate borrower must not silently win.
	dec := json.NewDecoder(bytes.NewReader(raw))
	if open, err := dec.Token(); err != nil || open != json.Delim('{') {
		return Action{}, errInput
	}
	a := Action{Kind: "enqueue"}
	seen := map[string]bool{}
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		if err != nil || !ok || seen[key] {
			return Action{}, errInput
		}
		seen[key] = true
		switch key {
		case "borrower":
			err = dec.Decode(&a.Borrower)
		case "items":
			err = dec.Decode(&a.Items)
		default:
			return Action{}, errInput
		}
		if err != nil {
			return Action{}, errInput
		}
	}
	if end, err := dec.Token(); err != nil || end != json.Delim('}') {
		return Action{}, errInput
	}
	if _, err = dec.Token(); !errors.Is(err, io.EOF) {
		return Action{}, errInput
	}
	return a, nil
}

func (s *engine) handleAction(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		jsonResponse(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request exceeds 4096 bytes or is unreadable"})
		return
	}
	if len(r.Header.Values("Idempotency-Key")) != 1 {
		fail(w, fmt.Errorf("%w: one Idempotency-Key required", errInput))
		return
	}
	a, err := parseAction(r, raw)
	if err != nil {
		fail(w, err)
		return
	}
	receipt, replay, err := s.Execute(r.Header.Get("Idempotency-Key"), a)
	if err != nil {
		fail(w, err)
		return
	}
	status := http.StatusOK
	if replay {
		w.Header().Set("Idempotency-Replayed", "true")
	} else if a.Kind == "enqueue" {
		status = http.StatusCreated
	}
	jsonResponse(w, status, receipt)
}

// SSE carries replaceable snapshots, not a promise to deliver every command.
// Slow readers skip intermediate revisions. The mutex is never held during I/O.
func (s *engine) stream(w http.ResponseWriter, r *http.Request) {
	view, ready, err := s.Observe()
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	control := http.NewResponseController(w)
	last := r.Header.Get("Last-Event-ID")
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		_ = control.SetWriteDeadline(time.Now().Add(5 * time.Second))
		revision := strconv.FormatUint(view.Revision, 10)
		if last != revision {
			data, _ := json.Marshal(view)
			_, err = fmt.Fprintf(w, "id: %s\nevent: snapshot\ndata: %s\n\n", revision, data)
			last = revision
		} else {
			_, err = io.WriteString(w, ": connected\n\n")
		}
		if err != nil || control.Flush() != nil {
			return
		}
		_ = control.SetWriteDeadline(time.Time{})
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
		case <-ready:
		}
		view, ready, err = s.Observe()
		if err != nil {
			return
		}
	}
}
