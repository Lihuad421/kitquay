package main

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

var errUnavailable = errors.New("journal is unavailable; restart and inspect the journal")

type Snapshot struct {
	Revision uint64   `json:"revision"`
	NowMS    int64    `json:"now_ms"`
	Policy   Policy   `json:"policy"`
	Tickets  []Ticket `json:"tickets"`
	Recent   []Change `json:"recent"`
}

type sink interface{ Append(any) error }

type engine struct {
	mu      sync.Mutex
	q       *queue
	log     sink
	clock   func() time.Time
	changed chan struct{}
	fault   error
}

func newEngine(q *queue, log sink, clock func() time.Time) *engine {
	return &engine{q: q, log: log, clock: clock, changed: make(chan struct{})}
}

// All transitions are serialized by mu. No mutation or notification precedes
// Sync. A failed write is ambiguous, so stop accepting commands until recovery.
func (s *engine) commit(e Entry) (Receipt, error) {
	if s.log != nil {
		if err := s.log.Append(e); err != nil {
			s.fault = fmt.Errorf("%w: %v", errUnavailable, err)
			close(s.changed)
			return Receipt{}, s.fault
		}
	}
	result := s.q.apply(e)
	close(s.changed)
	s.changed = make(chan struct{})
	result.Ticket = result.Ticket.clone()
	return result, nil
}

func (s *engine) advance() (int64, error) {
	if s.fault != nil {
		return 0, s.fault
	}
	now := max(s.clock().UnixMilli(), s.q.lastMS)
	if s.q.due(now) {
		if _, err := s.commit(Entry{Revision: s.q.revision + 1, AtMS: now, Action: Action{Kind: "expire"}}); err != nil {
			return 0, err
		}
	}
	return now, nil
}

func (s *engine) Tick() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.advance()
	return err
}

func (s *engine) Execute(key string, action Action) (Receipt, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !keyCode.MatchString(key) {
		return Receipt{}, false, fmt.Errorf("%w: Idempotency-Key must be 1–96 ASCII token characters", errInput)
	}
	a, err := s.q.normalize(action)
	if err != nil {
		return Receipt{}, false, err
	}
	now, err := s.advance()
	if err != nil {
		return Receipt{}, false, err
	}
	hashed := digest(key)
	if cached, ok := s.q.replies[hashed]; ok {
		if cached.fingerprint != a.fingerprint() {
			return Receipt{}, false, fmt.Errorf("%w: key already used with different payload", errConflict)
		}
		r := cached.result
		r.Ticket = r.Ticket.clone()
		return r, true, nil
	}
	if err = s.q.validate(a); err != nil {
		return Receipt{}, false, err
	}
	r, err := s.commit(Entry{Revision: s.q.revision + 1, AtMS: now, Action: a, KeyHash: hashed})
	return r, false, err
}

// A snapshot and its wakeup channel are captured under the same lock.
// No writer can slip between reading a revision and subscribing to the next one.
func (s *engine) Observe() (Snapshot, <-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, err := s.advance()
	if err != nil {
		return Snapshot{}, nil, err
	}
	q := s.q
	view := Snapshot{Revision: q.revision, NowMS: now, Policy: q.policy, Recent: slices.Clone(q.recent),
		Tickets: make([]Ticket, len(q.tickets))}
	view.Policy.Items = slices.Clone(q.policy.Items)
	for i, t := range q.tickets {
		view.Tickets[i] = t.clone()
	}
	return view, s.changed, nil
}
