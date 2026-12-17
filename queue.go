// KitQuay is a single-writer desk for loans of indivisible equipment bundles.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	waiting   = "waiting"
	held      = "held"
	out       = "out"
	returned  = "returned"
	cancelled = "cancelled"
	expired   = "expired"
)

var (
	errInput    = errors.New("invalid input")
	errConflict = errors.New("conflict")
	errMissing  = errors.New("ticket not found")
	itemCode    = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	keyCode     = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,96}$`)
)

type Policy struct {
	Items  []string `json:"items"`
	HoldMS int64    `json:"hold_ms"`
}

func newPolicy(items []string, ttl int64) (Policy, error) {
	if ttl < 1000 || ttl > 86400000 || len(items) == 0 || len(items) > 64 {
		return Policy{}, fmt.Errorf("%w: provide 1–64 items and a hold of 1s–24h", errInput)
	}
	items = slices.Clone(items)
	slices.Sort(items)
	for i, item := range items {
		if !itemCode.MatchString(item) || i > 0 && items[i-1] == item {
			return Policy{}, fmt.Errorf("%w: invalid or duplicate item", errInput)
		}
	}
	return Policy{items, ttl}, nil
}

type Blocker struct {
	Item   string `json:"item"`
	By     int    `json:"by"`
	Reason string `json:"reason"`
}

type Ticket struct {
	ID         int       `json:"id"`
	Borrower   string    `json:"borrower"`
	Items      []string  `json:"items"`
	Status     string    `json:"status"`
	CreatedMS  int64     `json:"created_ms"`
	DeadlineMS int64     `json:"deadline_ms,omitempty"`
	BlockedBy  []Blocker `json:"blocked_by,omitempty"`
}

func (t Ticket) clone() Ticket {
	t.Items = slices.Clone(t.Items)
	t.BlockedBy = slices.Clone(t.BlockedBy)
	return t
}

type Action struct {
	Kind     string   `json:"kind"`
	Target   int      `json:"target,omitempty"`
	Borrower string   `json:"borrower,omitempty"`
	Items    []string `json:"items,omitempty"`
}

type Entry struct {
	Revision uint64 `json:"revision"`
	AtMS     int64  `json:"at_ms"`
	Action   Action `json:"action"`
	KeyHash  string `json:"key_hash,omitempty"`
}

type Change struct {
	Revision uint64 `json:"revision"`
	AtMS     int64  `json:"at_ms"`
	Ticket   int    `json:"ticket"`
	Status   string `json:"status"`
}

type Receipt struct {
	Revision uint64 `json:"revision"`
	Ticket   Ticket `json:"ticket"`
}

type response struct {
	fingerprint string
	result      Receipt
}

// The queue is a deterministic fold over accepted commands. No clock or I/O here.
type queue struct {
	policy     Policy
	tickets    []Ticket
	revision   uint64
	lastMS     int64
	nextExpiry int64
	recent     []Change
	replies    map[string]response
}

func newQueue(p Policy) *queue {
	return &queue{policy: p, tickets: []Ticket{}, recent: []Change{}, replies: make(map[string]response)}
}

func digest(s string) string {
	b := sha256.Sum256([]byte(s))
	return hex.EncodeToString(b[:])
}

func (a Action) fingerprint() string {
	raw, _ := json.Marshal(a) // only strings and integers
	return digest(string(raw))
}

func (q *queue) normalize(a Action) (Action, error) {
	if a.Kind != "enqueue" {
		if a.Kind != "collect" && a.Kind != "return" && a.Kind != "cancel" {
			return Action{}, fmt.Errorf("%w: unknown action", errInput)
		}
		if len(a.Items) != 0 || a.Borrower != "" || a.Target < 1 {
			return Action{}, fmt.Errorf("%w: expected only a positive ticket id", errInput)
		}
		return a, nil
	}
	a.Borrower = strings.TrimSpace(a.Borrower)
	if len(a.Items) == 0 || len(a.Items) > len(q.policy.Items) || a.Target != 0 ||
		!utf8.ValidString(a.Borrower) || utf8.RuneCountInString(a.Borrower) > 48 || a.Borrower == "" ||
		strings.IndexFunc(a.Borrower, unicode.IsControl) >= 0 {
		return Action{}, fmt.Errorf("%w: provide a borrower and a non-empty bundle", errInput)
	}
	a.Items = slices.Clone(a.Items)
	slices.Sort(a.Items)
	for i, item := range a.Items {
		if _, ok := slices.BinarySearch(q.policy.Items, item); !ok || i > 0 && a.Items[i-1] == item {
			return Action{}, fmt.Errorf("%w: unknown or duplicate item", errInput)
		}
	}
	return a, nil
}

func (q *queue) validate(a Action) error {
	if a.Kind == "enqueue" {
		return nil
	}
	if a.Target < 1 || a.Target > len(q.tickets) {
		return errMissing
	}
	state := q.tickets[a.Target-1].Status
	if a.Kind == "collect" && state == held ||
		a.Kind == "cancel" && (state == waiting || state == held) ||
		a.Kind == "return" && state == out {
		return nil
	}
	return fmt.Errorf("%w: cannot %s a %s ticket", errConflict, a.Kind, state)
}

func (q *queue) due(now int64) bool {
	return q.nextExpiry != 0 && now >= q.nextExpiry
}

func (q *queue) transition(t *Ticket, status string) {
	t.Status = status
	t.DeadlineMS = 0
	t.BlockedBy = nil
	q.recent = append(q.recent, Change{q.revision, q.lastMS, t.ID, status})
	if len(q.recent) > 24 {
		q.recent = q.recent[1:]
	}
}

// claim records the first ticket with a right to each item. A waiting ticket
// casts a claim over *every* requested item even if another item is busy.
// Nothing is physically loaned until all of its blockers have disappeared.
func (q *queue) schedule() {
	claim := make(map[string]Blocker, len(q.policy.Items))
	q.nextExpiry = 0
	for i := range q.tickets {
		t := &q.tickets[i]
		if t.Status != held && t.Status != out {
			continue
		}
		for _, item := range t.Items {
			claim[item] = Blocker{item, t.ID, t.Status}
		}
		if t.Status == held && (q.nextExpiry == 0 || t.DeadlineMS < q.nextExpiry) {
			q.nextExpiry = t.DeadlineMS
		}
	}
	for i := range q.tickets {
		t := &q.tickets[i]
		if t.Status != waiting {
			continue
		}
		t.BlockedBy = nil
		for _, item := range t.Items {
			if prior, exists := claim[item]; exists {
				t.BlockedBy = append(t.BlockedBy, prior)
			}
		}
		if len(t.BlockedBy) == 0 {
			q.transition(t, held)
			t.DeadlineMS = q.lastMS + q.policy.HoldMS
			if q.nextExpiry == 0 || t.DeadlineMS < q.nextExpiry {
				q.nextExpiry = t.DeadlineMS
			}
		}
		for _, item := range t.Items {
			if _, exists := claim[item]; !exists {
				claim[item] = Blocker{item, t.ID, t.Status}
			}
		}
	}
}

// apply runs only after validation and a durable append. Tick expires the
// entire due cohort before scheduling, so ticket order breaks simultaneous ties.
func (q *queue) apply(e Entry) Receipt {
	q.revision = e.Revision
	q.lastMS = e.AtMS
	a := e.Action
	id := a.Target
	switch a.Kind {
	case "expire":
		for i := range q.tickets {
			t := &q.tickets[i]
			if t.Status == held && t.DeadlineMS <= e.AtMS {
				q.transition(t, expired)
			}
		}
	case "enqueue":
		id = len(q.tickets) + 1
		q.tickets = append(q.tickets, Ticket{ID: id, Borrower: a.Borrower, Items: a.Items, CreatedMS: e.AtMS})
		q.transition(&q.tickets[id-1], waiting)
	case "collect":
		q.transition(&q.tickets[id-1], out)
	case "return":
		q.transition(&q.tickets[id-1], returned)
	case "cancel":
		q.transition(&q.tickets[id-1], cancelled)
	}
	q.schedule()
	if id == 0 {
		return Receipt{}
	}
	r := Receipt{e.Revision, q.tickets[id-1].clone()}
	q.replies[e.KeyHash] = response{a.fingerprint(), r}
	return r
}

func (q *queue) replay(e Entry) error {
	if e.Revision != q.revision+1 || e.AtMS < q.lastMS || e.AtMS > 1<<60 {
		return errors.New("invalid journal sequence or timestamp")
	}
	if e.Action.Kind == "expire" {
		if !q.due(e.AtMS) || e.KeyHash != "" || e.Action.Target != 0 || e.Action.Borrower != "" || len(e.Action.Items) != 0 {
			return errors.New("unexpected expiry")
		}
	} else {
		_, duplicate := q.replies[e.KeyHash]
		_, err := hex.DecodeString(e.KeyHash)
		if len(e.KeyHash) != 64 || err != nil || duplicate || q.due(e.AtMS) {
			return errors.New("inconsistent journal key or expiry order")
		}
		a, err := q.normalize(e.Action)
		if err != nil || q.validate(a) != nil || a.fingerprint() != e.Action.fingerprint() {
			return errors.New("invalid journal transition")
		}
	}
	q.apply(e)
	return nil
}
