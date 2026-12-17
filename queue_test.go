package main

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"
)

const start int64 = 1_800_000_000_000

func testPolicy() Policy {
	p, err := newPolicy([]string{"mic", "camera", "light", "tripod"}, 5000)
	if err != nil {
		panic(err)
	}
	return p
}

func fixture() (*engine, *int64) {
	now := start
	return newEngine(newQueue(testPolicy()), nil, func() time.Time { return time.UnixMilli(now) }), &now
}

func request(name string, items ...string) Action {
	return Action{Kind: "enqueue", Borrower: name, Items: items}
}

func execute(t *testing.T, s *engine, key string, a Action) Receipt {
	t.Helper()
	r, dup, err := s.Execute(key, a)
	if err != nil || dup {
		t.Fatalf("%s returned replay=%v, %v", key, dup, err)
	}
	return r
}

func snapshot(t *testing.T, s *engine) Snapshot {
	t.Helper()
	view, _, err := s.Observe()
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func statuses(t *testing.T, s *engine, want ...string) {
	t.Helper()
	got := []string{}
	for _, ticket := range snapshot(t, s).Tickets {
		got = append(got, ticket.Status)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("states %v, expected %v", got, want)
	}
}

func TestOverlapFairnessAndDisjointProgress(t *testing.T) {
	s, _ := fixture()
	execute(t, s, "a", request("A", "camera"))
	execute(t, s, "pickup", Action{Kind: "collect", Target: 1})
	execute(t, s, "b", request("B", "camera", "mic"))
	r := execute(t, s, "c", request("C", "mic"))
	if !reflect.DeepEqual(r.Ticket.BlockedBy, []Blocker{{"mic", 2, waiting}}) {
		t.Fatal("a younger mic-only request must see the earlier bundle")
	}
	execute(t, s, "d", request("D", "light"))
	statuses(t, s, out, waiting, waiting, held)
	execute(t, s, "released", Action{Kind: "return", Target: 1})
	statuses(t, s, returned, held, waiting, held)
	execute(t, s, "cancel", Action{Kind: "cancel", Target: 2})
	statuses(t, s, returned, cancelled, held, held)
}

func TestTransitiveClaimsAndCancellation(t *testing.T) {
	s, _ := fixture()
	for i, items := range [][]string{{"camera"}, {"camera", "mic"}, {"mic", "light"}, {"light"}, {"tripod"}} {
		execute(t, s, fmt.Sprint(i), request("A", items...))
	}
	statuses(t, s, held, waiting, waiting, waiting, held)
	execute(t, s, "remove", Action{Kind: "cancel", Target: 2})
	statuses(t, s, held, cancelled, held, waiting, held)
}

func TestExpiryBoundaryAndAtomicPromotion(t *testing.T) {
	s, clock := fixture()
	execute(t, s, "a", request("A", "camera"))
	execute(t, s, "b", request("B", "mic"))
	execute(t, s, "c", request("C", "mic", "camera"))
	*clock += 4999
	statuses(t, s, held, held, waiting)
	*clock++
	if _, _, err := s.Execute("late", Action{Kind: "collect", Target: 1}); !errors.Is(err, errConflict) {
		t.Fatal(err)
	}
	statuses(t, s, expired, expired, held)
	v := snapshot(t, s)
	if v.Revision != 4 || v.Tickets[2].DeadlineMS != start+10000 {
		t.Fatal(v)
	}
	if err := s.Tick(); err != nil || snapshot(t, s).Revision != 4 {
		t.Fatal("empty ticks must not append")
	}
}

func TestOutNeverExpires(t *testing.T) {
	s, clock := fixture()
	execute(t, s, "a", request("A", "light"))
	execute(t, s, "b", Action{Kind: "collect", Target: 1})
	*clock += 86400000
	statuses(t, s, out)
	for _, kind := range []string{"collect", "cancel"} {
		if _, _, err := s.Execute("unused", Action{Kind: kind, Target: 1}); !errors.Is(err, errConflict) {
			t.Fatal(err)
		}
	}
	execute(t, s, "unused", Action{Kind: "return", Target: 1})
	statuses(t, s, returned)
}

func TestReceiptIsImmutableAndKeysUseCanonicalItems(t *testing.T) {
	s, clock := fixture()
	a := request(" A ", "mic", "camera")
	r := execute(t, s, "first", a)
	a.Items[0] = "light"
	r.Ticket.Items[0] = "light"
	*clock += 6000
	r2, replay, err := s.Execute("first", request("A", "camera", "mic"))
	if err != nil || !replay || r2.Ticket.Status != held || r2.Ticket.Items[0] != "camera" || r2.Revision != 1 {
		t.Fatal(r2, err)
	}
	statuses(t, s, expired)
	if _, _, err = s.Execute("first", request("Z", "camera")); !errors.Is(err, errConflict) {
		t.Fatal(err)
	}
	v := snapshot(t, s)
	v.Policy.Items[0] = "tampered"
	v.Recent[0].Status = "tampered"
	v.Tickets[0].Items[0] = "tampered"
	restored := snapshot(t, s)
	if restored.Policy.Items[0] != "camera" || restored.Recent[0].Status != "waiting" || restored.Tickets[0].Items[0] != "camera" {
		t.Fatal("snapshot aliasing")
	}
}

func TestInputValidation(t *testing.T) {
	for _, items := range [][]string{nil, {"A"}, {"mic", "mic"}, {""}} {
		if _, err := newPolicy(items, 5000); err == nil {
			t.Fatal(items)
		}
	}
	s, _ := fixture()
	for _, a := range []Action{request("no items"), request("bad", "mic", "mic"), request("bad", "x"),
		request("x\ny", "mic"), request(" ", "light"), {Kind: "expire"}, {Kind: "collect", Target: -2}} {
		if _, _, err := s.Execute("a", a); !errors.Is(err, errInput) {
			t.Fatalf("%v: %v", a, err)
		}
	}
	if _, _, err := s.Execute("no space", request("a", "mic")); !errors.Is(err, errInput) {
		t.Fatal(err)
	}
	if _, _, err := s.Execute("x", Action{Kind: "collect", Target: 9}); !errors.Is(err, errMissing) {
		t.Fatal(err)
	}
	if snapshot(t, s).Revision != 0 {
		t.Fatal("rejected request modified the queue")
	}
}

func TestConcurrentReservations(t *testing.T) {
	for _, sameKey := range []bool{true, false} {
		s, _ := fixture()
		const clients = 96
		var wg sync.WaitGroup
		wg.Add(clients)
		for i := 0; i < clients; i++ {
			go func(n int) {
				defer wg.Done()
				if sameKey {
					n = 0
				}
				if _, _, err := s.Execute(fmt.Sprint(n), request("desk", "camera", "mic")); err != nil {
					t.Error(err)
				}
				if _, _, err := s.Observe(); err != nil {
					t.Error(err)
				}
			}(i)
		}
		wg.Wait()
		v := snapshot(t, s)
		expected := clients
		if sameKey {
			expected = 1
		}
		if len(v.Tickets) != expected || v.Tickets[0].Status != held {
			t.Fatalf("unexpected result: %v", v)
		}
		for _, ticket := range v.Tickets[1:] {
			if ticket.Status != waiting {
				t.Fatal("double grant")
			}
		}
	}
}

func TestWatchDoesNotMissChanges(t *testing.T) {
	s, _ := fixture()
	v, ch, err := s.Observe()
	if err != nil || v.Revision != 0 {
		t.Fatal(v, err)
	}
	execute(t, s, "first", request("A", "mic"))
	select {
	case <-ch:
	default:
		t.Fatal("waiter missed notification")
	}
	_, next, _ := s.Observe()
	_, _, _ = s.Execute("first", request("A", "mic"))
	select {
	case <-next:
		t.Fatal("replay woke observers")
	default:
	}
}

// An independent, intentionally quadratic oracle checks that every waiting
// ticket intersects a live loan or a strictly earlier waiting ticket.
func TestRandomSchedules(t *testing.T) {
	const seed = 8293
	rng := rand.New(rand.NewSource(seed))
	s, now := fixture()
	for step := 0; step < 800; step++ {
		*now += int64(rng.Intn(1300))
		v := snapshot(t, s)
		a := Action{}
		if len(v.Tickets) == 0 || rng.Intn(3) == 0 {
			subset := rng.Perm(4)[:1+rng.Intn(3)]
			var items []string
			for _, j := range subset {
				items = append(items, v.Policy.Items[j])
			}
			a = request("Random", items...)
		} else {
			var live []Ticket
			for _, item := range v.Tickets {
				if item.Status == held || item.Status == waiting || item.Status == out {
					live = append(live, item)
				}
			}
			if len(live) == 0 {
				continue
			}
			pick := live[rng.Intn(len(live))]
			a = Action{Target: pick.ID, Kind: "cancel"}
			if pick.Status == held && rng.Intn(2) == 0 {
				a.Kind = "collect"
			}
			if pick.Status == out {
				a.Kind = "return"
			}
		}
		execute(t, s, fmt.Sprint(step), a)
		v = snapshot(t, s)
		owners := map[string]int{}
		for _, entry := range v.Tickets {
			if entry.Status != held && entry.Status != out {
				continue
			}
			for _, item := range entry.Items {
				if owners[item] != 0 {
					t.Fatalf("step %d: %s held twice", step, item)
				}
				owners[item] = entry.ID
			}
		}
		for i, entry := range v.Tickets {
			if entry.Status != waiting {
				continue
			}
			blocked := false
			for _, item := range entry.Items {
				if owners[item] != 0 {
					if owners[item] > entry.ID {
						t.Fatalf("step %d: younger ticket jumped %s", step, item)
					}
					blocked = true
				}
				for _, older := range v.Tickets[:i] {
					if older.Status == waiting && slices.Contains(older.Items, item) {
						blocked = true
						break
					}
				}
			}
			if !blocked || len(entry.BlockedBy) == 0 {
				t.Fatalf("step %d: idle eligible ticket", step)
			}
		}
	}
}
