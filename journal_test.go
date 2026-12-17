package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func journalFixture(t *testing.T, path string, clock *int64) (*engine, *journal) {
	t.Helper()
	j, q, err := openJournal(path, testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	return newEngine(q, j, func() time.Time { return time.UnixMilli(*clock) }), j
}

func TestDurableRecoveryAndOriginalReceipt(t *testing.T) {
	file := filepath.Join(t.TempDir(), "desk.log")
	now := start
	s, j := journalFixture(t, file, &now)
	r := execute(t, s, "unique-key", request("Lin", "camera", "mic"))
	execute(t, s, "another", request("Bo", "mic"))
	now += 5000
	expected := snapshot(t, s)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(file)
	if bytes.Contains(raw, []byte("unique-key")) {
		t.Fatal("raw idempotency key on disk")
	}
	restored, _ := journalFixture(t, file, &now)
	if got := snapshot(t, restored); !reflect.DeepEqual(got, expected) {
		t.Fatal(got, expected)
	}
	copy, replayed, err := restored.Execute("unique-key", request("Lin", "mic", "camera"))
	if !replayed || err != nil || !reflect.DeepEqual(copy, r) {
		t.Fatal(copy, replayed, err)
	}
	now += 5000
	statuses(t, restored, expired, expired)
}

func TestExclusiveWriterAndPolicyCheck(t *testing.T) {
	file := filepath.Join(t.TempDir(), "desk.log")
	now := start
	_, j := journalFixture(t, file, &now)
	if other, _, err := openJournal(file, testPolicy()); err == nil {
		other.Close()
		t.Fatal("second writer acquired journal")
	}
	j.Close()
	p := testPolicy()
	p.HoldMS++
	if other, _, err := openJournal(file, p); err == nil {
		other.Close()
		t.Fatal("journal accepted different policy")
	}
}

func appendTail(t *testing.T, file, tail string) {
	t.Helper()
	f, err := os.OpenFile(file, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteString(tail); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTornTailRecoversAndContinues(t *testing.T) {
	file := filepath.Join(t.TempDir(), "desk.log")
	now := start
	s, j := journalFixture(t, file, &now)
	execute(t, s, "a", request("A", "mic"))
	j.Close()
	appendTail(t, file, "torn")
	now += 6000
	s, j = journalFixture(t, file, &now)
	if j.repairedBytes != 4 {
		t.Fatal(j.repairedBytes)
	}
	statuses(t, s, expired)
	execute(t, s, "b", request("B", "mic"))
	j.Close()
	s, _ = journalFixture(t, file, &now)
	statuses(t, s, expired, held)
}

func TestBadRecordsAreNeverSilentlyDropped(t *testing.T) {
	for _, tail := range []string{"wrong checksum\n", digest("{}") + " {}\n"} {
		file := filepath.Join(t.TempDir(), "desk.log")
		now := start
		_, j := journalFixture(t, file, &now)
		j.Close()
		appendTail(t, file, tail)
		before, _ := os.ReadFile(file)
		if _, _, err := openJournal(file, testPolicy()); err == nil {
			t.Fatal("accepted corrupt record")
		}
		after, _ := os.ReadFile(file)
		if !bytes.Equal(before, after) {
			t.Fatal("corrupt complete records must be preserved")
		}
	}
}

func TestUnknownFileNotTruncated(t *testing.T) {
	file := filepath.Join(t.TempDir(), "notes")
	if err := os.WriteFile(file, []byte("personal notes"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openJournal(file, testPolicy()); err == nil {
		t.Fatal("accepted arbitrary file")
	}
	raw, _ := os.ReadFile(file)
	if string(raw) != "personal notes" {
		t.Fatal("file changed")
	}
}

type brokenWriter struct{ calls int }

func (w *brokenWriter) Append(any) error {
	w.calls++
	return errors.New("simulated disk error")
}

func TestDiskFailureFreezesQueue(t *testing.T) {
	s, _ := fixture()
	writer := &brokenWriter{}
	s.log = writer
	for i := 0; i < 2; i++ {
		_, _, err := s.Execute("attempt", request("A", "mic"))
		if !errors.Is(err, errUnavailable) {
			t.Fatal(err)
		}
	}
	if s.q.revision != 0 || len(s.q.tickets) != 0 || writer.calls != 1 {
		t.Fatal("mutation after ambiguous append")
	}
	if _, _, err := s.Observe(); !errors.Is(err, errUnavailable) {
		t.Fatal(err)
	}
}
