package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

type journalHeader struct {
	Format int    `json:"format"`
	Policy Policy `json:"policy"`
}

type journal struct {
	f             *os.File
	repairedBytes int64
}

// Each complete record is SHA-256, one space, canonical JSON and a newline.
// Checksums detect accidental damage. They do not authenticate a hostile writer.
func (j *journal) Append(record any) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	line := append([]byte(digest(string(data))+" "), data...)
	line = append(line, '\n')
	if _, err = j.f.Write(line); err != nil {
		return err
	}
	return j.f.Sync()
}

func (j *journal) Close() error { return j.f.Close() }

func openJournal(name string, policy Policy) (*journal, *queue, error) {
	f, err := openExclusive(name)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot open journal for a single writer: %w", err)
	}
	j := &journal{f: f}
	q := newQueue(policy)
	if err = j.recover(q); err != nil {
		f.Close()
		return nil, nil, err
	}
	return j, q, nil
}

func (j *journal) recover(q *queue) error {
	reader := bufio.NewReaderSize(j.f, 64*1024)
	offset := int64(0)
	for n := 1; ; n++ {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			// Only a torn final append following a valid header is repairable.
			// Never truncate an unrecognised file or a bad complete record.
			if len(line) != 0 {
				if offset == 0 {
					return errors.New("incomplete journal header")
				}
				j.repairedBytes = int64(len(line))
				if err = j.f.Truncate(offset); err != nil {
					return err
				}
				if err = j.f.Sync(); err != nil {
					return err
				}
			}
			if _, err = j.f.Seek(offset, io.SeekStart); err != nil {
				return err
			}
			if offset == 0 {
				return j.Append(journalHeader{1, q.policy})
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("journal line %d: %w", n, err)
		}
		sum, raw, ok := bytes.Cut(line[:len(line)-1], []byte{' '})
		if !ok || digest(string(raw)) != string(sum) {
			return fmt.Errorf("journal checksum mismatch at line %d", n)
		}
		if n == 1 {
			var header journalHeader
			if json.Unmarshal(raw, &header) != nil || header.Format != 1 ||
				!slices.Equal(header.Policy.Items, q.policy.Items) || header.Policy.HoldMS != q.policy.HoldMS {
				return errors.New("journal format, inventory or hold duration mismatch")
			}
		} else {
			var e Entry
			if err = json.Unmarshal(raw, &e); err != nil {
				return fmt.Errorf("journal line %d: %w", n, err)
			}
			if err = q.replay(e); err != nil {
				return fmt.Errorf("journal line %d: %w", n, err)
			}
		}
		offset += int64(len(line))
	}
}
