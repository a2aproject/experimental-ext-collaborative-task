// Copyright 2026 The A2A Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

// collabTaskExt is the URI of the collaborative task extension. The visibility
// of a session travels under this key (spec Section 8.3).
const collabTaskExt = "https://a2a-protocol.org/extensions/collaborative-task/v1"

// Visibility says who can read the session record (spec Section 8.3).
type Visibility string

const (
	VisibilityPrivate    Visibility = "private"
	VisibilityObservable Visibility = "observable"
	VisibilityPublished  Visibility = "published"
)

func parseVisibility(s string) (Visibility, error) {
	switch v := Visibility(s); v {
	case VisibilityPrivate, VisibilityObservable, VisibilityPublished:
		return v, nil
	default:
		return "", fmt.Errorf(`visibility must be "private", "observable" or "published", not %q`, s)
	}
}

// Entry is one entry of the session record (spec Section 8.1).
type Entry struct {
	Seq    int64           `json:"seq"`
	Time   string          `json:"time"`
	Sender string          `json:"message-sender"`
	Item   json.RawMessage `json:"item"`
}

var errRecordClosed = errors.New("session record is closed")

// Record is the session record: one ordered, append-only list of entries for the
// whole session. Each item is encoded when it is added, so a later change to the
// value that was passed in cannot change the entry.
type Record struct {
	mu      sync.Mutex
	entries []Entry
	changed chan struct{} // closed and replaced on every change
	closed  bool
	relayID string
	copyTo  io.Writer // optional JSON Lines copy of every entry (--record)
	now     func() time.Time
}

// NewRecord returns an empty record. relayID is the message-sender of the
// relay's own notes. If copyTo is not nil, every entry is also written to it as
// one JSON line.
func NewRecord(relayID string, copyTo io.Writer) *Record {
	return &Record{changed: make(chan struct{}), relayID: relayID, copyTo: copyTo, now: time.Now}
}

// Add appends an entry for an item that the relay received from sender and
// delivers to the session.
func (r *Record) Add(sender string, item any) (Entry, error) {
	b, err := json.Marshal(item)
	if err != nil {
		return Entry{}, fmt.Errorf("encode item from %s: %w", sender, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Entry{}, errRecordClosed
	}
	e := Entry{
		Seq:    int64(len(r.entries)) + 1,
		Time:   r.now().UTC().Format(time.RFC3339Nano),
		Sender: sender,
		Item:   b,
	}
	r.entries = append(r.entries, e)
	if r.copyTo != nil {
		if line, err := json.Marshal(e); err == nil {
			_, _ = r.copyTo.Write(append(line, '\n'))
		}
	}
	close(r.changed)
	r.changed = make(chan struct{})
	return e, nil
}

// Note appends a note of the relay itself, for example that an agent left.
func (r *Record) Note(text string) (Entry, error) {
	return r.Add(r.relayID, text)
}

// After returns the entries with a seq greater than after, a channel that is
// closed at the next change, and whether the record is closed (no more entries
// will come).
func (r *Record) After(after int64) ([]Entry, <-chan struct{}, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if after < 0 {
		after = 0
	}
	var out []Entry
	if after < int64(len(r.entries)) {
		out = append(out, r.entries[after:]...)
	}
	return out, r.changed, r.closed
}

// Close marks the end of the session. Observers that follow the record get the
// remaining entries and then the end of the stream.
func (r *Record) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.closed = true
	close(r.changed)
	r.changed = make(chan struct{})
}

// withVisibility returns a copy of msg whose metadata tells the agent the
// visibility of the session, under the key of this extension (spec Section 8.3).
// The relay puts it on the first message that it sends to each agent.
func withVisibility(msg *a2a.Message, v Visibility) *a2a.Message {
	cp := *msg
	meta := make(map[string]any, len(msg.Metadata)+1)
	for k, val := range msg.Metadata {
		meta[k] = val
	}
	ext, _ := meta[collabTaskExt].(map[string]any)
	extCopy := make(map[string]any, len(ext)+1)
	for k, val := range ext {
		extCopy[k] = val
	}
	extCopy["visibility"] = string(v)
	meta[collabTaskExt] = extCopy
	cp.Metadata = meta
	return &cp
}
