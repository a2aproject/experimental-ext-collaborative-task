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
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

func TestRecordSeqAndOrder(t *testing.T) {
	var copyTo bytes.Buffer
	rec := NewRecord("relay", &copyTo)
	for i, s := range []string{"client", "AgentA", "AgentB"} {
		e, err := rec.Add(s, map[string]any{"n": i})
		if err != nil {
			t.Fatal(err)
		}
		if e.Seq != int64(i+1) {
			t.Fatalf("entry %d has seq %d, want %d", i, e.Seq, i+1)
		}
		if _, err := time.Parse(time.RFC3339Nano, e.Time); err != nil || !strings.HasSuffix(e.Time, "Z") {
			t.Fatalf("time %q is not RFC 3339 in UTC", e.Time)
		}
	}
	note, _ := rec.Note("AgentB left the session")
	if note.Sender != "relay" || string(note.Item) != `"AgentB left the session"` {
		t.Fatalf("note = %+v, want the relay as sender and the text as item", note)
	}
	got, _, closed := rec.After(1)
	if closed || len(got) != 3 || got[0].Seq != 2 || got[2].Seq != 4 {
		t.Fatalf("After(1) = %d entries starting at %v, closed=%v; want seq 2..4", len(got), got, closed)
	}
	if lines := strings.Count(copyTo.String(), "\n"); lines != 4 {
		t.Fatalf("--record copy has %d lines, want 4", lines)
	}
}

func TestRecordEntriesDoNotChange(t *testing.T) {
	rec := NewRecord("relay", nil)
	item := map[string]any{"text": "before"}
	_, _ = rec.Add("AgentA", item)
	item["text"] = "after" // the sender's value changes later
	got, _, _ := rec.After(0)
	if string(got[0].Item) != `{"text":"before"}` {
		t.Fatalf("entry changed with its source: %s", got[0].Item)
	}
	got[0].Sender = "someone else" // a reader changes its copy
	again, _, _ := rec.After(0)
	if again[0].Sender != "AgentA" {
		t.Fatal("a reader could change an entry of the record")
	}
}

func TestRecordClose(t *testing.T) {
	rec := NewRecord("relay", nil)
	_, _ = rec.Add("client", "hi")
	_, changed, _ := rec.After(1)
	rec.Close()
	select {
	case <-changed:
	case <-time.After(time.Second):
		t.Fatal("Close did not wake followers")
	}
	if _, err := rec.Add("AgentA", "late"); err != errRecordClosed {
		t.Fatalf("Add after Close: err = %v, want errRecordClosed", err)
	}
	if _, _, closed := rec.After(0); !closed {
		t.Fatal("record not reported closed")
	}
}

func TestWithVisibility(t *testing.T) {
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	msg.Metadata = map[string]any{sharedTaskExt: map[string]any{"message-sender": "client"}}
	out := withVisibility(msg, VisibilityPublished)
	ext, _ := out.Metadata[collabTaskExt].(map[string]any)
	if ext["visibility"] != "published" {
		t.Fatalf("visibility metadata = %v", out.Metadata)
	}
	if _, ok := msg.Metadata[collabTaskExt]; ok {
		t.Fatal("withVisibility changed the message it was given")
	}
	if s, _ := out.Metadata[sharedTaskExt].(map[string]any); s["message-sender"] != "client" {
		t.Fatal("withVisibility dropped message-sender")
	}
}

func TestParseVisibility(t *testing.T) {
	for _, ok := range []string{"private", "observable", "published"} {
		if _, err := parseVisibility(ok); err != nil {
			t.Errorf("parseVisibility(%q): %v", ok, err)
		}
	}
	if _, err := parseVisibility("public"); err == nil {
		t.Error(`parseVisibility("public") should fail`)
	}
}

func newObserverTestServer(t *testing.T, v Visibility) (*Record, *httptest.Server) {
	t.Helper()
	rec := NewRecord("relay", nil)
	srv := httptest.NewServer(&observerServer{rec: rec, visibility: v, observers: []observer{{name: "team", token: "s3cret"}}})
	t.Cleanup(srv.Close)
	return rec, srv
}

func get(t *testing.T, url, token string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestObserverAccess(t *testing.T) {
	_, srv := newObserverTestServer(t, VisibilityObservable)
	for _, c := range []struct {
		token string
		want  int
	}{{"", http.StatusUnauthorized}, {"wrong", http.StatusForbidden}, {"s3cret", http.StatusOK}} {
		resp := get(t, srv.URL+"/record", c.token)
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("token %q: status %d, want %d", c.token, resp.StatusCode, c.want)
		}
	}
	// Observers send nothing into the session.
	resp, err := http.Post(srv.URL+"/record", "application/json", strings.NewReader(`{"text":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST: status %d, want 405", resp.StatusCode)
	}

	_, private := newObserverTestServer(t, VisibilityPrivate)
	resp = get(t, private.URL+"/record", "s3cret")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("private session: status %d, want 403 even for a listed observer", resp.StatusCode)
	}
}

func readEntries(t *testing.T, resp *http.Response, n int) []Entry {
	t.Helper()
	var out []Entry
	sc := bufio.NewScanner(resp.Body)
	for len(out) < n && sc.Scan() {
		var e Entry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			t.Fatalf("bad line %q: %v", sc.Text(), err)
		}
		out = append(out, e)
	}
	return out
}

func TestObserverFollowAndResume(t *testing.T) {
	rec, srv := newObserverTestServer(t, VisibilityPublished)
	_, _ = rec.Add("client", "first")

	resp := get(t, srv.URL+"/record?after=0&follow=1", "s3cret")
	defer resp.Body.Close()
	if v := resp.Header.Get("A2A-Session-Visibility"); v != "published" {
		t.Fatalf("visibility header = %q", v)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, _ = rec.Add("AgentA", "second")
		_, _ = rec.Add("AgentB", "third")
		rec.Close()
	}()
	got := readEntries(t, resp, 10) // stops when the stream ends at Close
	if len(got) != 3 {
		t.Fatalf("followed %d entries, want 3: %+v", len(got), got)
	}
	for i, e := range got {
		if e.Seq != int64(i+1) {
			t.Fatalf("entry %d has seq %d: not each entry once, in order", i, e.Seq)
		}
	}

	// After a gap the observer asks for what came after the last seq it has.
	resp2 := get(t, srv.URL+"/record?after=2", "s3cret")
	defer resp2.Body.Close()
	rest := readEntries(t, resp2, 10)
	if len(rest) != 1 || rest[0].Seq != 3 {
		t.Fatalf("resume after 2 = %+v, want only seq 3", rest)
	}
	bad := get(t, srv.URL+"/record?after=-1", "s3cret")
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Errorf("after=-1: status %d, want 400", bad.StatusCode)
	}
}

func TestLoadObservers(t *testing.T) {
	p := filepath.Join(t.TempDir(), "observers")
	_ = os.WriteFile(p, []byte("# team\nteam-copier abc123\n\nreviewer def456\n"), 0o600)
	obs, err := loadObservers(p)
	if err != nil || len(obs) != 2 || obs[1].name != "reviewer" {
		t.Fatalf("loadObservers = %+v, %v", obs, err)
	}
	_ = os.WriteFile(p, []byte("only-a-name\n"), 0o600)
	if _, err := loadObservers(p); err == nil {
		t.Fatal("a line without a token should fail")
	}
}
