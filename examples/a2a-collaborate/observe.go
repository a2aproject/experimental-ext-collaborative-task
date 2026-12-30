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
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
)

// observerServer lets the observers that the client allowed read the session
// record over HTTP (spec Section 8.2). How a reader gets the record is defined by
// the binding; this example uses one read-only endpoint:
//
//	GET /record?after=N[&follow=1]
//	Authorization: Bearer <token>
//
// The answer is JSON Lines (one Entry per line) with the entries after seq N, in
// seq order. With follow=1 the stream stays open and sends each new entry as it
// is added, until the session ends. After a lost connection, the observer asks
// again with after=<last seq it received>, so it gets every entry exactly once.
// There is no way to send anything into the session from here.
type observerServer struct {
	rec        *Record
	visibility Visibility
	observers  []observer
}

type observer struct {
	name  string
	token string
}

func (s *observerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/record" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "observers can only read the session record", http.StatusMethodNotAllowed)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="session-record"`)
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return
	}
	if s.visibility == VisibilityPrivate || s.observerFor(token) == "" {
		http.Error(w, "not an allowed observer of this session", http.StatusForbidden)
		return
	}
	after, err := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	if r.URL.Query().Get("after") == "" {
		after, err = 0, nil
	}
	if err != nil || after < 0 {
		http.Error(w, "after must be a seq (0 or more)", http.StatusBadRequest)
		return
	}
	follow := r.URL.Query().Get("follow") == "1" || r.URL.Query().Get("follow") == "true"

	w.Header().Set("Content-Type", "application/jsonl")
	w.Header().Set("Cache-Control", "no-store")
	// Lets a program that copies the record know whether it may (spec Section 8.3).
	w.Header().Set("A2A-Session-Visibility", string(s.visibility))
	flusher, _ := w.(http.Flusher)
	enc := json.NewEncoder(w)
	for {
		entries, changed, closed := s.rec.After(after)
		for _, e := range entries {
			if err := enc.Encode(e); err != nil {
				return
			}
			after = e.Seq
		}
		if flusher != nil {
			flusher.Flush()
		}
		if !follow || closed {
			return
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

// observerFor returns the name of the observer with this token, or "".
func (s *observerServer) observerFor(token string) string {
	name := ""
	for _, o := range s.observers {
		if subtle.ConstantTimeCompare([]byte(o.token), []byte(token)) == 1 {
			name = o.name
		}
	}
	return name
}

// loadObservers reads the observers that the client allows, one per line as
// "<name> <token>". Blank lines and lines starting with # are ignored. Tokens
// live in a file, not in flags, so that they do not show up in process lists.
func loadObservers(path string) ([]observer, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []observer
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s line %d: want \"<name> <token>\"", path, n)
		}
		out = append(out, observer{name: fields[0], token: fields[1]})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s lists no observers", path)
	}
	return out, nil
}
