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

// Tests for joining an active session (Section 4.4, #4). Agents are scripted
// (no LLM, no API key) and run in-process over gRPC.

import (
	"context"
	"fmt"
	"iter"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// scriptedAgent: starts its task, says one line, then collects what it is sent.
type scriptedAgent struct {
	name    string
	handler *inboxHandler
	mu      sync.Mutex
	first   *a2a.Message
	got     []*a2a.Message
}

func (a *scriptedAgent) Execute(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		a.mu.Lock()
		a.first = execCtx.Message
		a.mu.Unlock()
		inbox := make(chan *a2a.Message, 256)
		a.handler.register(execCtx.TaskID, inbox)
		if !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
			return
		}
		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateWorking, a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("hello from "+a.name))), nil) {
			return
		}
		for {
			select {
			case m := <-inbox:
				a.mu.Lock()
				a.got = append(a.got, m)
				a.mu.Unlock()
			case <-ctx.Done():
				return
			}
		}
	}
}

func (a *scriptedAgent) Cancel(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCanceled, nil), nil)
	}
}

type inboxHandler struct {
	a2asrv.RequestHandler
	mu      sync.Mutex
	inboxes map[a2a.TaskID]chan *a2a.Message
}

func (h *inboxHandler) register(id a2a.TaskID, inbox chan *a2a.Message) {
	h.mu.Lock()
	h.inboxes[id] = inbox
	h.mu.Unlock()
}

func (h *inboxHandler) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	h.mu.Lock()
	inbox, ok := h.inboxes[req.Message.TaskID]
	h.mu.Unlock()
	if ok {
		inbox <- req.Message
		return h.RequestHandler.GetTask(ctx, &a2a.GetTaskRequest{ID: req.Message.TaskID})
	}
	return h.RequestHandler.SendMessage(ctx, req)
}

func startAgent(t *testing.T, name string) (*scriptedAgent, *agentClient) {
	t.Helper()
	h := &inboxHandler{inboxes: map[a2a.TaskID]chan *a2a.Message{}}
	ag := &scriptedAgent{name: name, handler: h}
	h.RequestHandler = a2asrv.NewHandler(ag)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	a2agrpc.NewHandler(h).RegisterWith(s)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	card := &a2a.AgentCard{Name: name, SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(lis.Addr().String(), a2a.TransportProtocolGRPC)}, Capabilities: a2a.AgentCapabilities{Streaming: true}}
	c, err := a2aclient.NewFromCard(context.Background(), card, a2agrpc.WithGRPCTransport(grpc.WithTransportCredentials(insecure.NewCredentials())))
	if err != nil {
		t.Fatal(err)
	}
	return ag, &agentClient{name: name, client: c, wake: make(chan struct{}, 1), taskReady: make(chan struct{}), lateJoin: true}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (a *scriptedAgent) count() int { a.mu.Lock(); defer a.mu.Unlock(); return len(a.got) }

// history returns the join message's history part of the agent's first message.
func history(t *testing.T, m *a2a.Message) (items []map[string]any, omitted int) {
	t.Helper()
	if m == nil || len(m.Parts) != 1 || m.Parts[0].MediaType != historyMediaType {
		t.Fatalf("first message is not a join message: %+v", m)
	}
	v, _ := m.Parts[0].Content.(a2a.Data).Value.(map[string]any)
	raw, _ := v["messages"].([]any)
	for _, x := range raw {
		items = append(items, x.(map[string]any))
	}
	o, ok := v["omitted"].(float64)
	if !ok {
		t.Fatalf("omitted missing or not a number: %v", v["omitted"])
	}
	return items, int(o)
}

func sender(meta map[string]any) string {
	ext, _ := meta[sharedTaskExt].(map[string]any)
	s, _ := ext["message-sender"].(string)
	return s
}

func isTaskItem(item map[string]any) bool {
	parts, _ := item["parts"].([]any)
	if len(parts) != 1 {
		return false
	}
	p, _ := parts[0].(map[string]any)
	return p["mediaType"] == taskMediaType || p["media_type"] == taskMediaType
}

func textOf(item map[string]any) string {
	parts, _ := item["parts"].([]any)
	for _, p := range parts {
		pm, _ := p.(map[string]any)
		if s, ok := pm["text"].(string); ok {
			return s
		}
	}
	return ""
}

// session: A and B, the client said m1, and both agents heard each other.
func session(t *testing.T) (*Relay, *scriptedAgent, *scriptedAgent, chan struct{}) {
	t.Helper()
	a, ca := startAgent(t, "AgentA")
	b, cb := startAgent(t, "AgentB")
	r := NewRelay(context.Background(), []*agentClient{ca, cb}, false, "text")
	done := make(chan struct{})
	go func() { r.Run("m1", nil); close(done) }()
	waitFor(t, "A and B to hear each other", func() bool { return a.count() >= 2 && b.count() >= 2 })
	return r, a, b, done
}

func TestJoinAll(t *testing.T) {
	r, a, b, done := session(t)
	defer func() { r.cancel(); <-done }()
	c, cc := startAgent(t, "AgentC")
	sent, omitted := r.Join(cc, -1)
	waitFor(t, "C's join message", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.first != nil })

	if s := sender(c.first.Metadata); s != "client" {
		t.Errorf("join message-sender = %q, want the client", s)
	}
	items, om := history(t, c.first)
	earlier, tasks := 0, 0
	for _, it := range items {
		if it["taskId"] != nil || it["contextId"] != nil || it["task_id"] != nil || it["context_id"] != nil {
			t.Errorf("history item has a task or context ID: %v", it)
		}
		if isTaskItem(it) {
			tasks++
			p := it["parts"].([]any)[0].(map[string]any)
			task, _ := p["data"].(map[string]any)
			for _, k := range []string{"history", "artifacts", "timeline"} {
				if _, ok := task[k]; ok {
					t.Errorf("Task item still has %q", k)
				}
			}
		} else {
			earlier++
		}
	}
	// Earlier items: m1, A's line, B's line. Task items: A and B.
	if earlier != 3 || tasks != 2 || om != 0 || sent != 3 || omitted != 0 {
		t.Errorf("all: %d earlier + %d Task items, omitted %d (Join said %d/%d); want 3 + 2, omitted 0", earlier, tasks, om, sent, omitted)
	}
	if textOf(items[0]) != "m1" {
		t.Errorf("first history item = %v, want m1 (delivery order)", items[0])
	}

	// Live after the join: m5 reaches C once; A and B learn that C joined.
	r.Broadcast("m5")
	waitFor(t, "m5 at C", func() bool { return c.count() >= 1 })
	waitFor(t, "Task C at A and B", func() bool { return a.count() >= 4 && b.count() >= 4 })
	c.mu.Lock()
	live := 0
	for _, m := range c.got {
		if extractMessageText(m) == "m5" {
			live++
		}
	}
	c.mu.Unlock()
	if live != 1 {
		t.Errorf("C got m5 %d times live, want 1", live)
	}
	for _, ag := range []*scriptedAgent{a, b} {
		ag.mu.Lock()
		for _, m := range ag.got {
			if sender(m.Metadata) == "AgentC" && len(m.Parts) == 1 && m.Parts[0].MediaType == taskMediaType {
				task, _ := m.Parts[0].Content.(a2a.Data).Value.(map[string]any)
				if _, ok := task["history"]; ok {
					t.Errorf("%s got Task C with its history (it holds the join message)", ag.name)
				}
			}
		}
		ag.mu.Unlock()
	}
}

func TestJoinLastAndNone(t *testing.T) {
	for _, c := range []struct {
		keep, wantEarlier, wantOmitted int
	}{{1, 1, 2}, {0, 0, 3}, {10, 3, 0}} {
		t.Run(fmt.Sprintf("keep=%d", c.keep), func(t *testing.T) {
			r, _, _, done := session(t)
			defer func() { r.cancel(); <-done }()
			ag, ca := startAgent(t, "AgentC")
			r.Join(ca, c.keep)
			waitFor(t, "join message", func() bool { ag.mu.Lock(); defer ag.mu.Unlock(); return ag.first != nil })
			items, om := history(t, ag.first)
			earlier, tasks := 0, 0
			for _, it := range items {
				if isTaskItem(it) {
					tasks++
				} else {
					earlier++
				}
			}
			if earlier != c.wantEarlier || om != c.wantOmitted || tasks != 2 {
				t.Errorf("got %d earlier, %d Task items, omitted %d; want %d, 2, %d", earlier, tasks, om, c.wantEarlier, c.wantOmitted)
			}
		})
	}
}

// Each item reaches the new agent exactly once even while items are being
// delivered during the join.
func TestJoinExactlyOnceUnderLoad(t *testing.T) {
	r, _, _, done := session(t)
	defer func() { r.cancel(); <-done }()
	c, cc := startAgent(t, "AgentC")
	const n = 200
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < n; i++ {
			r.Broadcast(fmt.Sprintf("load-%03d", i))
		}
	}()
	time.Sleep(time.Millisecond)
	r.Join(cc, -1)
	wg.Wait()
	waitFor(t, "C's join message", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.first != nil })
	items, om := history(t, c.first)
	seen := map[string]int{}
	for _, it := range items {
		if s := textOf(it); len(s) > 5 && s[:5] == "load-" {
			seen[s]++
		}
	}
	inHistory := len(seen)
	waitFor(t, "all load messages at C", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		live := 0
		for _, m := range c.got {
			if s := extractMessageText(m); len(s) > 5 && s[:5] == "load-" {
				live++
			}
		}
		return inHistory+live >= n
	})
	c.mu.Lock()
	for _, m := range c.got {
		if s := extractMessageText(m); len(s) > 5 && s[:5] == "load-" {
			seen[s]++
		}
	}
	c.mu.Unlock()
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("load-%03d", i)
		if seen[k] != 1 {
			t.Errorf("%s reached C %d times, want exactly 1", k, seen[k])
		}
	}
	if om != 0 {
		t.Errorf("omitted = %d with rule all", om)
	}
	t.Logf("%d of %d load messages came in the history, %d live", inHistory, n, n-inHistory)
}
