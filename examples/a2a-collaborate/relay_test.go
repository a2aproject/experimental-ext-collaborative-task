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
	"context"
	"encoding/json"
	"iter"
	"net"
	"net/http/httptest"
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

// scriptedAgent is a collaborative agent without an LLM: it starts its task,
// says one line, then keeps the task open and collects what the relay sends it.
type scriptedAgent struct {
	name    string
	handler *inboxHandler

	mu        sync.Mutex
	firstMeta map[string]any // metadata of the first message it received
	got       []*a2a.Message // messages relayed into its running task
}

func (a *scriptedAgent) Execute(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		a.mu.Lock()
		a.firstMeta = execCtx.Message.Metadata
		a.mu.Unlock()
		inbox := make(chan *a2a.Message, 16)
		a.handler.register(execCtx.TaskID, inbox)
		if !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
			return
		}
		say := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("hello from "+a.name))
		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateWorking, say), nil) {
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

// inboxHandler routes messages for a running task into that task (like the
// FanInHandler of the a2a-collaborate-agent example) and delegates the rest.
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

func startAgent(t *testing.T, name string) (*scriptedAgent, agentClient) {
	t.Helper()
	h := &inboxHandler{inboxes: map[a2a.TaskID]chan *a2a.Message{}}
	agent := &scriptedAgent{name: name, handler: h}
	h.RequestHandler = a2asrv.NewHandler(agent)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	a2agrpc.NewHandler(h).RegisterWith(s)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	card := &a2a.AgentCard{
		Name:                name,
		SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(lis.Addr().String(), a2a.TransportProtocolGRPC)},
		Capabilities:        a2a.AgentCapabilities{Streaming: true},
	}
	client, err := a2aclient.NewFromCard(context.Background(), card,
		a2agrpc.WithGRPCTransport(grpc.WithTransportCredentials(insecure.NewCredentials())))
	if err != nil {
		t.Fatal(err)
	}
	return agent, agentClient{name: name, client: client, queue: make(chan *a2a.SendMessageRequest, 100), taskReady: make(chan struct{})}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func senderOf(m *a2a.Message) string {
	ext, _ := m.Metadata[sharedTaskExt].(map[string]any)
	s, _ := ext["message-sender"].(string)
	return s
}

// TestTwoAgentsHearEachOther runs a session with two agents. Each must receive
// the other's items in its running task, with message-sender set, and closing the
// session must not panic. Run with -race: the relay used to read each agent's task
// ID from other goroutines without synchronisation, and could send on the closed
// output channel when the session closed.
func TestTwoAgentsHearEachOther(t *testing.T) {
	a, ca := startAgent(t, "AgentA")
	b, cb := startAgent(t, "AgentB")
	relay := NewRelay(context.Background(), []agentClient{ca, cb}, false, "text")
	done := make(chan struct{})
	go func() { relay.Run("Please look at order ORD-1001."); close(done) }()
	waitFor(t, "both agents to receive the other's line", func() bool {
		for _, ag := range []*scriptedAgent{a, b} {
			ag.mu.Lock()
			n := len(ag.got)
			ag.mu.Unlock()
			if n < 2 { // the other's Task and its status update
				return false
			}
		}
		return true
	})
	relay.cancel()
	<-done
	for _, ag := range []*scriptedAgent{a, b} {
		ag.mu.Lock()
		for _, m := range ag.got {
			if s := senderOf(m); s == "" || s == ag.name {
				t.Errorf("%s received an item with message-sender %q", ag.name, s)
			}
		}
		ag.mu.Unlock()
	}
	ext, _ := a.firstMeta[sharedTaskExt].(map[string]any)
	if ext["message-sender"] != "client" {
		t.Errorf("the client's message reached AgentA with metadata %v, want message-sender client", a.firstMeta)
	}
}

// TestPublishedSessionWithObserver runs a whole session: two agents, a
// published record and one observer that follows it live.
func TestPublishedSessionWithObserver(t *testing.T) {
	a, ca := startAgent(t, "AgentA")
	b, cb := startAgent(t, "AgentB")

	relay := NewRelay(context.Background(), []agentClient{ca, cb}, false, "text")
	relay.visibility = VisibilityPublished
	obs := httptest.NewServer(&observerServer{rec: relay.record, visibility: VisibilityPublished, observers: []observer{{"team", "t0ken"}}})
	defer obs.Close()

	done := make(chan struct{})
	go func() { relay.Run("Please look at order ORD-1001."); close(done) }()

	// The observer follows the record from the start.
	resp := get(t, obs.URL+"/record?after=0&follow=1", "t0ken")
	defer resp.Body.Close()
	followed := make(chan []Entry, 1)
	go func() { followed <- readEntries(t, resp, 1000) }()

	// Both agents speak, and each hears the other.
	waitFor(t, "both agents to receive the other's line", func() bool {
		for _, ag := range []*scriptedAgent{a, b} {
			ag.mu.Lock()
			n := len(ag.got)
			ag.mu.Unlock()
			if n < 2 { // the other's Task and its status update
				return false
			}
		}
		return true
	})
	relay.cancel()
	<-done

	// Section 8.3: each agent got the visibility with its first message.
	for _, ag := range []*scriptedAgent{a, b} {
		ext, _ := ag.firstMeta[collabTaskExt].(map[string]any)
		if ext["visibility"] != "published" {
			t.Errorf("%s: first message metadata = %v, want visibility published", ag.name, ag.firstMeta)
		}
		ag.mu.Lock()
		for _, m := range ag.got {
			if s := senderOf(m); s == "" || s == ag.name {
				t.Errorf("%s received an item with message-sender %q", ag.name, s)
			}
		}
		ag.mu.Unlock()
	}

	// Section 8.1: one entry per item, seq 1, 2, 3, ... in the order received.
	entries, _, closed := relay.record.After(0)
	if !closed {
		t.Fatal("record not closed at the end of the session")
	}
	count := map[string]int{}
	for i, e := range entries {
		if e.Seq != int64(i+1) {
			t.Fatalf("entry %d has seq %d", i, e.Seq)
		}
		count[e.Sender]++
	}
	if entries[0].Sender != "client" {
		t.Errorf("entry 1 is from %q, want the client's first message", entries[0].Sender)
	}
	var first a2a.Message
	if err := json.Unmarshal(entries[0].Item, &first); err != nil || extractMessageText(&first) != "Please look at order ORD-1001." {
		t.Errorf("entry 1 item = %s, want the client's message as it was sent", entries[0].Item)
	}
	if count["client"] != 1 {
		t.Errorf("client message recorded %d times, want once (not once per agent)", count["client"])
	}
	if count["AgentA"] != 2 || count["AgentB"] != 2 {
		t.Errorf("agent entries = %v, want 2 each (Task and status update)", count)
	}
	if last := entries[len(entries)-1]; last.Sender != "relay" || string(last.Item) != `"session closed"` {
		t.Errorf("last entry = %+v, want the relay's note that the session closed", last)
	}

	// Section 8.2: the observer received every entry exactly once, in order.
	select {
	case got := <-followed:
		if len(got) != len(entries) {
			t.Fatalf("observer got %d entries, record has %d", len(got), len(entries))
		}
		for i := range got {
			if got[i].Seq != entries[i].Seq || string(got[i].Item) != string(entries[i].Item) {
				t.Fatalf("observer entry %d differs from the record", i)
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("observer stream did not end with the session")
	}
}

// TestPrivateSessionIsDefault checks that a session is private unless the client
// says otherwise, and that the agents are told so.
func TestPrivateSessionIsDefault(t *testing.T) {
	a, ca := startAgent(t, "AgentA")
	relay := NewRelay(context.Background(), []agentClient{ca}, false, "text")
	done := make(chan struct{})
	go func() { relay.Run("hi"); close(done) }()
	waitFor(t, "the agent's first message", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.firstMeta != nil
	})
	relay.cancel()
	<-done
	ext, _ := a.firstMeta[collabTaskExt].(map[string]any)
	if ext["visibility"] != "private" {
		t.Fatalf("visibility = %v, want private by default", ext["visibility"])
	}
}
