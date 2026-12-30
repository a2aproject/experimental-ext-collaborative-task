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
