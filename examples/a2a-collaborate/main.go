package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/a2aproject/a2a-cli/devkit/cliplugin"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	a2agrpc "github.com/a2aproject/a2a-go/v2/a2agrpc/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const sharedTaskExt = "https://a2a-protocol.org/extensions/shared-task/v1"

type Relay struct {
	agents []agentClient
	ctx    context.Context
	cancel context.CancelFunc
	debug  bool
	output string // "text" or "jsonl"

	senders sync.WaitGroup // the goroutines that send queued items to each agent

	// Observers and the session record (spec Section 8).
	record     *Record    // every item delivered to the session, in order
	visibility Visibility // sent to each agent with its first message
	clientName string     // message-sender of the client's messages
}

type agentClient struct {
	name      string
	client    *a2aclient.Client
	taskID    a2a.TaskID
	contextID string
	queue     chan *a2a.SendMessageRequest
	taskReady chan struct{}
}

func NewRelay(ctx context.Context, agents []agentClient, debug bool, output string) *Relay {
	ctx, cancel := context.WithCancel(ctx)
	return &Relay{
		agents:     agents,
		ctx:        ctx,
		cancel:     cancel,
		debug:      debug,
		output:     output,
		record:     NewRecord("relay", nil),
		visibility: VisibilityPrivate,
		clientName: "client",
	}
}

func (r *Relay) Run(initialMsg string) {
	var wg sync.WaitGroup
	output := make(chan string, 100)

	for i := range r.agents {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r.readAndRelay(idx, output)
		}(i)
	}

	go func() {
		if initialMsg != "" {
			r.Broadcast(initialMsg)
		}
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			text := scanner.Text()
			r.Broadcast(text)
		}
	}()

	go func() {
		for msg := range output {
			fmt.Println(msg)
		}
	}()

	<-r.ctx.Done()
	// Wait for the agent readers and senders before closing output: they may still write to it.
	wg.Wait()
	r.senders.Wait()
	_, _ = r.record.Note("session closed")
	r.record.Close()
	close(output)
}

func (r *Relay) Broadcast(text string) {
	// The client's message, as it is delivered: one record entry, not one per agent.
	clientMsg := func() *a2a.Message {
		m := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
		m.Metadata = map[string]any{sharedTaskExt: map[string]any{"message-sender": r.clientName}}
		return m
	}
	if _, err := r.record.Add(r.clientName, clientMsg()); err != nil {
		return // the session has ended
	}
	for i := range r.agents {
		agent := &r.agents[i] // not a copy, for the same reason
		// The agent's task and context IDs are set when the item is sent (see readAndRelay).
		req := &a2a.SendMessageRequest{Message: clientMsg()}
		select {
		case agent.queue <- req:
		case <-r.ctx.Done():
			return
		}
	}
}

func (r *Relay) readAndRelay(idx int, output chan<- string) {
	agent := r.agents[idx]

	var firstReq *a2a.SendMessageRequest
	select {
	case firstReq = <-agent.queue:
	case <-r.ctx.Done():
		return
	}
	// The agent learns the visibility before any other item of the session.
	firstReq = &a2a.SendMessageRequest{Message: withVisibility(firstReq.Message, r.visibility)}
	defer func() {
		if r.ctx.Err() == nil {
			_, _ = r.record.Note(agent.name + " left the session")
		}
	}()

	r.senders.Add(1)
	go func() {
		defer r.senders.Done()
		select {
		case <-agent.taskReady:
		case <-r.ctx.Done():
			return
		}
		// Written by this agent's reader before it closed taskReady, so safe to read now.
		// Items queued before the task was known get the right IDs here, at send time.
		taskID, contextID := r.agents[idx].taskID, r.agents[idx].contextID
		for {
			select {
			case req := <-agent.queue:
				req.Message.TaskID = taskID
				req.Message.ContextID = contextID
				_, err := agent.client.SendMessage(r.ctx, req)
				if err != nil && r.ctx.Err() == nil {
					output <- fmt.Sprintf("[System]: relay error to %s: %v", agent.name, err)
				}
			case <-r.ctx.Done():
				return
			}
		}
	}()

	streamIter := agent.client.SendStreamingMessage(r.ctx, firstReq)
	for event, err := range streamIter {
		if err != nil {
			output <- fmt.Sprintf("[System]: error from %s: %v", agent.name, err)
			return
		}

		if task, ok := event.(*a2a.Task); ok && r.agents[idx].taskID == "" {
			r.agents[idx].taskID = task.ID
			r.agents[idx].contextID = task.ContextID
			close(agent.taskReady)
		}

		switch r.output {
		case "jsonl":
			if line, err := formatJSONL(event, agent.name); err == nil {
				output <- line
			}
		default: // "text"
			if line := formatText(event, agent.name); line != "" {
				output <- line
			}
		}

		relayReq := translateEventToRequest(event, agent.name)
		if relayReq != nil {
			// Record the item as the agent sent it, before translation (spec Section 8.1).
			if _, err := r.record.Add(agent.name, event); err != nil {
				return
			}
			for j := range r.agents {
				if j != idx {
					other := &r.agents[j] // not a copy: its task ID is written by another goroutine
					// Clone per target; its sender sets the target's task/context IDs.
					targetReq := cloneRequest(relayReq)
					if r.debug {
						output <- fmt.Sprintf("[relay] %s → %s (%s)", agent.name, other.name, eventKind(event))
					}
					select {
					case other.queue <- targetReq:
					case <-r.ctx.Done():
						return
					}
				}
			}
		}
	}
}

// formatText renders an A2A event as a human-readable line.
func formatText(event a2a.Event, sender string) string {
	switch e := event.(type) {
	case *a2a.Task:
		return fmt.Sprintf("[%s (submitted)]", sender)
	case *a2a.TaskStatusUpdateEvent:
		state := taskStateDisplay(e.Status.State)
		text := extractMessageText(e.Status.Message)
		if text != "" {
			return fmt.Sprintf("[%s (%s)]: %s", sender, state, text)
		}
		return fmt.Sprintf("[%s (%s)]", sender, state)
	case *a2a.TaskArtifactUpdateEvent:
		text := extractArtifactText(e.Artifact)
		if text != "" {
			return fmt.Sprintf("[%s (artifact)]: %s", sender, text)
		}
		return ""
	default:
		return ""
	}
}

// formatJSONL renders an A2A event as a JSON line with sender stamped into
// the top-level metadata under the shared-task extension key.
func formatJSONL(event a2a.Event, sender string) (string, error) {
	m := toMap(event)
	if m == nil {
		return "", fmt.Errorf("marshal failed")
	}
	meta, _ := m["metadata"].(map[string]any)
	if meta == nil {
		meta = make(map[string]any)
		m["metadata"] = meta
	}
	ext, _ := meta[sharedTaskExt].(map[string]any)
	if ext == nil {
		ext = make(map[string]any)
	}
	ext["message-sender"] = sender
	meta[sharedTaskExt] = ext
	b, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// taskStateDisplay converts a TaskState constant to a short lowercase label.
func taskStateDisplay(state a2a.TaskState) string {
	// Strip the "TASK_STATE_" prefix and lowercase.
	s := strings.TrimPrefix(string(state), "TASK_STATE_")
	return strings.ToLower(s)
}

// extractMessageText joins the text parts of an A2A message.
func extractMessageText(msg *a2a.Message) string {
	if msg == nil {
		return ""
	}
	var parts []string
	for _, p := range msg.Parts {
		if p == nil {
			continue
		}
		if t, ok := p.Content.(a2a.Text); ok && string(t) != "" {
			parts = append(parts, string(t))
		}
	}
	return strings.Join(parts, " ")
}

// extractArtifactText joins the text parts of an artifact.
func extractArtifactText(artifact *a2a.Artifact) string {
	if artifact == nil {
		return ""
	}
	var parts []string
	for _, p := range artifact.Parts {
		if p == nil {
			continue
		}
		if t, ok := p.Content.(a2a.Text); ok && string(t) != "" {
			parts = append(parts, string(t))
		}
	}
	return strings.Join(parts, " ")
}

// cloneRequest copies a relay request with a new message ID, so that each target
// gets an independent struct. The target's sender sets its task and context IDs
// when it sends the copy: the target's task may not be known yet when it is queued.
func cloneRequest(src *a2a.SendMessageRequest) *a2a.SendMessageRequest {
	msgCopy := *src.Message
	msgCopy.ID = a2a.NewMessageID()
	return &a2a.SendMessageRequest{Message: &msgCopy}
}

func eventKind(e a2a.Event) string {
	switch e.(type) {
	case *a2a.Task:
		return "task"
	case *a2a.TaskStatusUpdateEvent:
		return "status-update"
	case *a2a.TaskArtifactUpdateEvent:
		return "artifact-update"
	default:
		return "event"
	}
}

func toMap(v any) map[string]any {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil
	}
	return m
}

func translateEventToRequest(event a2a.Event, sender string) *a2a.SendMessageRequest {
	msg := &a2a.Message{
		ID:   a2a.NewMessageID(),
		Role: a2a.MessageRoleUser,
		Metadata: map[string]any{
			sharedTaskExt: map[string]any{
				"message-sender": sender,
			},
		},
	}

	switch e := event.(type) {
	case *a2a.Task:
		m := toMap(e)
		if m == nil {
			return nil
		}
		msg.Parts = append(msg.Parts, &a2a.Part{
			Content:   a2a.Data{Value: m},
			MediaType: "application/vnd.a2a.task+json",
		})
	case *a2a.TaskStatusUpdateEvent:
		m := toMap(e)
		if m == nil {
			return nil
		}
		msg.Parts = append(msg.Parts, &a2a.Part{
			Content:   a2a.Data{Value: m},
			MediaType: "application/vnd.a2a.task-status-update+json",
		})
	case *a2a.TaskArtifactUpdateEvent:
		m := toMap(e)
		if m == nil {
			return nil
		}
		msg.Parts = append(msg.Parts, &a2a.Part{
			Content:   a2a.Data{Value: m},
			MediaType: "application/vnd.a2a.task-artifact-update+json",
		})
	default:
		return nil
	}

	return &a2a.SendMessageRequest{Message: msg}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == cliplugin.SubcommandInfo {
		cliplugin.ServeInfo(cliplugin.Info{
			Name:        "collaborate",
			Version:     "0.1.0",
			Description: "Initiate a collaborative session with multiple A2A agents",
		})
		return
	}

	fs := flag.NewFlagSet("collaborate", flag.ExitOnError)
	var agentCards []string
	fs.Func("agent-card", "Agent card reference", func(s string) error {
		agentCards = append(agentCards, s)
		return nil
	})
	debug := fs.Bool("debug", false, `Print relay hop lines and verbose diagnostics`)
	output := fs.String("output", "text", `Output format: "text" (default) or "jsonl"`)
	visibilityFlag := fs.String("visibility", "private", `Who can read the session record: "private" (default), "observable" or "published"`)
	observeAddr := fs.String("observe-addr", "", `Serve the session record to allowed observers on this address, e.g. 127.0.0.1:8090`)
	observersFile := fs.String("observers-file", "", `File of allowed observers, one "<name> <token>" per line (needs --observe-addr)`)
	recordPath := fs.String("record", "", `Also write the session record to this file as JSON Lines`)
	clientName := fs.String("client-name", "client", `message-sender of your messages`)
	relayName := fs.String("relay-name", "relay", `message-sender of the relay's own notes in the record`)

	args := os.Args[1:]
	if len(args) > 0 && args[0] == "collaborate" {
		args = args[1:]
	}
	fs.Parse(args)
	initialMsg := fs.Arg(0)

	if *output != "text" && *output != "jsonl" {
		fmt.Fprintf(os.Stderr, "error: --output must be \"text\" or \"jsonl\"\n")
		os.Exit(1)
	}

	if len(agentCards) == 0 {
		fmt.Fprintln(os.Stderr, "error: at least one --agent-card is required")
		os.Exit(1)
	}

	visibility, err := parseVisibility(*visibilityFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: --%v\n", err)
		os.Exit(1)
	}
	var observers []observer
	switch {
	case *observeAddr == "" && *observersFile != "":
		fmt.Fprintln(os.Stderr, "error: --observers-file needs --observe-addr")
		os.Exit(1)
	case *observeAddr != "" && visibility == VisibilityPrivate:
		fmt.Fprintln(os.Stderr, `error: a private session has no observers; use --visibility observable or published`)
		os.Exit(1)
	case *observeAddr != "":
		if *observersFile == "" {
			fmt.Fprintln(os.Stderr, "error: --observe-addr needs --observers-file")
			os.Exit(1)
		}
		if observers, err = loadObservers(*observersFile); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
	}
	if *clientName == "" || *relayName == "" || *clientName == *relayName {
		fmt.Fprintln(os.Stderr, "error: --client-name and --relay-name must be set and differ")
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resolver := agentcard.NewResolver(&http.Client{Timeout: 30 * time.Second})
	var agents []agentClient

	for _, ref := range agentCards {
		card, err := resolver.Resolve(ctx, ref)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to resolve card %s: %v\n", ref, err)
			os.Exit(1)
		}

		client, err := a2aclient.NewFromCard(ctx, card,
			a2agrpc.WithGRPCTransport(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to create client for %s: %v\n", card.Name, err)
			os.Exit(1)
		}

		if card.Name == *relayName || card.Name == *clientName {
			fmt.Fprintf(os.Stderr, "error: agent %q has the name of the relay or the client; the record must tell them apart\n", card.Name)
			os.Exit(1)
		}
		agents = append(agents, agentClient{
			name:      card.Name,
			client:    client,
			queue:     make(chan *a2a.SendMessageRequest, 100),
			taskReady: make(chan struct{}),
		})
	}

	relay := NewRelay(ctx, agents, *debug, *output)
	relay.visibility = visibility
	relay.clientName = *clientName
	var recordFile *os.File
	if *recordPath != "" {
		if recordFile, err = os.OpenFile(*recordPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "error: --record: %v\n", err)
			os.Exit(1)
		}
		defer recordFile.Close()
		relay.record = NewRecord(*relayName, recordFile)
	} else {
		relay.record = NewRecord(*relayName, nil)
	}

	if *observeAddr != "" {
		srv := &http.Server{
			Addr:              *observeAddr,
			Handler:           &observerServer{rec: relay.record, visibility: visibility, observers: observers},
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				fmt.Fprintf(os.Stderr, "observer server: %v\n", err)
				relay.cancel()
			}
		}()
		defer srv.Close()
		fmt.Fprintf(os.Stderr, "[System]: session record for %d observer(s) at http://%s/record (visibility %s)\n", len(observers), *observeAddr, visibility)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	done := make(chan struct{})
	go func() {
		relay.Run(initialMsg)
		close(done)
	}()

	select {
	case <-sigChan:
	case <-relay.ctx.Done():
	}
	fmt.Println("\nClosing session...")
	relay.cancel()
	select { // let the record get its last note and the observers their last entries
	case <-done:
	case <-time.After(5 * time.Second):
	}
}
