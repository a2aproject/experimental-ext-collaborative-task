# a2a-collaborate

An `a2a` CLI plugin that opens a collaborative session with several A2A agents and acts as the relay
([basic relay model](../../spec/v1/a2a-collaborative-task.md#21-basic-relay-model)). To try it with real agents, see
[`a2a-collaborate-agent`](../a2a-collaborate-agent/).

```bash
a2a collaborate \
  --agent-card http://localhost:8081/.well-known/agent.json \
  --agent-card http://localhost:8082/.well-known/agent.json \
  "Customer C-100 says their order ORD-1001 never arrived. Please investigate."
```

Every line that you type afterwards goes to all agents. Press `Ctrl-C` to end the session.

## Observers and the session record

The relay keeps a session record, as proposed in Section 8 of the spec (#6): one ordered list of the items of the session.
Each item is one entry, with `seq`, `time`, `message-sender` and `item`:

- your messages;
- every `Task`, status update and artifact update of the agents, as they were sent;
- the relay's own notes, for example that an agent left or that the session closed.

| Flag | Default | What it does |
| :--- | :--- | :--- |
| `--visibility` | `private` | Who can read the record: `private` (only you), `observable` (you and the observers that you allow), `published` (as `observable`, and the record may be copied outside the session). Each agent is told the visibility in the metadata of the first message that it gets. |
| `--observe-addr` | | Serve the record to allowed observers on this address, for example `127.0.0.1:8090`. Not allowed for a `private` session. |
| `--observers-file` | | The observers that you allow: one `<name> <token>` per line. |
| `--record` | | Also write the record to this file as JSON Lines, to read after the session ends. The file must not exist yet. |
| `--client-name` | `client` | The `message-sender` of your messages. |
| `--relay-name` | `relay` | The `message-sender` of the relay's notes. It must differ from your name and from the names of the agents. |

An observer reads the record and sends nothing:

```bash
# Every entry so far, then each new one as it is added, until the session ends.
curl -N -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8090/record?after=0&follow=1"

# After a lost connection: only the entries after the last seq that you received.
curl -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8090/record?after=42"
```

The answer is JSON Lines, one entry per line, in `seq` order. The `A2A-Session-Visibility` header carries the visibility, so a program that copies the record can check that it may.

Requests without a token get `401`. A token that isn't in the observers file gets `403`, and any request to a `private` session also gets `403`. Anything other than `GET` gets `405`.

## Tests

```bash
go test -race ./...
```

The tests start two scripted agents in the same process, so they need no API key.
They check the record (numbering, order, entries that never change), the visibility on each agent's first message,
the observer endpoint (who may read, live follow, resume after a gap), and a whole published session with an observer.
