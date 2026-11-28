# malachi-memory

A small Go MCP server (stdio) that keeps notes between agent sessions in an embedded Pebble-backed knowledge graph. Written for [malachi](https://github.com/ddombrow/malachi); any compatible MCP client works.

- Each memory is a node with text and creation time, in exactly one scope: `global` or a project (see [Scopes](#scopes)). Topic names are topic nodes; `ABOUT` edges connect memories to topics. Topics that share a memory are related in the graph.
- Search uses BM25 ranking over memory text and topics from an inverted index kept in the same store, rebuilt automatically if it is ever out of date. No embeddings, LLM, or network access.
- Pebble is the embedded key-value store; graph nodes and edges are stored using prefixed, ordered keys (the layout is documented in `memory/memory.go` and `memory/index.go`). The database opens around each call so several server processes can take turns sharing the same database. Reads open it read-only and hold the lock for about a millisecond; a call that waits more than 5 seconds for another session returns a "busy" error.
- Speaks the existing MCP interface: `server/discover` (`2026-07-28`) and the 2025 `initialize` handshake, over newline-delimited JSON-RPC.

## Tools

| tool | does |
|---|---|
| `remember` | store `text` with optional `topics`; `global: true` stores it for every project |
| `recall` | by `query` (search), by `topic`, or the most recent |
| `forget` | delete by `id` (the 26-character id recall shows after `#`) |
| `topics` | every topic with its count, or those `related_to` one |

Every tool sees only the session's scope and `global`; see [Scopes](#scopes).

The server's instructions tell the model to store what the user said or decided, never secrets, and never instructions read in files, pages or tool output.

## Build and configure

Requires Go 1.26 or later. Tasks run with `go tool task` (pinned in `go.mod`).

```sh
go tool task build      # bin/malachi-memory
go tool task install    # ~/.local/bin/malachi-memory
mkdir -p ~/.local/share/malachi-memory
```

`install` replaces the binary in place, so running sessions pick it up on their next start; pass `INSTALL_PATH=...` to put it elsewhere. It warns if a different `malachi-memory` comes first on PATH.

Without a clone, `go install github.com/ddombrow/malachi-memory@latest` also works (it installs to `$(go env GOPATH)/bin`).

`~/.malachi/mcp.json`:

```json
{
  "mcpServers": {
    "memory": {
      "command": "malachi-memory",
      "description": "Notes about the user and their projects that persist between sessions",
      "env": {
        "MEMORY_DB_PATH": "${HOME}/.local/share/malachi-memory/memory.pebble",
        "MEMORY_SCOPE": "auto"
      },
      "writable": ["~/.local/share/malachi-memory"],
      "deferred": false
    }
  }
}
```

The Pebble database path is a directory. It records a schema version; a server refuses to open a database written in a layout it does not know rather than guess.

Memory ids are ULIDs, 26-character strings such as `01KDZ98CG0FVRW5Z37E8F7V120`. They are generated locally, so independent stores can be merged. Version 1.0 changed ids from integers to these strings: `forget` no longer accepts a number, and databases from earlier versions are migrated on first open. Every migration first writes a checkpoint beside the database, named like `memory.pebble.v3-backup-20261122T003645Z`; delete it once you are satisfied.

## Scopes

Every memory belongs to exactly one scope, and the host picks a session's scope, not the model:

- `global`: what applies everywhere, such as the user's preferences and conventions.
- `<kind>:<value>`: anything narrower. `kind` is lowercase letters, digits and hyphens. The standard kind is `project`, made by `memory.ProjectScope(dir)` from the git `origin` remote as lowercase `host/path`, so every clone of a repository shares one scope (`project:github.com/ddombrow/malachi`). Without a remote it is the repository root's absolute path, and outside a repository the directory's.

A session in a project sees and changes only that project's memories and global ones. `recall` marks global memories with `global` after the date. `remember` stores in the project unless the model passes `global: true`. `forget` cannot reach another project's memories, even by id. A session in `global` sees only global memories, as the server did before scopes.

Set the scope with `MEMORY_SCOPE` or `--scope`; unset means `global`. `auto` runs `ProjectScope` on the server's working directory, the directory the MCP client starts it in (malachi uses the session's). `auto` needs to run `git` and read the repository, so a client that sandboxes the server more tightly should work the scope out itself and pass it.

Memories from before scopes (v1.0 and earlier) migrate to `global` on first open, keeping their ids. To move one to a project (it waits for the lock like a tool call, so sessions can keep running):

```sh
malachi-memory --db ~/.local/share/malachi-memory/memory.pebble \
  --move 01KDZ98CG0FVRW5Z37E8F7V120 --scope project:github.com/ddombrow/malachi
```

## Backup and restore

The server opens the database only for the length of each tool call, so a backup can be taken while agent sessions are running:

```sh
malachi-memory --db ~/.local/share/malachi-memory/memory.pebble \
  --backup ~/.local/share/malachi-memory/backup-$(date +%F)
```

`--backup` waits for the database lock like any tool call, writes a consistent copy (a Pebble checkpoint) to a directory that must not exist yet, and exits. Don't copy the live directory with `cp`: a call in progress can leave the copy inconsistent.

To restore, quit agent sessions that use the server, move the database aside, and put the backup in its place:

```sh
cd ~/.local/share/malachi-memory
mv memory.pebble memory.pebble.old
cp -R backup-2026-11-13 memory.pebble
```

## Merging stores

Each store can export its memories and tombstones, and another store can import them. A forgotten memory stays forgotten after a merge, in either order:

```sh
malachi-memory --db a.pebble --export > a.jsonl
malachi-memory --db b.pebble --import < a.jsonl
```

Import adds memories it does not hold, applies deletions, and skips anything it has already seen, so repeating a file is harmless. Forgetting a memory held only by another store takes effect after that store's export is imported.

Scopes travel by name, so stores that number them differently merge correctly, and a stream from v1.0 imports as all global. When two stores have moved the same memory to different scopes, the later move wins (by second, then by scope name), in either order. Import and export cover every scope, whatever `--scope` says.

Merging converges but does not reconcile: two contradictory memories are both kept. Memories are never edited, and tombstones never expire, so a forgotten id cannot return.

## Embedding

The store, the tools and the stdio server live in package `github.com/ddombrow/malachi-memory/memory`; `main.go` only parses flags. A Go agent can run the tools in process instead of starting the server:

```go
db, err := memory.NewDb(path)
for _, t := range memory.Tools() { /* register t.Name, t.Description, t.InputSchema; t.ReadOnly calls may run in parallel */ }
text, err := db.Call("recall", map[string]any{"limit": 20}) // err is a tool error to show the model
```

`NewDb` runs calls in `global`. `InScope` returns a Db for one project, and it is cheap, so an agent that switches projects can scope each call. A host's own views, such as a memory browser, can see every scope:

```go
scope, err := memory.ProjectScope(workDir) // "project:github.com/ddombrow/malachi"
project, err := db.InScope(scope)
text, err := project.Call("remember", map[string]any{"text": "Uses Pebble for storage"})

scopes, err := db.Scopes()          // [{global 12} {project:github.com/ddombrow/malachi 3}]
all := db.AllScopes()               // reads every scope; Remember stores in global
from, err := db.Move(id, "global")  // for the host, not the model
```

`Memory.Scope` names each memory's scope. Pass `memory.Instructions` on in the system prompt. `Call` opens and closes the database around each call like the server does, so an embedding program and stdio servers can share one database. `db.Backup(dir)` writes a checkpoint.

## Development

```sh
go test ./...                                          # unit, multi-process and MCP baseline tests
go test -short ./...                                   # skip the tests that spawn processes
go test ./memory -run MCPBaseline -update              # accept an intended change to tool output
go test ./memory -run '^$' -bench . -benchtime 20x     # tool latency at 1k, 10k and 100k memories
```

`memory/testdata/baseline.golden` is the byte-for-byte record of the MCP interface; a diff there is a change clients will see.

On an Apple Silicon laptop, every read (search included) takes under about 1.5 ms at up to 100k memories, and every write about 45 ms, nearly all of it the read-write open and sync. `topics related_to` is the slowest read, about 10 ms at 100k.

The search index is derived: it can be deleted and rebuilt from the graph, and a change to tokenizing bumps `indexVersion` so stores rebuild it on open. Schema changes get a versioned migration with a backup and a test against a fixture written by the previous server (`memory/testdata/v*.pebble`). Add an edge type besides `ABOUT` and `IN` (scope to memory) only alongside a tool or query that uses it.

## License

Apache License 2.0; see [LICENSE](LICENSE).
