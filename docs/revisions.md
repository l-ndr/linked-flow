# Editing and branching sessions

An entity has an immutable body, a stable UUID and a causal parent. A session gives those entities a display order. You can insert a missing event into that order or change an entity's metadata without rewriting the existing bodies, their keyword postings or their embeddings.

**The caller controls access.** Organization, owner and author are filters. Omitting them can return any data in the store. A fork can share entities and their metadata across organizations.

## Try a correction locally

Use [the installed CLI](../README.md#install) and `jq`. Run all examples in the same shell. The first example creates a fresh database in a temporary directory, writes events A and C, then forks at C.

```sh
db=$(mktemp -d)/example.lfdb
lf "$db" init
s=$(echo '{"title":"Retries","orgId":"orbit","ownerId":"maya"}' |
    lf "$db" create | jq -r .id)
a=00000000-0000-4000-8000-000000000001
b=00000000-0000-4000-8000-000000000002
c=00000000-0000-4000-8000-000000000003
lf "$db" append "$s" <<EOF
{"id":"$a","kind":"message","body":"Check payment retry"}
{"id":"$c","kind":"assistant","body":"Report complete","state":"done"}
EOF
original=$(lf "$db" fork "$c" "Original timeline")
r=$(lf "$db" session "$s" | jq -r .revision)
```

Insert event B between A and C. The following commands show the order at revision `$r`, the corrected order and the existing fork. Expect A → C, A → B → C and A → C respectively.

```sh
lf "$db" insert "$s" <<EOF
{
  "expectedRevision":$r, "operationId":"import-42",
  "after":"$a", "before":"$c", "afterDepth":1,
  "entity":{"id":"$b","kind":"tool_result","body":"Payment timed out",
            "meta":{"authorId":"agent","status":"unverified"}}
}
EOF
lf "$db" page "$s" 0 10 "$r" | jq 'map(.body)'
lf "$db" page "$s" 0 10 | jq 'map(.body)'
lf "$db" page "$original" 0 10 | jq 'map(.body)'
```

Fork through C in the corrected revision. Then patch B and search for the updated value. The matching entity occurs in both the corrected session and its new fork.

```sh
corrected=$(lf "$db" session "$s" | jq -r .revision)
lf "$db" create <<EOF
{
  "title":"Corrected timeline", "from":"$c",
  "source":{"sessionId":"$s","revision":$corrected,"depth":3}
}
EOF
echo '{"expectedRevision":0,"meta":{"status":"verified"}}' | lf "$db" patch "$b"
echo '{"q":"payment","orgId":"orbit","ownerId":"maya","authorId":"agent","filters":{"status":"verified"}}' |
    lf "$db" query
echo '{"orgId":"orbit","userId":"maya","latest":10}' | lf "$db" feed
lf "$db" changes "$r"
```

## Choosing the right revision

| Value | Where to read it | What it protects |
| --- | --- | --- |
| `head` | `session ID` | The last entity ID. Send as `expectedHead` in a batch append, using `null` for an empty session. |
| `revision` | `session ID` or a history row | The session order and attributes. Send as `expectedRevision` for `insert` or `update`. Pin it when paging or selecting a fork point. |
| `metadata_revision` | `get ENTITY` or a full history row | One entity's metadata. Starts at zero. Send as `expectedRevision` for `patch`. |
| `cursor` | `changes [CURSOR]` | Progress through committed changes across the store. Persist after processing each change. |

Revision numbers come from the store sequence and can skip values. A pinned history page preserves order while showing current metadata. The `page` command takes the count of preceding events, a limit of 1–100 and an optional revision. Continue from the last returned `depth`. Full pages can stop early at their byte budget.

### Inserting and forking

- `insert` needs a fresh entity UUID, the session revision, both neighboring IDs and the one-based depth of the left neighbor. It only fills an interior gap. Use `batch` to extend the end. If a concurrent edit changes the revision, reread the gap before retrying.
- An identical retry with the same session and `operationId` returns the stored result with `replay: true`. Reusing that key for different inputs fails. For a batch retry, preserve the original UUIDs, payloads and expected head. A conflicting chain fails.
- A repair writes one new body at the physical tail, indexes its text and stores its supplied vector or queues it for embedding. It advances session activity to commit time and leaves the head and state unchanged. Supply `addedAt` in RFC 3339 format to preserve the missing event's original time for ranking.
- In the example, C still has A as its `parent`. Its `predecessor` in the corrected history is B. A direct entity lookup returns the original session and `birth_depth`. History rows give the displayed session, revision and depth.
- `fork ENTITY TITLE` and `create` with only `from` use the event's birth revision. To branch from a specific occurrence, supply `source` with its session ID, revision and depth. Both forms include the selected entity. A fork starts idle and inherits the source session's current organization and owner unless overridden.

### Metadata and session attributes

A patch replaces supplied top-level keys. A `null` value removes that key, and unspecified keys survive. Nested objects are replaced as a unit. Set `meta.authorId` when creating an event. Every later patch must omit that field. The resulting metadata object can occupy up to 4,096 serialized bytes. Patches update scalar memberships and metadata text postings, and every branch sees the change.

To reassign a session or flag it for human input, use `update` with the current session revision. This changes the activity feed and leaves authorship and existing forks alone.

```sh
echo "{\"expectedRevision\":$corrected,\"ownerId\":\"lee\",\"state\":\"waiting\"}" |
    lf "$db" update "$s"
echo '{"orgId":"orbit","ownerId":"lee","waiting":true,"latest":1}' | lf "$db" feed
```

Session updates accept `orgId`, `ownerId` (alias `userId`) and `state`. At least one value must be supplied. Missing or null fields leave current values in place. Organization, owner, author and operation IDs must be nonblank strings of at most 128 bytes.

## Search and live updates

Combine `orgId` and `ownerId` to select sessions. Use `authorId` to select events by their original author. The `filters` object accepts up to 16 top-level equality predicates. Keys can occupy up to 64 bytes. Values can be booleans, numbers or strings of up to 256 bytes. JSON types matter. Nested strings participate in keyword search. See [query planning and ranking](engine.md#retrieval-and-embeddings).

Use the global change cursor for editable sessions. Each response includes a `session_id` and a `cursor`. A batch yields one change covering an inclusive range of depths. Consumers should tolerate duplicate delivery.

| Change | Consumer action |
| --- | --- |
| `created` | Load the new session, including any inherited prefix. |
| `appended` | Read `first` through `through` at the reported revision. |
| `inserted` | Apply the splice only if `previous_revision` matches local state. Otherwise reload a pinned page. |
| `metadata` | Refresh the entity in every cached session that contains it. |
| `session_updated` | Reload the session summary and its feed membership. |

The optional [HTTP server](server.md) exposes `GET /changes/stream` for these updates. The per-session depth stream is for append-only histories. An insert or session update ends that stream and reconnects return HTTP 409.

## Entry points

Pass writes to `Engine::write` or `Engine::write_group`. The [request types](../crates/linkedflow/src/model.rs) use camel case in JSON. Response fields use snake case. CLI commands below follow `lf DATABASE.lfdb`.

| Rust | CLI | HTTP |
| --- | --- | --- |
| `Write::Start` | `create` | `POST /sessions` |
| `Write::Append` | `batch ID` | `POST /sessions/{id}/entities` |
| `Write::Insert` | `insert ID` | `POST /sessions/{id}/insert` |
| `Write::Patch` | `patch ENTITY` | `POST /entities/{id}/metadata` |
| `Write::Update` | `update ID` | `POST /sessions/{id}/update` |
| `Engine::history_at` | `page ID AFTER LIMIT [REVISION]` | `GET /sessions/{id}/entities?revision=…&after=…` |
| `Engine::scoped_sessions` | `feed` | `GET /sessions?orgId=…&ownerId=…` |
| `Engine::search` | `query` | `POST /search` |
| `Engine::changes` | `changes [CURSOR]` | `GET /changes?after=…` |
