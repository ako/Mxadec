# adc: agentic development event collector

`adc` records agentic development events (facts, gates, reports, decisions and sessions) in a local outbox, then ships them to JSONL files, an HTTP endpoint, or later a broker. It implements the [event collector proposal](https://github.com/ako/RoosterV2/blob/claude/awesome-franklin-g00lwq/docs/proposals/event-collector.md).

- **Producers write one thing.** `adc emit` (or the Go library) wraps a payload in a CloudEvents 1.0 envelope, adds provenance, and fsyncs it to the local outbox. It never touches the network.
- **Parallel agents are safe.** All worktrees of a clone share one outbox in the git directory, so agents in parallel branches can't reuse sequence numbers or lose events when a worktree is removed. See [Parallel agents and worktrees](#parallel-agents-and-worktrees).
- **Shipping is separate.** `adc ship` delivers to every configured sink and keeps a separate offset for each one, so a broken sink delays only itself. Delivery is at-least-once, and every event has a stable ULID `id` for dedupe.
- **Business traceability.** Agents record what they understood and built as facts: the source (prompt, PRD, ticket), requirements, personas, business and security rules, components and tests, and the links between them. The [lake views](#traceability-in-the-lake) answer, across every agent and project: which requirements are implemented and tested, and in which components?
- **Every agent, one lake.** A [user config](#every-agent-one-lake) sends events from every repository to a central lake over HTTPS, inside or outside the organization. `adc install claude-code` adds the skill and hooks to Claude Code.
- **Single binary.** No services are required. The only dependency is a TOML parser.

## Status

| Proposal phase | State |
| --- | --- |
| 1. Outbox and file sink | Done: envelope, ULIDs, segments, `emit`, `ship`, `status`, `import`, `replay`, `validate`, `tail`, redaction |
| 2. HTTP sink | Done: batching, backoff, `Retry-After`, per-sink offsets, HMAC, dead letters, and a reference receiver (`adc receive`) |
| 3. Producers | Claude Code: done (`adc install claude-code`: fact skill and session hooks). `facts.py`: history imports; see [Integrations](#integrations) for the live switch-over |
| 4. Kafka sink | Config is accepted and validated; shipping to Kafka returns "not available yet". [duckgraphlake](#duckgraphlake) already ingests over HTTP. |

`TestParallelWorktrees` covers three worktrees emitting at the same time: one gap-free stream, every event delivered to the lake once, and each worktree's log holding only its own branch.

Both executable exit checks have tests. Phase 1 (`TestPhase1ExitCriteria`): a re-import adds 0 events, and `facts/events.jsonl` stays byte-identical. Phase 2 (`TestReceiverKilledMidRun`): the receiver dies mid-batch and restarts, and every event is stored exactly once.

## Install

```sh
go install github.com/ako/mxadec/cmd/adc@latest
```

Or build from a checkout with `go build -o dist/ ./cmd/adc`. It needs Go 1.24 or later and runs on Linux, macOS and Windows.

## Quick start

```sh
adc init                                  # writes .adc.toml (source from the git remote)
adc emit gate.passed --subject verify --data '{"kind":"verify","errors":0}'
adc ship --once                           # deliver to every sink, then exit
adc status
```

## Commands

| Command | What it does |
| --- | --- |
| `adc emit <type> [--subject ID] [--data JSON\|@file\|@-]` | Appends one event. Short types get the `dev.adc.` prefix. It prints the event id (`--print` prints the whole envelope). It does nothing when there is no `.adc.toml` or `ADC_DISABLED=1` is set. |
| `adc ship [--sink NAME] [--once]` | Ships unshipped events. Without `--once` it retries with backoff until every sink is caught up (`--max-wait` caps how long). It exits 1 if a sink is still failing. If a daemon already holds the ship lock, it exits 0 and leaves the work to the daemon. |
| `adc daemon [--poll 1s]` | Ships continuously. Each sink backs off on its own: 1 s, 2 s, 4 s and so on, up to 1 hour, or longer if the receiver sends `Retry-After`. |
| `adc status [--json]` | Per sink: offset, events waiting, shipped, dead-lettered, last error, next retry. |
| `adc replay --sink NAME --from <id\|time\|start\|seq:N>` | Rewinds one sink so it resends history, for example to fill a new lake. |
| `adc import <file\|->` | Wraps an existing log. `facts.py` lines get ids derived from their content; CloudEvents lines keep their own id. A second run adds nothing. |
| `adc validate [file\|-] [--strict]` | With no file, checks `.adc.toml` (including inline secrets) and every outbox event. With a file, checks each JSONL envelope. |
| `adc tail [--type fact.*] [-n 10] [--follow=false] [--format short]` | Prints outbox events as they arrive. |
| `adc fact add\|batch\|link\|unlink\|set\|show\|list\|types` | Records and reads facts. See [Traceability](#traceability-facts-agents-record). |
| `adc fact sync [--sink NAME]` | Reads other clones' facts from the lake, so ids continue after theirs. See [Fact ids across clones](#fact-ids-across-clones-adc-fact-sync). |
| `adc install claude-code [--project]` / `adc uninstall claude-code` | Adds (or removes) the `adc-facts` skill and the session hooks in `~/.claude/` (or this repository's `.claude/`). Other hooks stay as they are, and a backup of `settings.json` is kept. |
| `adc hook claude-code` | Run by the hooks: records a `session.*` event from the hook's JSON. It never fails the agent and prints nothing on stdout. |
| `adc receive --out lake.jsonl [--auth env:VAR] [--hmac env:VAR]` | Runs the reference HTTP receiver. `GET ?source=S&type=fact.*` returns stored events, which `sync = "adc"` reads. |
| `adc init [--source URI]` | Writes a starter `.adc.toml`. |
| `adc init --user --lake URL` | Writes the user config, which applies in every repository. |
| `adc ship --background` | Starts a detached `ship --once --quiet` and returns at once. |

Flags may come before or after positional arguments.

## Traceability: facts agents record

A business user wants to know what was asked, how the agent read it, and what was built and tested. Agents record that as facts while they work, using the vocabulary of RoosterV2's `facts.py`:

| Type | Prefix | Statuses (first is the default) |
| --- | --- | --- |
| source (prompt, PRD, ticket) | SRC | active, outdated |
| persona | PER | active, retired |
| requirement | REQ | accepted, proposed, built, verified, deferred, dropped, superseded |
| rule (tag security rules `security`) | RUL | accepted, proposed, built, verified, dropped, superseded |
| decision, assumption, question | DEC, ASM, QST | accepted… / open, confirmed, rejected / open, answered, parked |
| component | CMP | planned, built, removed |
| test | TST | planned, passing, failing, skipped, superseded |
| milestone, slice, integration, risk | MIL, SLC, INT, RSK | see `adc fact types` |

Links read "FROM rel TO": `derived_from`, `refines`, `part_of`, `implements`, `verifies`, `depends_on`, `constrains`, `decided_by`, `assumes`, `answers`, `concerns`, `supersedes`, `mitigates`, `relates_to`. Another project's fact is named by its global id, for example `adc://github.com/acme/ledger#REQ-001`.

```sh
adc fact batch - <<'JSON'          # an agent's reading of a PRD, in one call
{"facts": [
  {"alias": "prd", "type": "source", "title": "Invoicing PRD v2", "anchors": ["docs/prd.md"]},
  {"alias": "void", "type": "requirement", "title": "A clerk can void an issued invoice",
   "body": "Read as: voiding keeps the invoice; nothing is deleted.", "links": ["derived_from:@prd"]},
  {"type": "rule", "title": "Only the owner or a manager may void", "tags": ["security"], "links": ["constrains:@void"]}
]}
JSON
adc fact add component "Invoicing module" -a src/invoicing/ -l implements:REQ-001 -l implements:RUL-001
adc fact add test "Void keeps history" -a src/invoicing/void_test.go -l verifies:REQ-001
adc fact set TST-001 -s passing
adc fact set REQ-001 -s verified
adc fact show REQ-001               # its links, and what links to it
```

Each change is one event: `fact.added` (the whole fact), `fact.changed` (`{"status":{"from","to"}}`, title, body, tags, anchors), `fact.linked` and `fact.unlinked`. Types, statuses, relations and link targets are checked before anything is written. A fact book next to the outbox (`<git dir>/adc/facts.json`) allocates ids and checks links without asking the lake. It is shared by every worktree of the clone, and `adc import` of `facts.py` history seeds it.

### Fact ids across clones: `adc fact sync`

Two people's clones of one repository each have their own book. With `sync` set on the lake's sink, `adc fact sync` reads the project's fact history back from the lake and applies the other clones' events, so ids continue after theirs and their facts can be linked to:

```toml
[[sink]]
name = "lake"
kind = "http"
url = "https://lake.example.com/events/adc"
auth = "file:~/.config/adc/lake-token"
sync = "duckgraphlake"                       # SQL over trace.fact_log; "adc" reads adc receive
sync_auth = "file:~/.config/adc/read-token"  # default: auth
```

- **It runs on its own.** `adc fact add` and `batch` sync first when the last try is over 10 minutes old, waiting at most 5 seconds. A failed sync only warns: the fact is still recorded. The Claude Code `SessionStart` hook also syncs in the background. `--no-sync` skips it.
- **duckgraphlake:** sync posts one SELECT on `trace.fact_log` to `/api/sql` (the sink's host, or `sync_url`). A token scoped to read only that view is enough: `[[scopes]] read = ["trace.fact_log"]`. Run [`adc_views.sql`](lake/duckgraphlake/adc_views.sql) as the lake's `--init` script, because views made over SQL don't survive a restart.
- **Conflicts:** two clones can still allocate one id between syncs, for example while offline. When another clone used an id for a different fact, sync keeps the fact here, leaves that clone's events about the id out, and lists the clash (`adc fact sync` prints every known one). From then on, it takes changes to that id only from the clone that added the fact kept here. In the lake, `trace.conflicts` shows the same clash.
- **Ordering:** changes from other clones are applied in time order. A change older than what the book shows doesn't undo it.

The `adc-facts` skill that `adc install claude-code` writes teaches agents when to record what: the reading of a prompt or PRD at the start, components as they are built, tests as they are written and run. Its example is tested (`TestSkillExampleWorks`).

## Every agent, one lake

The user config (`~/.config/adc/config.toml`, `%AppData%\adc\config.toml` on Windows, or `ADC_USER_CONFIG`) applies in every repository, so one file sends every agent's events to a central lake:

```sh
adc init --user --lake https://lake.example.com/events/adc
echo "$TOKEN" > ~/.config/adc/lake-token && chmod 600 ~/.config/adc/lake-token
adc install claude-code
```

- **In a repository without `.adc.toml`,** the source comes from the git remote (`git@github.com:Acme/Billing.git` becomes `adc://github.com/acme/billing`), and the outbox is the clone's shared one. Outside git, the outbox lives under `~/.local/state/adc/`.
- **In a repository with `.adc.toml`,** the user's sinks are added to the repository's own; a repository sink with the same name wins. A repository sets `project.user_sinks = false` to use only its own sinks, or `project.enabled = false` to record nothing.
- **Secrets** are referenced as `env:NAME` or `file:PATH`. A file must be readable only by its owner. It is read on every request, and it reaches the background ships that hooks start, which an environment variable set in another shell would not.
- **Content per lake:** `content = "metadata"` (the default for http sinks) leaves prompt and tool text out of `session.*` events and marks them `content_omitted`. `content = "full"` (the default for file sinks) sends it. Facts are always sent whole. The outbox keeps everything, so a lake can be switched to `full` and refilled with `adc replay`.

Claude Code's hooks record `session.started`, `session.prompted` (`prompt_chars`, and the prompt under `content`), `session.turn_ended`, `session.subagent_ended` and `session.ended`, with the Claude Code session id. When a turn ends, they start a background ship, so the agent never waits on the network.

## Configuration

`.adc.toml` lives at the repository root and is committed. `adc` finds it by searching upward from the working directory; `--config` or `ADC_CONFIG` overrides the search. Keep secrets out of this file: `auth` and `hmac` reference them as `env:NAME` or `file:PATH`, and loading fails if a value looks like a token or key. The [user config](#every-agent-one-lake) adds sinks for every repository.

```toml
[project]
source = "adc://github.com/ako/roosterv2"   # stable across clones
classification = "internal"                  # public | internal | confidential (default internal)

[outbox]
# path = ".adc/outbox"        # default: <git common dir>/adc/outbox, shared by all worktrees;
                              # .adc/outbox outside git. An explicit path gives each worktree its own.
retain_days = 30              # shipped segments are deleted after this
# segment_max_bytes = 8388608

[redact]
fields = ["phone"]            # added to the built-in deny-list (email, token, password, ...)
# scan = true                 # secret and email scanner over all string values

[[sink]]
name = "repo-log"
kind = "file"
path = "facts/events.jsonl"
format = "data-only"          # write data alone, byte for byte (default: envelope)
# scope = "worktree"          # default: only this worktree's events, offset per worktree; "all": every event
# types = ["fact.*", "assumption.*"]
# max_classification = "confidential"   # file default; other sinks default to internal

[[sink]]
name = "lake"
kind = "http"
url = "https://events.example.org/v1/events"
batch = 100
auth = "env:ADC_HTTP_TOKEN"   # sent as Authorization: Bearer
# key = "source"              # sent as ?key=<source>, so one project's events keep one partition
hmac = "env:ADC_HMAC_KEY"     # X-Adc-Signature: sha256=<hex of the body>
# timeout_s = 30
# allow_http = false          # plain http is refused except for loopback hosts
# content = "metadata"       # http default: session events without prompt/tool text; "full" sends it

[[sink]]
name = "kafka"
kind = "kafka"
brokers = ["broker-1:9092"]
topic = "adc.events"
key = "source"
enabled = false
```

Environment variables:

| Variable | Effect |
| --- | --- |
| `ADC_SINKS=repo-log,lake` | Ship only these sinks, including ones the file disables |
| `ADC_DISABLED=1` | `emit` does nothing |
| `ADC_SESSION` | Session id; by default it comes from `CLAUDE_CODE_SESSION_ID` |
| `ADC_ACTOR` | Actor; by default `agent` inside Claude Code (`CLAUDECODE=1`), otherwise `human:<login>` |
| `ADC_COMMIT` | Commit; by default `git rev-parse --short HEAD` |
| `ADC_BRANCH` | Branch; by default the checked-out branch (empty when HEAD is detached) |
| `ADC_TOOL` | Producer and version, placed before `adc/<version>` in `adctool` |

## Event envelope

```json
{"specversion":"1.0","id":"01JF3K7Q9X2M4T8VYB6N0RZC5D","source":"adc://github.com/ako/roosterv2",
 "type":"dev.adc.assumption.rejected","subject":"ASM-015","time":"2026-12-10T14:03:22Z",
 "dataschema":"adc://schema/fact/1","datacontenttype":"application/json",
 "adcsession":"session_011oK82r","adcactor":"agent","adcbranch":"feature/qr","adccommit":"671364f",
 "adctool":"facts.py/2.1 adc/0.1.0","adcclassification":"internal",
 "adcworktree":"d176a02524bfdbac","adcstream":"b121ffefb6bf8a67","adcseq":412,
 "data":{"because":"QR must refresh every 30 s"}}
```

- `data` bytes are kept exactly as the producer gave them. Only redaction, or a payload that spans several lines, re-encodes it.
- `adcseq` is assigned by the outbox and is gap-free and increasing within `adcstream`, the outbox's random id. Order and gap checks apply per source and stream: separate clones of one project are separate streams.
- `adcbranch` is the branch at emit time. `adcworktree` is a random id for the emitting worktree, kept in its git directory, so it tells apart parallel agents in one clone without exposing local paths.
- `adcredacted: true` marks an event whose data was masked at emit time.
- `adcclassification` carries the project label. A sink skips events above its `max_classification`.
- Unknown attributes pass through untouched.

## Delivery

| Property | How |
| --- | --- |
| No loss | `emit` fsyncs the outbox segment before returning. A torn last line from a crash is ignored, then repaired on the next append. |
| At-least-once | A sink's offset (`.adc/state/<sink>.json`) moves only after the sink acknowledges. |
| Dedupe | The `id` is set once. The reference receiver acknowledges duplicates without storing them again. |
| Ordering | `adcseq` is gap-free per stream (one outbox per clone, shared by its worktrees). |
| Backpressure | 408, 425, 429, 5xx and network errors pause only that sink. |
| Poison events | An event a sink rejects (4xx or 207) three times moves to `.adc/dead/<sink>.jsonl`. If a whole batch is rejected, its events are retried one at a time to find which one is bad. |
| Retention | `ship` deletes segments that every enabled sink has shipped and that are older than `retain_days`. A worktree-scoped sink counts once for each existing worktree that has shipped to it. |

### HTTP sink contract

The sink sends `POST <url>` with `Content-Type: application/cloudevents-batch+json` and a JSON array of envelopes. The receiver answers:

- **2xx**: all events are stored, including ones it already had.
- **207**: some events were refused. The body names them, `{"rejected":[{"id":"…","reason":"…"}]}`; a plain array of ids also works. Every other event counts as stored.
- **400, 409, 413, 415, 422**: the batch is refused. `adc` resends it one event at a time to find the bad ones, which dead-letter after three refusals.
- **Anything else** (401, 403, 404, 429, 5xx, network errors): retry later with backoff, honouring `Retry-After`. These mean the sink or receiver is misconfigured or unavailable, not that the events are bad, so they never dead-letter. `adc status` shows the error.

`adc receive` implements this contract. It checks the bearer token and the HMAC, validates each envelope, drops ids it has already stored (also after a restart), and appends to a JSONL file that `duckgraphlake` can read.

## Parallel agents and worktrees

Agents often work in parallel: in several worktrees of one clone, or in separate clones and containers.

| Where agents run | Outbox | Sequence | Shipping |
| --- | --- | --- | --- |
| Same checkout | Shared | One stream; appends take a file lock | One shipper at a time |
| Worktrees of one clone | Shared, in `<git common dir>/adc/outbox` | One stream | Clone-wide sinks (HTTP, Kafka, `scope = "all"` files) ship once, from whichever worktree runs `adc ship`. Worktree-scoped file sinks ship separately from each worktree. |
| Separate clones or containers | One per clone | One stream per clone | Each clone ships its own events |

- **Each worktree has its own log.** A file sink is worktree-scoped by default: it takes only events emitted in its own worktree and keeps a separate offset there (`.adc/state/<sink>@<worktree>.json`). A tracked `facts/events.jsonl` therefore holds exactly its own branch's events, and a shipper in one worktree never writes into another's files.
- **Two locks.** One lock serves the clone-wide sinks and one serves each worktree's own sinks. While a daemon in one worktree ships to the lake, another worktree's `adc ship --once` still writes its own log and reports the lake as "left to the shipper already running".
- **Removing a worktree loses nothing.** The outbox lives in the clone's git directory, not in the worktree. Deleting a whole clone or container does lose unshipped events, so ship from the `Stop` hook. `adc status` warns when events have not reached every remote sink.
- **Merging branches.** The log is append-only, so tell git to keep both sides' lines when merging:

  ```gitattributes
  facts/events.jsonl merge=union
  ```

- **Fact id collisions are still the producer's problem.** If two branches each create `SLC-010`, the lake receives two `fact.added` events for `source#SLC-010` with different event ids and branches. `adc` delivers both faithfully. Either the lake flags them as a conflict, keyed on the creating event's id, or `facts.py` assigns ids that can't collide.

## duckgraphlake

[duckgraphlake](https://github.com/ako/duckgraphlake) build `3f2fcc7` (or newer) takes `adc`'s HTTP sink as it is: `POST /events/<topic>` accepts `application/cloudevents-batch+json`. Tested end to end against the `3f2fcc7` linux_amd64 release:

```toml
[[sink]]
name = "lake"
kind = "http"
url = "http://127.0.0.1:9495/events/adc"   # https off loopback
auth = "file:~/.config/adc/lake-token"
key = "source"
```

What arrives, in table `local__adc`:

- **Value:** the event's `data`, re-encoded compactly (`facts/events.jsonl` keeps the exact bytes through the file sink).
- **Headers:** every attribute as a `ce_*` header: `ce_id`, `ce_source`, `ce_type`, `ce_subject`, `ce_time`, `ce_dataschema`, and `ce_adcsession`, `ce_adcactor`, `ce_adcbranch`, `ce_adccommit`, `ce_adctool`, `ce_adcclassification`, `ce_adcworktree`, `ce_adcstream`, `ce_adcseq`.
- **Key:** the source.
- **Event views:** one per type, such as `adc.dev_adc_fact_added`, with `event_id`, `event_time`, `subject` and the payload's fields.

Four things to know:

1. **The lake keeps duplicates.** Delivery is at-least-once, and `/events` stores a resent event again. The [traceability views](#traceability-in-the-lake) keep the first record per `ce_id`.
2. **The event views lack provenance.** The schema is the first segment of `ce_source`, so every `adc://…` project shares schema `adc`. The views have no source, session, branch or commit column. Use `trace.events`, or `warpstream.headers`, to tell projects and agents apart.
3. **One bad event refuses the whole batch with 400.** `adc` then resends that batch one event at a time.
4. **The lake answers 400 for problems that aren't the event's fault**, such as the Kafka endpoint being off. `adc` would then dead-letter good events after three tries.

### Traceability in the lake

[`lake/duckgraphlake/adc_views.sql`](lake/duckgraphlake/adc_views.sql) builds views in schema `trace` over `local__adc`. Run it as the lake's init script (`duckgraphlake --init adc_views.sql …`), because views made over SQL don't survive a restart. On a running lake, `psql -h <lake> -p 5433 -U dev lake -f adc_views.sql` applies it once the topic has events.

| View | What it holds |
| --- | --- |
| `trace.events` | Every event once, with provenance columns, and `facts.py` payloads unwrapped |
| `trace.facts` | Each fact's current state per project: type, title, status, body, tags, anchors, sessions |
| `trace.links`, `trace.lineage` | Current links (added, minus removed), within and across projects, with both ends' title and status |
| `trace.requirement_trace` | Per requirement and rule: the agent's interpretation, sources, personas, constraining rules, components, tests and their status, `implemented`, `tested`, and a `trace_state` |
| `trace.coverage` | Per project: active, implemented, implemented and tested, failing, untested, security rules |
| `trace.sessions` | Agent sessions: agent, branch, prompts, facts recorded |
| `trace.conflicts` | One id added with different titles by two clones of a project (see [`adc fact sync`](#fact-ids-across-clones-adc-fact-sync)) |
| `trace.fact_log` | What `adc fact sync` reads: a project's fact events |

```sql
SELECT project, id, title, trace_state, components, tests
FROM trace.requirement_trace WHERE security OR kind = 'requirement' ORDER BY project, id;
```

```
 project                       | id      | title                                | trace_state            | components                           | tests
 adc://github.com/acme/billing | REQ-001 | A clerk can void an issued invoice   | implemented and tested | [CMP-001 Invoicing module [built]]   | [TST-001 Void keeps history [passing]]
 adc://github.com/acme/billing | REQ-002 | Manager sees a monthly void report   | not implemented        | [CMP-002 Reports page [planned]]     | [TST-003 Report totals [planned]]
 adc://github.com/acme/billing | RUL-001 | Only the owner or a manager may void | implemented and tested | [CMP-001 Invoicing module [built]]   | [TST-002 Only owner may void [passing]]
 adc://github.com/acme/billing | RUL-002 | Every void is audit-logged           | not implemented        | []                                   | []
 adc://github.com/acme/ledger  | REQ-001 | Ledger accepts invoice postings      | implemented and tested | [CMP-001 Posting API [built]]        | [TST-001 Posting round-trip [passing]]
```

The views were checked on duckgraphlake 3f2fcc7 with two projects recorded through real Claude Code hooks, and with RoosterV2's 311-event history: 24 requirements implemented and tested, 18 of 22 rules tested and 4 untested. That matches a separate fold of the log. A full replay of one sink (24 duplicates) left every count unchanged.

## Integrations

### `facts.py`

Swap the direct append in `tools/facts.py` for an emit. Keep the old line as `data`, so the `repo-log` data-only sink writes the file exactly as before:

```python
KIND_TO_TYPE = {"add": "fact.added", "set": "fact.changed", "link": "fact.linked",
                "unlink": "fact.unlinked", "reject": "assumption.rejected", "confirm": "assumption.confirmed"}

def event(kind, fid, data):
    at = now()
    line = json.dumps({"at": at, "event": kind, "id": fid, "data": data}, ensure_ascii=False)
    if shutil.which("adc") and os.path.exists(".adc.toml"):
        subprocess.run(["adc", "emit", KIND_TO_TYPE.get(kind, kind if "." in kind else "fact." + kind),
                        "--subject", fid, "--time", at, "--data", line, "--tool", "facts.py/2.1"],
                       check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["adc", "ship", "--once", "--quiet"])
    else:
        with open(EVENTS, "a", encoding="utf-8") as f:
            f.write(line + "\n")
```

Before switching, run `adc import facts/events.jsonl` once. That loads the history into the outbox and moves the `repo-log` sink past it, so no line is written twice.

### Claude Code

```sh
adc install claude-code            # user-wide; --project writes this repository's .claude/
```

This writes `~/.claude/skills/adc-facts/SKILL.md` and adds hooks for `SessionStart`, `UserPromptSubmit`, `Stop`, `SubagentStop` and `SessionEnd` to `~/.claude/settings.json`. Each hook runs `adc hook claude-code`. Running it again changes nothing, and `adc uninstall claude-code` removes exactly what it added. The hooks record nothing in a repository that opts out, or when there is neither a user config nor an `.adc.toml`.

### Go library

```go
c, err := adc.Open(".", "")          // disabled (no-op) when there is no .adc.toml
e, err := c.Emit("gate.passed", map[string]any{"kind": "verify", "errors": 0},
    adc.Options{Subject: "verify", Tool: "mxcli/0.30"})
```

## Layout

| Package | Role |
| --- | --- |
| `event` | Envelope, ULIDs, validation |
| `config` | `.adc.toml` loading, defaults, secret check, outbox location, worktree id |
| `redact` | Field deny-list and secret scanner |
| `outbox` | Segmented, fsync'd, append-only store |
| `sink` | File and HTTP sinks |
| `ship` | Per-sink and per-worktree offsets, locks, backoff, dead letters, replay, status, worktree registry |
| `receiver` | Reference HTTP receiver |
| `facts` | Fact vocabulary (types, statuses, relations) and the fact book |
| `adc` | Producer library: emit, import, facts |
| `internal/cli`, `cmd/adc` | The command line, the Claude Code hook, installer and skill (`internal/cli/assets/SKILL.md`) |
| `lake/duckgraphlake` | Traceability views for the lake |
| `internal/gitinfo`, `internal/ids`, `internal/lock` | git queries, on-disk ids, file locks |

## Open questions from the proposal: what this code assumes

- **Default classification** is `internal`. Shipping is never refused for a missing label.
- **Session id outside Claude Code**: set `ADC_SESSION` (for CI, the run id is a good choice). Otherwise it is left empty.
- **Kafka** waits for phase 4. Use HTTP first, as the proposal recommends.
- **Fact ids across clones** are coordinated through the lake by [`adc fact sync`](#fact-ids-across-clones-adc-fact-sync). It narrows the window for a clash to the time between syncs but doesn't close it. Two clones that both add facts offline can still pick the same id; sync reports that, and nothing yet renumbers a fact.
