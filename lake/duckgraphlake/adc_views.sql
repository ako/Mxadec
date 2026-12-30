-- adc traceability views for duckgraphlake.
--
-- adc ships CloudEvents to POST /events/<topic>; with the topic "adc" the
-- lake keeps them in local__adc (attributes as ce_* headers, data as the
-- value). These views turn that stream into the facts agents recorded and
-- answer: which requirements and rules were implemented and tested, in
-- which components, by which agents, across every project.
--
--   trace.events             every event once (the lake does not dedupe; adc delivers at least once)
--   trace.fact_events        fact changes, with facts.py history unwrapped
--   trace.facts              each fact's current state, per project
--   trace.links              current links (added, minus removed), across projects
--   trace.lineage            links with both ends' type, title and status
--   trace.requirement_trace  per requirement and rule: sources, personas, rules,
--                            components, tests, and whether it is implemented and tested
--   trace.coverage           per project: how many requirements and rules are implemented and tested
--   trace.sessions           agent sessions: when, which agent, prompts, facts recorded
--   trace.conflicts          one id added by two clones of a project, with different facts
--   trace.fact_log           what `adc fact sync` reads
--
-- Views made over SQL do not survive a restart, so run this as the lake's
-- init script once the topic has events:
--   duckgraphlake --init adc_views.sql ...
-- or apply it to a running lake:
--   psql -h lake.example.com -p 5433 -U dev lake -f adc_views.sql
-- For another topic, replace local__adc below.

CREATE SCHEMA IF NOT EXISTS trace;

CREATE OR REPLACE VIEW trace.events AS
WITH raw AS (
    SELECT warpstream.headers AS h,
           decode(warpstream.value) AS body,
           warpstream."offset" AS kafka_offset,
           warpstream."timestamp" AS ingested
    FROM local__adc
)
SELECT
    h['ce_id']                                  AS id,
    h['ce_source']                              AS source,
    regexp_replace(h['ce_type'], '^dev\.adc\.', '') AS type,
    h['ce_subject']                             AS subject,
    CAST(h['ce_time'] AS TIMESTAMPTZ)           AS time,
    h['ce_adcsession']                          AS session,
    h['ce_adcactor']                            AS actor,
    h['ce_adctool']                             AS tool,
    h['ce_adcbranch']                           AS branch,
    h['ce_adccommit']                           AS commit,
    h['ce_adcworktree']                         AS worktree,
    h['ce_adcstream']                           AS stream,
    TRY_CAST(h['ce_adcseq'] AS BIGINT)          AS seq,
    coalesce(h['ce_adcclassification'], 'internal') AS classification,
    h['ce_dataschema']                          AS dataschema,
    -- facts.py history is imported whole; its payload is the line's "data"
    CASE WHEN h['ce_dataschema'] = 'adc://schema/facts-py/1'
         THEN json_extract(CAST(body AS JSON), '$.data')
         ELSE CAST(body AS JSON) END            AS data,
    ingested,
    kafka_offset
FROM raw
QUALIFY row_number() OVER (PARTITION BY h['ce_id'] ORDER BY kafka_offset) = 1;

CREATE OR REPLACE VIEW trace.fact_events AS
SELECT
    e.*,
    coalesce(e.subject, e.data->>'id')          AS fact_id,
    {'t': e.time, 's': coalesce(e.seq, 0)}      AS ord,
    -- the status a change leaves the fact in: {"status":{"from","to"}} or "status": "x"
    CASE WHEN e.type = 'fact.added' THEN e.data->>'status'
         WHEN json_type(e.data->'status') = 'OBJECT' THEN e.data->'status'->>'to'
         ELSE e.data->>'status' END            AS new_status
FROM trace.events e
WHERE e.type LIKE 'fact.%' OR e.type LIKE 'assumption.%';

CREATE OR REPLACE VIEW trace.facts AS
SELECT
    source,
    fact_id,
    source || '#' || fact_id                    AS global_id,
    coalesce(max(data->>'type') FILTER (WHERE type = 'fact.added'),
             CASE split_part(fact_id, '-', 1)
                 WHEN 'SRC' THEN 'source' WHEN 'PER' THEN 'persona' WHEN 'MIL' THEN 'milestone'
                 WHEN 'SLC' THEN 'slice' WHEN 'REQ' THEN 'requirement' WHEN 'RUL' THEN 'rule'
                 WHEN 'DEC' THEN 'decision' WHEN 'ASM' THEN 'assumption' WHEN 'QST' THEN 'question'
                 WHEN 'INT' THEN 'integration' WHEN 'TST' THEN 'test' WHEN 'RSK' THEN 'risk'
                 WHEN 'CMP' THEN 'component' END) AS fact_type,
    arg_max(data->>'title', ord)                AS title,
    arg_max(new_status, ord)                    AS status,
    arg_max(data->>'body', ord)                 AS body,
    arg_max(data->>'source', ord)               AS source_ref,
    coalesce(arg_max(CAST(data->'tags' AS VARCHAR[]), ord), [])    AS tags,
    coalesce(arg_max(CAST(data->'anchors' AS VARCHAR[]), ord), []) AS anchors,
    min(time)                                   AS first_recorded,
    max(time)                                   AS last_changed,
    count(*)                                    AS changes,
    list(DISTINCT session) FILTER (WHERE session IS NOT NULL) AS sessions,
    list(DISTINCT regexp_replace(tool, ' adc/.*$', '')) FILTER (WHERE tool IS NOT NULL) AS tools,
    bool_or(type = 'fact.added')                AS added_seen
FROM trace.fact_events
WHERE fact_id IS NOT NULL
GROUP BY source, fact_id;

CREATE OR REPLACE VIEW trace.links AS
WITH ops AS (
    SELECT e.source, e.fact_id AS from_id, l.rel, l."to" AS to_ref, l.note, e.ord, e.time, 1 AS op
    FROM trace.fact_events e,
         unnest(from_json(e.data->'links', '[{"rel":"VARCHAR","to":"VARCHAR","note":"VARCHAR"}]')) AS u(l)
    WHERE e.type = 'fact.added'
    UNION ALL
    SELECT source, fact_id, data->>'rel', data->>'to', data->>'note', ord, time,
           CASE type WHEN 'fact.linked' THEN 1 ELSE -1 END
    FROM trace.fact_events
    WHERE type IN ('fact.linked', 'fact.unlinked')
)
SELECT
    source,
    from_id,
    rel,
    -- another project's fact is named adc://host/owner/repo#ID
    CASE WHEN to_ref LIKE '%://%#%' THEN split_part(to_ref, '#', 1) ELSE source END AS to_source,
    CASE WHEN to_ref LIKE '%://%#%' THEN split_part(to_ref, '#', 2) ELSE to_ref END AS to_id,
    arg_max(note, ord)                          AS note,
    min(time)                                   AS linked_at
FROM ops
WHERE rel IS NOT NULL AND to_ref IS NOT NULL
GROUP BY source, from_id, rel, to_ref
HAVING arg_max(op, ord) = 1;

CREATE OR REPLACE VIEW trace.lineage AS
SELECT
    l.source         AS from_source,
    l.from_id,
    f.fact_type      AS from_type,
    f.title          AS from_title,
    f.status         AS from_status,
    l.rel,
    l.to_source,
    l.to_id,
    t.fact_type      AS to_type,
    t.title          AS to_title,
    t.status         AS to_status,
    l.note,
    l.linked_at
FROM trace.links l
LEFT JOIN trace.facts f ON f.source = l.source AND f.fact_id = l.from_id
LEFT JOIN trace.facts t ON t.source = l.to_source AND t.fact_id = l.to_id;

CREATE OR REPLACE VIEW trace.requirement_trace AS
WITH live AS (
    SELECT * FROM trace.lineage
    WHERE coalesce(from_status, '') NOT IN ('superseded', 'dropped', 'removed', 'rejected')
),
impl AS (
    SELECT to_source, to_id,
           list(DISTINCT from_id || ' ' || from_title || ' [' || from_status || ']')
               FILTER (WHERE from_type = 'component')                         AS components,
           list(DISTINCT from_id || ' ' || from_title || ' [' || from_status || ']')
               FILTER (WHERE from_type <> 'component')                        AS slices,
           list(DISTINCT CASE WHEN from_source <> to_source THEN from_source END)
               FILTER (WHERE from_source <> to_source)                        AS implemented_in_projects,
           bool_or(from_status IN ('built', 'done', 'verified'))              AS any_built
    FROM live WHERE rel = 'implements'
    GROUP BY ALL
),
tests AS (
    SELECT to_source, to_id,
           list(from_id || ' ' || from_title || ' [' || from_status || ']' ORDER BY from_id) AS tests,
           count(*) FILTER (WHERE from_status <> 'skipped')                   AS tests_total,
           count(*) FILTER (WHERE from_status = 'passing')                    AS tests_passing,
           count(*) FILTER (WHERE from_status = 'failing')                    AS tests_failing
    FROM live WHERE rel = 'verifies' AND from_type = 'test'
    GROUP BY ALL
),
out AS (
    SELECT from_source AS source, from_id,
           list(DISTINCT to_id || ' ' || to_title) FILTER (WHERE rel = 'derived_from' AND to_type = 'source') AS sources,
           list(DISTINCT to_id || ' ' || to_title) FILTER (WHERE rel = 'concerns' AND to_type = 'persona')    AS personas,
           list(DISTINCT to_source || '#' || to_id) FILTER (WHERE rel = 'depends_on')                         AS depends_on,
           list(DISTINCT to_id || ' ' || to_title) FILTER (WHERE rel = 'assumes')                             AS assumes
    FROM live GROUP BY ALL
),
rules AS (
    SELECT to_source, to_id,
           list(DISTINCT from_id || ' ' || from_title) AS constrained_by
    FROM live WHERE rel = 'constrains' AND from_type IN ('rule', 'decision')
    GROUP BY ALL
)
SELECT
    r.source                                    AS project,
    r.fact_id                                   AS id,
    r.fact_type                                 AS kind,
    r.title,
    r.status,
    list_contains(r.tags, 'security')           AS security,
    r.body                                      AS interpretation,
    list_sort(coalesce(o.sources, []))                     AS sources,
    list_sort(coalesce(o.personas, []))                    AS personas,
    list_sort(coalesce(rl.constrained_by, []))             AS constrained_by,
    list_sort(coalesce(i.components, []))                  AS components,
    list_sort(coalesce(i.slices, []))                      AS slices,
    coalesce(t.tests, [])                       AS tests,
    coalesce(t.tests_total, 0)                  AS tests_total,
    coalesce(t.tests_passing, 0)                AS tests_passing,
    coalesce(t.tests_failing, 0)                AS tests_failing,
    coalesce(i.any_built, false) OR r.status IN ('built', 'verified') AS implemented,
    coalesce(t.tests_total, 0) > 0 AND t.tests_passing = t.tests_total AS tested,
    CASE
        WHEN r.status IN ('dropped', 'superseded', 'deferred', 'proposed') THEN r.status
        WHEN coalesce(t.tests_failing, 0) > 0 THEN 'tests failing'
        WHEN NOT (coalesce(i.any_built, false) OR r.status IN ('built', 'verified')) THEN 'not implemented'
        WHEN coalesce(t.tests_total, 0) = 0 THEN 'implemented, not tested'
        WHEN t.tests_passing < t.tests_total THEN 'implemented, tests pending'
        ELSE 'implemented and tested'
    END                                         AS trace_state,
    list_sort(coalesce(o.depends_on, []))                  AS depends_on,
    list_sort(coalesce(o.assumes, []))                     AS assumes,
    coalesce(i.implemented_in_projects, [])     AS implemented_in_projects,
    r.sessions,
    r.first_recorded,
    r.last_changed
FROM trace.facts r
LEFT JOIN impl  i  ON i.to_source = r.source AND i.to_id = r.fact_id
LEFT JOIN tests t  ON t.to_source = r.source AND t.to_id = r.fact_id
LEFT JOIN out   o  ON o.source = r.source AND o.from_id = r.fact_id
LEFT JOIN rules rl ON rl.to_source = r.source AND rl.to_id = r.fact_id
WHERE r.fact_type IN ('requirement', 'rule');

CREATE OR REPLACE VIEW trace.coverage AS
SELECT
    project,
    kind,
    count(*) FILTER (WHERE status NOT IN ('dropped', 'superseded', 'deferred'))                AS active,
    count(*) FILTER (WHERE implemented AND status NOT IN ('dropped', 'superseded', 'deferred')) AS implemented,
    count(*) FILTER (WHERE trace_state = 'implemented and tested')                              AS implemented_and_tested,
    count(*) FILTER (WHERE trace_state = 'tests failing')                                       AS tests_failing,
    count(*) FILTER (WHERE trace_state = 'implemented, not tested')                             AS untested,
    count(*) FILTER (WHERE trace_state = 'not implemented')                                     AS not_implemented,
    count(*) FILTER (WHERE security)                                                            AS security_rules
FROM trace.requirement_trace
GROUP BY ALL;

CREATE OR REPLACE VIEW trace.sessions AS
SELECT
    source,
    session,
    min(time)                                                     AS started,
    max(time)                                                     AS last_seen,
    any_value(regexp_replace(tool, ' adc/.*$', '')) FILTER (WHERE type LIKE 'session.%') AS agent,
    any_value(branch)                                             AS branch,
    count(*) FILTER (WHERE type = 'session.prompted')             AS prompts,
    count(*) FILTER (WHERE type LIKE 'fact.%' OR type LIKE 'assumption.%') AS fact_changes,
    list(DISTINCT subject) FILTER (WHERE type = 'fact.added') AS facts_added,
    bool_or(type = 'session.ended')                               AS ended
FROM trace.events
WHERE session IS NOT NULL
GROUP BY source, session;

CREATE OR REPLACE VIEW trace.conflicts AS
SELECT
    source,
    fact_id,
    count(DISTINCT stream)                      AS clones,
    list(DISTINCT data->>'title')               AS titles,
    list(DISTINCT session) FILTER (WHERE session IS NOT NULL) AS sessions
FROM trace.fact_events
WHERE type = 'fact.added'
GROUP BY source, fact_id
HAVING count(DISTINCT stream) > 1 AND count(DISTINCT data->>'title') > 1;

-- What `adc fact sync` reads: every fact event of a project, with
-- facts.py payloads unwrapped. Grant agents' tokens read on this view
-- alone: [[scopes]] read = ["trace.fact_log"].
CREATE OR REPLACE VIEW trace.fact_log AS
SELECT id, source, type, subject, time, stream, seq, CAST(data AS VARCHAR) AS data
FROM trace.events
WHERE type LIKE 'fact.%' OR type LIKE 'assumption.%';
