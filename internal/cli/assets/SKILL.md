---
name: adc-facts
description: Record what you understood and built as traceable facts with the adc CLI - the source (prompt, PRD, ticket), your reading of it as requirements, personas, business and security rules, decisions, assumptions and questions, then the components that implement them and the tests that verify them. Use whenever you start work from a prompt, PRD or ticket, when you settle a requirement or rule, when you build or change a component, and when you write or run tests.
---

# Recording facts with adc

A business user reads these facts in a central lake to answer: *what was
asked, how did the agent read it, which requirements were built and
tested, in which components, and under which rules?* Record facts as you
work, not at the end. Each command is one event; it is quick and never
waits on the network. If `adc` reports that it is disabled, carry on
without it.

Start by looking at what is already recorded, so you reuse ids instead of
adding duplicates:

```sh
adc fact list                 # everything, by id
adc fact list --type requirement --status accepted
adc fact show REQ-003         # one fact, its links, and what links to it
adc fact types                # all types, statuses and relations
```

## 1. When work starts from a prompt, PRD or ticket: record your reading

Record the source, then what you read in it, in one batch. Aliases
(`@name`) let facts in the batch point at each other. Write the body as
*your interpretation* in plain language a business user can check: what
you take the requirement to mean, its acceptance criteria, and what you
are not doing. Quote the source line in `source`.

```sh
adc fact batch - <<'JSON'
{"facts": [
  {"alias": "prd", "type": "source", "title": "Invoicing PRD v2", "anchors": ["docs/prd.md"]},
  {"alias": "clerk", "type": "persona", "title": "Billing clerk", "links": ["derived_from:@prd"]},
  {"alias": "void", "type": "requirement", "title": "A clerk can void an issued invoice",
   "body": "Read as: voiding marks the invoice void and keeps it; nothing is deleted. Accepted when a voided invoice shows as void and its history is kept.",
   "source": "PRD 3.2: 'clerks must be able to cancel invoices'",
   "links": ["derived_from:@prd", "concerns:@clerk"]},
  {"alias": "own", "type": "rule", "title": "Only the invoice owner or a manager may void it", "tags": ["security"],
   "links": ["derived_from:@prd", "constrains:@void"]},
  {"type": "assumption", "title": "'Cancel' in the PRD means void, not delete", "links": []},
  {"type": "question", "title": "Can a paid invoice be voided?", "links": ["concerns:@void"]}
]}
JSON
```

- **source**: the prompt, PRD, ticket or conversation. For a chat prompt, title it with its gist.
- **requirement**: one testable thing the product must do. Split compound asks.
- **rule**: a business or security rule. Tag security rules `security` (`-t security`): access control, data protection, input validation, secrets, audit.
- **persona**: a kind of user the work serves.
- **assumption**: something you took as true without being told. A requirement that rests on it links `assumes:ASM-…`.
- **question**: something only a human can settle. Ask it, and record the answer as a `decision` that `answers:QST-…`.
- **decision**: a choice made and why (in `body`); the facts it settles link `decided_by:DEC-…`.

## 2. When you build: record components and what they implement

A component is a part of the solution a business user would recognise: a
module, page, service, API, microflow group. Anchor it to where it lives.

```sh
adc fact add component "Invoicing module" -a src/invoicing/ -l implements:REQ-001 -l implements:RUL-001
adc fact set CMP-001 -s built -a src/invoicing/void.go
adc fact set REQ-001 -s built
```

Link an existing component with `adc fact link CMP-001 implements REQ-004`.

## 3. When you write or run tests: record what they verify

```sh
adc fact add test "Voiding keeps the invoice and its history" -a src/invoicing/void_test.go:TestVoidKeepsHistory -l verifies:REQ-001
adc fact add test "A clerk cannot void another clerk's invoice" -a src/invoicing/void_test.go:TestVoidOwnerOnly -l verifies:RUL-001
adc fact set TST-001 -s passing      # or failing, skipped
adc fact set REQ-001 -s verified     # once its tests pass
```

## Statuses

- requirement, rule: proposed -> accepted -> built -> verified (or deferred, dropped, superseded)
- component: planned -> built (or removed)
- test: planned -> passing / failing / skipped
- assumption: open -> confirmed / rejected; question: open -> answered / parked

## Rules of thumb

- Never delete or rewrite history: when a requirement changes, add the new one with `supersedes:REQ-…` and set the old one `superseded`.
- Keep titles short and in the user's language; put your reading in `body`.
- A fact in another repository is named by its global id, e.g. `adc://github.com/acme/ledger#REQ-004`.
- Do not record secrets or personal data in facts.
