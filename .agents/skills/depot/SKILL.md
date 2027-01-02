---
name: depot
description: Use before changing the depot's code (its migrations, tables, indexes, kinds, repositories, services, commands, worker or web app), and before making any change to a depot's content on someone's behalf.
---

# Working on the depot

## Everything has a person responsible and a license

Every piece of content in the depot, text or not, carries:

- its license, whose full text the depot holds;
- the person responsible for each change to it;
- its credits: the authors of what was added. They are empty when the
  person responsible made it alone, such as a conversation they wrote by
  hand.

The person responsible is always a human, never a model. Authenticated
changes record an opaque `account_id`; personal contact details live only in
private `account_links` records, sealed, and are never returned over HTTP or
copied into public content rows. Looking up who to contact for an account stays a
CLI-only operator command. When you make a change for the user, ask before
using any identity or account information that becomes visible.

A program never decides on a text: only a person admits or refuses it. Never
write code that decides.

## The depot is large

A depot holds terabytes. Every way of reading it (by tag, score, length,
license or anything else) is built for that size: an index, or a measure
kept beside the rows, chosen as the best trade-off between the space it
takes and the speed it gives.

A table never exists only to serve one other query. A separate table
exists because different queries read it, each asking something different.

Store text bodies in immutable segments outside PostgreSQL (a local
directory or an S3-compatible store), never inside PostgreSQL catalog rows.

## Changing the depot's layout

Any change to a table, a column, an index or a constraint is a new numbered
SQL migration in `migrations/` (`NNNN_description.sql`), run by
`depot migrate`:

- never edit a migration that has already been applied;
- write the migration using explicit column names, never through runtime
  code that reflects the current layout;
- keep migrations safe to run against a database that already ran earlier
  migrations, and verify that running `depot migrate` a second time changes
  nothing.

Every table has a primary key.

## Layers and operations

An operation is a service in `src/depot/services/`. The CLI and HTTP routes
(`src/depot/controllers/`) only read input, call the service and return the
result: no business rule lives in them, so the two cannot disagree.

Keep the package boundaries inside `src/depot/`:

- put all SQL in `src/depot/repositories/`. Test: search outside
  `src/depot/repositories/` for `.execute(` or `.executemany(`; any match
  breaks this rule;
- keep static queries prepared (`prepare_threshold=0`); pass `prepare=False`
  only for DDL, utility commands, and dynamically assembled SQL;
- keep `src/depot/domain/`, `src/depot/ports/`, and `src/depot/adapters/`
  free of `psycopg` imports;
- controllers import services and domain types, never repositories or
  adapters;
- services depend on ports rather than concrete adapters; wire concrete
  adapters in `src/depot/runtime.py`.

Work on content gets both a command and a route. Administrative operations
on the whole depot or the machine (migrate, init, worker, account contact
lookup) are commands only.

## What other services ask is a contract

Other services reach a depot only over HTTP, under `/v1/` (including
`/v1/follow/*`), at the address of its web app. `openapi.yaml` describes
those routes, and is the only thing of the depot other services hold. A
route answers exactly what `openapi.yaml` describes, so a contract change
starts in `openapi.yaml`.

These routes only read, and anyone may call them.

## Anyone may send anything

Whoever reaches a depot may be unauthenticated, so every request is held to
be hostile:

- Never execute free-form SQL over HTTP.
- Require narrowing structured filters before scanning segment bodies.
- Cap everything that grows with a request (body bytes, JSON value count,
  page sizes, batch sizes). State each limit in `openapi.yaml` where a
  caller meets it, and return a structured problem response when a request
  exceeds it.
- Run long or bulk work in PostgreSQL-backed background worker jobs
  (`depot worker`), never inside an HTTP request handler.

To test a new route, picture the longest, largest and slowest request it can
get, sent by a hundred callers who then leave. `GET /v1/health` still
answers, others still write, and the service stays healthy a few seconds
later.

## The depot stands alone

The depot imports no code of WPT, of the dock or of the freight, tests
included. Keep one-shot migration tools (`tools/migrate_v1_to_v2.py`) and
the optional `apsw` dependency (`migrate` extra) out of `src/depot/` and out
of production container images.
