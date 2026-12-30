# wic-depot

The depot stores texts and items, with their licenses and the decisions on
them, and does the simple work on them: adding, reviewing, tagging, taking
snapshots. It stores metadata in PostgreSQL and immutable text segments on a local directory or S3-compatible object store, served with its web app and worker. Other programs
reach it only over HTTP, as `openapi.yaml` describes. It knows none of them.

Load the skill `depot` before changing its code or a depot's content, and
`depot-sources` before gathering data for the public depot.
