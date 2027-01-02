# Requirements

Every decision in a v2 depot is attached to a verified opaque account created through OpenID Connect or an 8-digit email one-time code. Public tables, API responses, snapshots, and `follow` feeds show only the numeric `account_id`. Your verified contact stays in the instance-local private table `account_links` so maintainers can reach you from the command line if a legal or factual issue arises.

## Who decides

You are a real person with a verified login method that reaches you. You act in good faith. You do not add data, decide, report problems, or ask for erasures to disrupt a depot, mislead its readers, or harass anyone. A decision states what you checked.

## What you add or admit

- Every license is on the allowed list, and you read it yourself ([licenses.md](licenses.md), "What the corpus accepts").
- The item follows every rule of [licenses.md](licenses.md), "Rules".
- The notice carries the copyright line and NOTICE text required by the license, or the reason the work is in the public domain.
- The owner has not refused AI training.
- The item is not made of personal data.
- The item is not output from another company's language model.

When you are unsure, keep the item under review.

A text reserved for testing meets the same rules as an admitted one: snapshots publish it, apart from the texts they are made with, so models are measured on it and never trained on it. Admitting it does not lift the reservation: put it back under review first.

## Admitting is human

A program or an AI assistant may add data, search a depot, and build corpora. Only a human with a verified account may admit or refuse content.

## Erasure requests

A request gives the reason for removal and names the target by text ID, content version, optional JSON Pointer field, and either character offsets or the whole text.
