# wic-depot

The depot is where people gather texts and items for training models, and
decide together what enters. Each one carries its license, the person
responsible for it and its credits. Nothing is admitted by a program. A
snapshot names the texts admitted at one moment, so what was made from it
can be made again, and an erasure reaches everything that read a text.

A depot is one SQLite file, served with its web app. The public one is
https://depot.workers-intelligence-commons.org.

## Running it

```
git clone --recurse-submodules https://github.com/Workers-Intelligence-Commons/wic-depot
cd wic-depot
uv sync
uv run depot new FILE --name NAME --maintainer NAME --takedown-contact CONTACT
DEPOT=FILE uv run depot serve
```

The web app needs [Bun](https://bun.sh) the first time, to build its pages.
Without it, the service answers everything but the pages.

| Setting | What it says |
| --- | --- |
| `DEPOT` | the depot's file |
| `DEPOT_URL` | the public address of the depot's web app |
| `DOCK`, `DOCK_TOKEN` | the address of a [wic-dock](https://github.com/Workers-Intelligence-Commons/wic-dock), and the token it knows the depot by: it keeps the backups and the models of the Translate button |

Each comes from the environment, else from the `.env` file of the working
folder. `depot --help` lists the commands.

## Asking it from another program

`openapi.yaml` describes the routes under `/v1/`. They only read, and
anyone may call them.

## Documents

- [Requirements](docs/requirements.md): what every decision promises
- [Licenses](docs/licenses.md): what a depot accepts, the rules, and who decides
- [Conversations](docs/chat-format.md): how a conversation is recorded
- [The module `depot.api`](docs/api.md)
- [The public depot's web app](docs/web.md): how it is served

## Tests

```
bun install
uv run pytest
```
