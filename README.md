# wic-depot

The depot is where people gather texts and items for training models, and
decide together what enters. Each one carries its license, the person
responsible for it and its credits. Nothing is admitted by a program. A
snapshot names the texts admitted at one moment, so what was made from it
can be made again, and an erasure reaches everything that read a text.

A depot is one SQLite file, served with its web app. The public one is
https://depot.workers-intelligence-commons.org.

There is no login: whoever reaches a depot reads it and writes to it. Out of
the box it is open to its own machine alone.

## With Docker

It takes Git, and Docker with Compose.

```sh
git clone --recurse-submodules https://github.com/Workers-Intelligence-Commons/wic-depot
cd wic-depot
cp .env.example .env
```

In `.env`, fill `DEPOT_NAME`, `DEPOT_MAINTAINER` and
`DEPOT_TAKEDOWN_CONTACT`: the name of your depot, who maintains it, and where
to ask for a takedown. Then start it:

```sh
docker compose up -d --wait
```

The pages are on http://localhost:8000. The depot is kept in a Docker volume,
through every restart and update.

## Without Docker

It takes Git, [uv](https://docs.astral.sh/uv/), and [Bun](https://bun.sh),
which builds the pages the first time. Without Bun, the service answers
everything but the pages.

```sh
git clone --recurse-submodules https://github.com/Workers-Intelligence-Commons/wic-depot
cd wic-depot
uv sync
uv run depot new my-depot.sqlite --name my-depot --maintainer "Your name" --takedown-contact you@example.org
echo "DEPOT=my-depot.sqlite" >> .env
uv run depot serve
```

The pages are on http://localhost:8000. Ctrl+C stops the service.

Each write leaves a file in `my-depot.sqlite.waiting/`, which the next
[backup](#backup) sends. If nothing will back this depot up, say so once, and
no file is kept:

```sh
uv run depot backup --off
```

`uv run depot --help` lists the commands, which work on the depot while it is
served. With Docker, they run as `docker compose exec depot depot --help`.

## A first text

Add the license of your text, with its official text, then the text:

```sh
curl https://creativecommons.org/publicdomain/zero/1.0/legalcode.txt -o cc0.txt
uv run depot license add CC0-1.0 "Creative Commons Zero v1.0 Universal" cc0.txt
curl http://localhost:8000/api/texts -H "Content-Type: application/json" -d '{
  "text": "The quick fox.", "licenses": ["CC0-1.0"],
  "declaration": {"name": "Your name", "email": "you@example.org", "accepted": true}}'
curl http://localhost:8000/v1/about
```

With Docker, the second command is:

```sh
docker compose exec -T depot sh -c 'cat > /tmp/cc0.txt && depot license add CC0-1.0 "Creative Commons Zero v1.0 Universal" /tmp/cc0.txt' < cc0.txt
```

The text waits for a decision on the page Texts.

## Asking it from another program

`openapi.yaml` describes the routes under `/v1/`, with their limits. They
only read, and anyone who reaches the depot may call them. The routes the
pages use are described at `/api/openapi.json`. A body is sent as
`application/json`.

`GET /v1/health` answers 204 with the service's version in the header
`Service-Version`. A program made for one version is served by any other
whose first two numbers are the same.

## On a server

Point a domain name at the server and open its ports 80 and 443. In `.env`,
set `DOMAIN` to that name and `DEPOT_URL` to `https://` and that name. Then:

```sh
docker compose --profile https up -d --wait
```

Caddy gets a certificate for the name and renews it. The depot itself stays
closed to the network. Everyone who reaches the name can write to the depot:
to keep it to some people, put your own login in front.

### Backup

A [wic-dock](https://github.com/Workers-Intelligence-Commons/wic-dock) keeps
the backups. Set its address, `DOCK`, with `https://` when it is on another
machine since the token crosses the network, and `DOCK_TOKEN` in `.env`, run
`docker compose up -d --wait`, then:

```sh
docker compose exec depot depot backup
```

The first run sends the whole depot, the next ones what changed. Run it from
a timer, for example this line of `crontab -e`, every hour:

```
0 * * * * cd /path/to/wic-depot && docker compose exec -T depot depot backup
```

Without Docker, the commands are the same after `uv run`: `uv run depot
backup`, with `DOCK` and `DOCK_TOKEN` in `.env`. If no dock will keep the
backups, `docker compose exec depot depot backup --off` stops the depot from
keeping a file of each write for them.

To check the backups the dock holds, whatever version sent them, have them
restored beside the depot and compared with it row by row. It takes twice the
room of the depot, then removes what it restored:

```sh
docker compose exec depot depot backup --check
```

For a dock run by another Compose file of the same machine, set
`DEPOT_NETWORK` to the name of its network, and `DOCK` to its name there, for
example `DEPOT_NETWORK=wic-dock` and `DOCK=http://dock:8001`.

Without a dock, stop the depot and copy its folder:

```sh
docker compose stop depot
docker compose run --rm -T depot tar -cz -C /data . > depot.tar.gz
docker compose start depot
```

### Restore

The depot is lost, or you want it back as it was. These commands put what is
left of it in a folder of its own, make the depot again from the backups, and
start it. `.env` holds the `DOCK` and `DOCK_TOKEN` of the backups; on a new
machine, clone and fill `.env` first, and leave out the line that moves the
files.

```sh
docker compose stop depot
docker compose run --rm -T depot sh -c 'mkdir /data/before && mv /data/depot.sqlite* /data/before/'
docker compose run --rm -T depot depot restore /data/depot.sqlite &&
  docker compose up -d --wait
```

Without Docker, stop the service, then:

```sh
mkdir before
mv my-depot.sqlite* before/
uv run depot restore my-depot.sqlite && uv run depot serve
```

When the dock keeps the backups of several depots, the restore says so and
lists them: run its line again with `--depot` and the name of yours. `--at`
after the file's name takes the depot back to a change number or a UTC time.

What was written after the last backup is not in the depot restored: it is in
the folder `before`, whose depot, if it still opens, can be read with `DEPOT`
set to its file. Remove that folder once you need nothing from it.

### Update

```sh
git pull --recurse-submodules
docker compose up -d --build --wait
```

Add `--profile https` after `compose` when you use it. When the new version
reads another format of depot, the service says so and does not start:
`docker compose run --rm depot depot upgrade --check` says what the upgrade
does, and `--yes` in place of `--check` does it.

## Settings

Each comes from the environment, else from the `.env` file of the working
folder. `.env.example` lists them all, with those of the containers.

| Setting | What it says |
| --- | --- |
| `DEPOT` | the depot's file |
| `DEPOT_URL` | the public address of the depot's web app |
| `DEPOT_HOSTS` | the names a request may be sent to besides `localhost`, the loopback addresses and the host of `DEPOT_URL`, separated by commas: a request sent to another name is refused, so that no page of another site reaches the depot through your browser |
| `DOCK`, `DOCK_TOKEN` | the address of a [wic-dock](https://github.com/Workers-Intelligence-Commons/wic-dock), and the token it knows the depot by: it keeps the backups and the models of the Translate button |
| `DEPOT_REQUEST_SECONDS`, `DEPOT_REQUEST_BYTES`, `DEPOT_WORKER_BYTES`, `DEPOT_LISTING_BYTES`, `DEPOT_BODY_BYTES`, `DEPOT_CHOICE_SECONDS`, `DEPOT_WRITE_SECONDS`, `DEPOT_CONNECTIONS` | the limits of what a request takes |

## Documents

- [Requirements](docs/requirements.md): what every decision promises
- [Licenses](docs/licenses.md): what a depot accepts, the rules, and who decides
- [Conversations](docs/chat-format.md): how a conversation is recorded
- [The module `depot.api`](docs/api.md)
- [The public depot's web app](docs/web.md): how it is served
- [Contributing](CONTRIBUTING.md): how to change the depot, and its tests

## License

The code and the documents are under
[AGPL-3.0-or-later](LICENSE). The monograms the pages show, which come from
[wic-design-system](https://github.com/Workers-Intelligence-Commons/wic-design-system),
are not: all rights on them are reserved. Whoever passes on the pages under
another name replaces them. [Licenses](docs/licenses.md) lists what the depot
is built from.
