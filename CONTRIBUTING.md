# Contributing

Open an issue for a bug or an idea. For a security problem, use the
repository's **Security** tab, **Report a vulnerability**, and never post
personal details in a public issue.

## Every commit: sign off (DCO)

Every commit carries a `Signed-off-by` line with your name and email, added
by `git commit -s`. By it you certify the
[Developer Certificate of Origin](https://developercertificate.org/): you
have the right to submit the change under the project's license.

## Checks

```sh
bun install
uv run pytest -n 4
```

This run leaves out three kinds of tests, each under its marker:

```sh
uv run pytest -n 4 -m long     # each step of each write cut one by one
uv run pytest -m docker        # the images and the Compose files, with a Docker that runs
uv run --group browser playwright install --only-shell chromium
uv run --group browser pytest -m browser     # the pages in a headless Chromium
```

CI runs them all on every push and pull request, and
`scripts/generate_dock_client.py --check`, which fails when the dock's client
is not what the copy of its description gives.

The version is written once, in `pyproject.toml`; `openapi.yaml` repeats it,
and a test holds it to that. A change to the routes that a caller of the
present description would not survive raises the second number, below 1.0.
