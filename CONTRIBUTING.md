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
uv run --extra migrate --group browser playwright install --only-shell chromium
uv run --extra migrate --group browser pytest -v
```

CI runs this test suite and builds both `Dockerfile` and `deploy/Dockerfile`
on every push and pull request.

The version is written once, in `pyproject.toml`; `openapi.yaml` repeats it,
and a test holds it to that. A change to the routes that a caller of the
present description would not survive raises the second number, below 1.0.
