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

CI runs this test suite and builds `Dockerfile` on every push and pull request.

The service's version is in `pyproject.toml`. `info.version` in `openapi.yaml`
is the version of the routes, and moves only with them: raise its second
number when you add to `/v1/`. Put a change that a caller of `/v1/` would not
survive under `/v2/`. CI compares `openapi.yaml` with the one of the last tag,
and fails when `/v1/` lost something its callers may use.
