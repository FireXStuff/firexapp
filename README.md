# FireXApp

Core FireX application and task libraries. The `firexkit`, `firex_blaze`,
`firex_bundle_ci`, `firex_keeper`, and `firex_flame` import namespaces are
included in the `firexapp` distribution, along with the `firex_flame_ui`
frontend resource package.

## Development Python

Python 3.14 is the default local development interpreter, configured in
`.python-version`. Python 3.10 remains the minimum supported version; keep shared
source syntax and APIs compatible with it. Ruff and Pyrefly target Python 3.10.

CI uses `registry.gitlab.com/firexstuff/firexapp:3.14`. Unit tests, documentation,
and integration tests run only on Python 3.14; there is no Python 3.10
compatibility test job.

To run unit tests:

```console
uv run --locked --group test python -m pytest tests/unit_tests -k 'not TestProcStats'
```

Run each unit-test tree in a separate process, as CI does, to isolate Celery task
registrations.

## Releases

The version is stored in `pyproject.toml`; tags trigger publication but do
not determine the version.

1. Bump the version:

```console
uv version --bump patch
```

2. Review, commit, and push `pyproject.toml` and `uv.lock`, then wait for the
   untagged pipeline to pass.
3. Tag that exact green commit and push only the release tag:

```console
git tag "$(uv version --short)"
git push origin "refs/tags/$(uv version --short)"
```
Do not use a `v` prefix or `git push --tags`. Published versions and tags are
immutable; fixes require a new version.


