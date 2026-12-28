# Contributing

Thank you for helping. Bug reports, fixes, documentation and new adapters are all welcome.

## Set up

```
git clone https://github.com/vouchagent/VS-Agent-Runtime
cd VS-Agent-Runtime
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
pytest
```

To run the suite on PostgreSQL as well, point it at a database made for the
purpose. **The tests drop and recreate the runtime's tables**, so never use a
database that holds anything you want:

```
docker run -d --rm -e POSTGRES_PASSWORD=vsrt -e POSTGRES_DB=vsrt -p 127.0.0.1:55439:5432 postgres:17
VSRT_TEST_POSTGRES_URL=postgresql://postgres:vsrt@127.0.0.1:55439/vsrt pytest
```

## What a change needs

- A test that fails without it. Anything that touches the store must pass on
  both SQLite and PostgreSQL.
- No new required dependency. The core uses the standard library only; put
  anything else behind an extra.
- A change to the tables goes in `MIGRATIONS` in `src/vsruntime/store/base.py`
  as a new number. Never edit a migration that has been released.
- A change to how the journal is written or replayed must keep invocations
  that are already in flight working, and needs a test that shows it.
- An entry in `CHANGELOG.md`, and the README updated if behaviour changed.
  Say plainly what is not done or not tested.

## Pull requests

Keep each one to a single purpose. Describe what it changes and how you
checked it. By contributing you agree that your work is licensed under the
Apache License 2.0.

## Releasing

1. Set the version in `pyproject.toml`, `src/vsruntime/__init__.py`,
   `sdk/typescript/package.json` and the chart's `Chart.yaml`, and add the
   release to `CHANGELOG.md`.
2. Check the package: `python -m build && twine check dist/*`.
3. Tag `vX.Y.Z` and publish a GitHub release for the tag.

The tag makes `.github/workflows/image.yml` push the container image to
`ghcr.io/vouchagent/vs-agent-runtime`. The release makes
`.github/workflows/publish.yml` build and check the Python package.

**Uploading to PyPI** is switched off until it is set up once, by an owner of
the repository:

1. On pypi.org, add a *trusted publisher* for the project `vs-agent-runtime`
   (for a project that does not exist yet: Account, Publishing, "Add a new
   pending publisher"): owner `vouchagent`, repository `VS-Agent-Runtime`,
   workflow `publish.yml`, environment `pypi`.
2. In the repository, create an environment named `pypi` (Settings,
   Environments) and a repository variable `PYPI_PUBLISH` with the value
   `true` (Settings, Secrets and variables, Actions, Variables).

After that every published release is uploaded, with no token stored
anywhere. To upload one by hand instead: `twine upload dist/*` with a PyPI
API token.

**Publishing the TypeScript SDK to npm** is switched off in the same way.
The name `vs-agent-runtime` was free on 28 December 2026. Once, by an owner:

1. Publish the first version by hand from `sdk/typescript`, signed in to npm:
   `npm install && npm run build && npm publish`. npm needs the package to
   exist before a trusted publisher can be added to it.
2. On npmjs.com, in the package's settings, add a *trusted publisher*:
   GitHub Actions, organisation `vouchagent`, repository `VS-Agent-Runtime`,
   workflow `npm.yml`, environment `npm`.
3. In the repository, create an environment named `npm` and a repository
   variable `NPM_PUBLISH` with the value `true`.

After that `.github/workflows/npm.yml` publishes every release, with no
token stored. Until then it only builds the package and lists its files.

## Security

Do not open a public issue for a vulnerability. See [SECURITY.md](SECURITY.md).
