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

## Security

Do not open a public issue for a vulnerability. See [SECURITY.md](SECURITY.md).
