# Security

## Reporting a vulnerability

Please do not open a public issue. Report it privately through GitHub:
**Security → Report a vulnerability** on this repository
(https://github.com/vouchagent/VS-Agent-Runtime/security/advisories/new).

Say what you found, how to reproduce it and what it lets someone do. You
should have an answer within five working days. Please give us time to fix
it before you publish.

## Supported versions

Fixes go into the latest release.

## What to know when you run it

- The HTTP API is the only part that listens on a network. It needs a token
  on every data address, and refuses to start without one except on
  `127.0.0.1`. It does not do TLS: put it behind something that does.
- A `viewer` token can read every invocation's input, result, journal and
  state. Give tokens out accordingly.
- Inputs, results and state are stored in the database as written. Do not put
  secrets in them; pass a reference and read the secret inside a step.
- Whoever can write to the database controls the runtime. The command line
  and the Python API act on the database directly and are not subject to
  roles.
- Handlers are your code and run with your process's rights.
