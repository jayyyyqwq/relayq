# Security

Report vulnerabilities privately through GitHub's "Report a vulnerability"
button on the Security tab, not in a public issue.

relayq stores job payloads in plain JSON in your database. Do not put secrets
in a payload; put an id in it and let the handler look the secret up.

The database URL is read from the environment or a local `.env` that is
git-ignored. Never put real credentials in `.env.example`.
