# Agent notes

This repo is public. Never commit anything that identifies the owner, the people using a network,
or its machines:

- names, emails, usernames, SSH keys or key fingerprints;
- hostnames, tailnet names (`*.ts.net`), IP addresses, Rex labels or real machine names;
- absolute or machine-specific paths (`/Users/...`, `/home/<user>`, `/scratch/users/<user>`);
- API keys, tokens, sessions, secrets, or anything from `~/.config/compute/`.

Use placeholders in code, docs and examples (`<coordinator>`, `<host>`, `me`). Real settings live
in gitignored files: `hosts.toml`, `docs/`. Before committing, read the diff for any of the above;
if something private was already committed, it must be removed from history, not just deleted.

## Web UI

Every change to the dashboard (`web/`) must work on a phone as well as a desktop. Check each new or
changed view at a narrow width (about 375px): nothing overflows the page sideways, tables and wide
content scroll inside their own container or collapse into stacked rows, tap targets stay usable,
and text doesn't need zooming. Put the narrow-screen rules in `web/src/styles.css` next to the
existing `@media` queries.
