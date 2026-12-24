"""
Connection, transaction and driver layer of danio, for internal use only.

It is based on databases 0.9.0(https://github.com/encode/databases), which is archived.
Copyright © 2019, Encode OSS Ltd. BSD 3-Clause License, see LICENSE.md.

Changes:
* only modules used by danio are kept, `execute()` is implemented by danio's backends
* connection is released if a transaction failed to start, commit or rollback
* values of `execute()` are bound by binding.py, which is much faster for many values
* SQLite: `%` in raw sql is supported
* transaction `mode` is refused by backends which don't support it
"""
