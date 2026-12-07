CREATE TABLE managed_servers (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    host TEXT NOT NULL,
    port INTEGER NOT NULL CHECK(port BETWEEN 1 AND 65535),
    ssh_user TEXT NOT NULL,
    auth_type TEXT NOT NULL CHECK(auth_type IN ('password','key')),
    threads INTEGER NOT NULL CHECK(threads BETWEEN 1 AND 512),
    token_hash TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK(status IN ('queued','installing','waiting','online','failed')),
    detail TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE INDEX managed_servers_status ON managed_servers(status, updated_at);
