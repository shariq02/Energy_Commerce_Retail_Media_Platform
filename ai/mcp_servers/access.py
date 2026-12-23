"""Which agent may start which server, and the environment that a server gets.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: October 2026

The grant table is `servers.yml`. The runtime asks `require` before it starts a
server, and the server asks `check_start` when it starts, so a server never runs for
an agent that has no grant. The agent id is set by the runtime in the environment of
the subprocess; a model cannot set it.

This is the one module of the tool servers that reads `.env`. `spawn_env` gives the
environment of one server: the server name, the agent id, the path of the project
and, for a server that reads Databricks, the host, the HTTP path and the token of
that server only. The subprocess inherits no other secret, because the SDK passes
only six plain variables besides this environment. `.env` is read at every call, so
a changed token works at the next start. Library only.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from pathlib import Path

from dotenv import dotenv_values

from ai.tools import common as cm

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = REPO_ROOT / ".env"
SHARED_KEYS = ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_CATALOG")
REQUIRED_SHARED = ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH")


class GrantDenied(Exception):
    """An agent asked for a server that its grant does not list."""


class MissingCredential(Exception):
    """A key that a server needs is not in `.env`; the message names the key only."""


def is_allowed(
    agent_id: str, server: str, scopes: Mapping[str, cm.ServerScope] | None = None
) -> bool:
    scope = (scopes or cm.load_scopes()).get(server)
    return scope is not None and agent_id in scope.allowed_agents


def require(
    agent_id: str, server: str, scopes: Mapping[str, cm.ServerScope] | None = None
) -> None:
    if not is_allowed(agent_id, server, scopes):
        raise GrantDenied(f"{agent_id or 'no agent'} may not start {server}")


def check_start(server: str, env: Mapping[str, str] | None = None) -> None:
    """Stop the process with exit code 2 when its agent has no grant."""
    agent = (env if env is not None else os.environ).get(cm.AGENT_KEY, "")
    try:
        require(agent, server)
    except GrantDenied as exc:
        sys.stderr.write(f"{exc}\n")
        raise SystemExit(2) from None


def load_values(path: Path = ENV_FILE) -> dict[str, str]:
    return {k: v for k, v in dotenv_values(path).items() if v}


def spawn_env(
    agent_id: str,
    server: str,
    values: Mapping[str, str] | None = None,
    scopes: Mapping[str, cm.ServerScope] | None = None,
) -> dict[str, str]:
    """The environment for `server` started for `agent_id`; raises GrantDenied."""
    require(agent_id, server, scopes)
    values = load_values() if values is None else values
    env = {
        "PYTHONPATH": str(REPO_ROOT),
        cm.SERVER_KEY: server,
        cm.AGENT_KEY: agent_id,
    }
    key = cm.TOKEN_KEYS.get(server)
    if key is not None:
        missing = [k for k in (*REQUIRED_SHARED, key) if not values.get(k)]
        if missing:
            raise MissingCredential(f"{server}: .env has no {', '.join(missing)}")
        env.update({k: values[k] for k in SHARED_KEYS if values.get(k)})
        env[key] = values[key]
    return env
