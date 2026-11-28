"""Read local Unix principal grants from trusted configuration files."""

import json
import os
from pathlib import Path
import pwd
import re
import stat

from musegadget.commands import RESERVED_PREFIXES


def read_config(path, limit, name):
    if path is None:
        return None
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o022
                or info.st_uid not in (0, os.geteuid()) or info.st_size > limit):
            raise ValueError(f"unsafe AMuseD {name} configuration")
        with open(fd, "rb", closefd=False) as config:
            data = config.read(limit + 1)
        if len(data) > limit:
            raise ValueError(f"oversize AMuseD {name} configuration")
        return data.decode("utf-8")
    finally:
        os.close(fd)


def _unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key in provider configuration")
        result[key] = value
    return result


def read_provider_grants(path=Path("/etc/amused/providers.json")) -> dict[int, frozenset[str]]:
    data = read_config(path, 64 * 1024, "provider")
    if data is None:
        return {}
    try:
        config = json.loads(data, object_pairs_hook=_unique_keys)
    except RecursionError as exc:
        raise ValueError("provider configuration is too deeply nested") from exc
    if (not isinstance(config, dict) or config.keys() != {"providers"}
            or not isinstance(config["providers"], dict)):
        raise ValueError("expected a single providers object")
    grants = {}
    for name, namespaces in config["providers"].items():
        try:
            uid = pwd.getpwnam(name).pw_uid
        except KeyError:
            raise ValueError(f"unknown provider account {name!r}") from None
        if uid == 0 or uid in grants:
            raise ValueError("provider accounts must have distinct non-root UIDs")
        if (not isinstance(namespaces, list)
                or any(not isinstance(ns, str) or (ns + ".").startswith(RESERVED_PREFIXES)
                       or not re.fullmatch(r"[a-z][a-z0-9_]*", ns) for ns in namespaces)
                or len(namespaces) != len(set(namespaces))):
            raise ValueError(f"invalid namespace list for {name!r}")
        grants[uid] = frozenset(namespaces)
    return grants
