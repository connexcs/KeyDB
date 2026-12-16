#!/usr/bin/env python3
"""Read-only KeyDB audit: configuration, command usage, key shapes, and
(with two or more servers) a sampled check that multi-master peers agree.

Only read-only commands are sent; any other command raises before it is sent.
Values are never printed, only key names.

Usage:
  KEYDB_PASSWORD=... python3 keydb_audit.py --server 10.0.0.1:6379 --server 10.0.0.2:6379
Options:
  --server HOST:PORT   repeat for each server (keys are sampled from all of them)
  --sample N           total random keys to sample, split across servers (default 2000)
  --tls --cacert FILE [--cert FILE --key FILE]
  --json               machine-readable output
Credentials come from KEYDB_USERNAME / KEYDB_PASSWORD, never from arguments.
Python 3.8+, standard library only.
"""
import argparse, json, os, socket, ssl, sys, time
from collections import Counter

READ_ONLY = {"AUTH", "PING", "INFO", "CONFIG", "DBSIZE", "RANDOMKEY", "TYPE", "PTTL",
             "GET", "STRLEN", "HLEN", "HGETALL", "SCARD", "SMEMBERS", "ZCARD", "ZRANGE",
             "LLEN", "LRANGE", "XLEN", "XRANGE"}
MAX_ELEMENTS = 5000          # skip comparing collections bigger than this
MAX_STRING_BYTES = 1024 * 1024   # skip comparing strings bigger than this
CONFIG_KEYS = ["active-replica", "multi-master", "tls-replication", "repl-backlog-size",
               "repl-timeout", "enable-motd", "protected-mode", "bind", "server-threads",
               "maxmemory", "maxmemory-policy", "appendonly", "save"]


class Conn:
    def __init__(self, hostport, args):
        host, port = hostport.rsplit(":", 1)
        self.name = hostport
        raw = socket.create_connection((host, int(port)), timeout=10)
        if args.tls:
            ctx = ssl.create_default_context(cafile=args.cacert)
            if args.cert:
                ctx.load_cert_chain(args.cert, args.key)
            raw = ctx.wrap_socket(raw, server_hostname=host)
        self.sock, self.f = raw, raw.makefile("rb")
        pw = os.environ.get("KEYDB_PASSWORD")
        if pw:
            user = os.environ.get("KEYDB_USERNAME")
            reply = self.cmd("AUTH", *( [user, pw] if user else [pw] ))
            if isinstance(reply, RespError):
                raise SystemExit(f"{self.name}: AUTH failed: {reply}")
        # probe so a server that needs auth (NOAUTH etc.) fails clearly instead of later
        reply = self.cmd("PING")
        if isinstance(reply, RespError):
            raise SystemExit(f"{self.name}: authentication required (set KEYDB_PASSWORD): {reply}")

    def cmd(self, *args):
        name = str(args[0]).upper()
        if name not in READ_ONLY or (name == "CONFIG" and str(args[1]).upper() != "GET"):
            raise RuntimeError(f"refusing non-read-only command {name}")
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.sock.sendall(out)
        return self._read()

    def _read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError(f"{self.name}: connection closed")
        t, rest = line[:1], line[1:-2]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            return RespError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            return None if n < 0 else self.f.read(n + 2)[:-2]
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self._read() for _ in range(n)]
        raise ValueError(f"unexpected reply {line!r}")


class RespError(str):
    pass


def info(conn, section):
    raw = conn.cmd("INFO", section)
    if isinstance(raw, RespError):
        return {}
    out = {}
    for line in raw.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def config(conn):
    res = {}
    for key in CONFIG_KEYS:
        r = conn.cmd("CONFIG", "GET", key)
        if isinstance(r, RespError):
            return {"_error": str(r)}
        if r:
            res[r[0].decode()] = r[1].decode()
    return res


WILDCARD_BINDS = {"0.0.0.0", "*", "::", "::*", "*:*"}


def config_flags(cfg, repl=None):
    flags = []
    if cfg.get("_error"):
        return [f"CONFIG GET not permitted ({cfg['_error']}); config checks skipped"]
    if cfg.get("enable-motd") == "yes":
        flags.append("enable-motd is on: server fetches http://api.keydb.dev at startup")
    mm = "yes" in (cfg.get("multi-master"), cfg.get("active-replica"))
    if mm and cfg.get("tls-replication") != "yes":
        flags.append("active-replica/multi-master without tls-replication: replication traffic is unencrypted")
    try:
        repl = repl or {}
        replicating = (mm or repl.get("role") in ("slave", "replica")
                       or int(repl.get("connected_slaves", 0) or 0) > 0)
        if replicating and int(cfg.get("repl-backlog-size", "0")) <= 1024 * 1024:
            flags.append("repl-backlog-size is 1 MB or less: short link outages force full resyncs")
    except ValueError:
        pass
    if cfg.get("protected-mode") == "no":
        binds = cfg.get("bind", "").split()
        if not binds:
            flags.append("protected-mode off with no bind address")
        elif any(b.lstrip("-") in WILDCARD_BINDS for b in binds):
            flags.append("protected-mode off with a wildcard bind address "
                         f"({cfg['bind']}): the server is reachable on all interfaces")
    return flags


def commandstats(conn):
    stats = []
    for k, v in info(conn, "commandstats").items():
        if not k.startswith("cmdstat_"):
            continue
        fields = dict(p.split("=") for p in v.split(","))
        stats.append((k[8:], int(fields.get("calls", 0)), float(fields.get("usec_per_call", 0))))
    return sorted(stats, key=lambda s: -s[1])


def command_flags(stats):
    calls = {name: c for name, c, _ in stats}
    flags = []
    if calls.get("scan"):
        flags.append(f"SCAN called {calls['scan']:,} times: lookups that scan cost time proportional to the whole keyspace")
    if calls.get("keys"):
        flags.append(f"KEYS called {calls['keys']:,} times: blocks the server for a full keyspace walk")
    for c in ("eval", "evalsha", "script"):
        if calls.get(c):
            flags.append(f"{c.upper()} used {calls[c]:,} times: Lua scripting is in use (several open CVEs)")
    return flags


def fetch(conn, key):
    """Return (type, has_ttl, comparable_value) or (type, has_ttl, SKIP)."""
    t = conn.cmd("TYPE", key)
    t = t if isinstance(t, str) else str(t)
    if t == "none":
        return ("none", False, None)
    has_ttl = conn.cmd("PTTL", key) not in (-1,)
    if t == "string":
        n = conn.cmd("STRLEN", key)
        if isinstance(n, int) and n > MAX_STRING_BYTES:
            return (t, has_ttl, "SKIP")
        return (t, has_ttl, conn.cmd("GET", key))
    size_cmd, read = {
        "hash": ("HLEN", lambda: sorted(_pairs(conn.cmd("HGETALL", key)))),
        "set": ("SCARD", lambda: sorted(conn.cmd("SMEMBERS", key))),
        "zset": ("ZCARD", lambda: _pairs(conn.cmd("ZRANGE", key, 0, -1, "WITHSCORES"))),
        "list": ("LLEN", lambda: conn.cmd("LRANGE", key, 0, -1)),
        "stream": ("XLEN", lambda: conn.cmd("XRANGE", key, "-", "+")),
    }.get(t, (None, None))
    if size_cmd is None:
        return (t, has_ttl, "UNSUPPORTED")
    if conn.cmd(size_cmd, key) > MAX_ELEMENTS:
        return (t, has_ttl, "SKIP")
    return (t, has_ttl, read())


def _pairs(flat):
    return [(flat[i], flat[i + 1]) for i in range(0, len(flat), 2)]


def sample_keys(conn, n):
    keys = set()
    for _ in range(n * 2):
        k = conn.cmd("RANDOMKEY")
        if k is None:
            break
        if isinstance(k, RespError) or not isinstance(k, bytes):
            continue
        keys.add(k)
        if len(keys) >= n:
            break
    return sorted(keys)


def shape(conn, keys):
    types, ttl, segs, first = Counter(), 0, Counter(), Counter()
    for k in keys:
        types[(conn.cmd("TYPE", k))] += 1
        if conn.cmd("PTTL", k) not in (-1, -2):
            ttl += 1
        parts = k.decode(errors="replace").split(":")
        segs[len(parts)] += 1
        first[parts[0]] += 1
    return {"types": dict(types), "with_ttl_pct": round(100 * ttl / max(len(keys), 1), 1),
            "segments": dict(sorted(segs.items())), "top_first_segment": first.most_common(10)}


def compare(source, peers, keys, rechecks=2, pause=0.3):
    """Report keys that still differ after re-checks (filters out in-flight writes and expiries)."""
    results = {}
    for peer in peers:
        suspects = []
        skipped = 0
        unsupported = 0
        for k in keys:
            a, b = fetch(source, k), fetch(peer, k)
            # only skip when both sides hold a large collection of the same type;
            # a missing key or type mismatch is still reported
            if a[0] == b[0] and a[2] == "SKIP" and b[2] == "SKIP":
                skipped += 1
                continue
            if a[0] == b[0] and a[2] == "UNSUPPORTED":
                unsupported += 1
                continue
            if a[0] != b[0] or a[2] != b[2]:
                suspects.append(k)
        for _ in range(rechecks):
            if not suspects:
                break
            time.sleep(pause)
            suspects = [k for k in suspects if _differs(source, peer, k)]
        kinds = Counter(_kind(source, peer, k) for k in suspects)
        results[peer.name] = {"checked": len(keys) - skipped - unsupported, "skipped_large": skipped,
                              "skipped_unsupported_type": unsupported,
                              "differing": len(suspects), "by_kind": dict(kinds),
                              "examples": [k.decode(errors="replace") for k in suspects[:10]]}
    return results


def _differs(a, b, k):
    x, y = fetch(a, k), fetch(b, k)
    return x[0] != y[0] or x[2] != y[2]


def _kind(a, b, k):
    x, y = fetch(a, k), fetch(b, k)
    if x[0] == "none" or y[0] == "none":
        return "missing on one side"
    if x[0] != y[0]:
        return "type differs"
    return "value differs"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--server", action="append", required=True)
    p.add_argument("--sample", type=int, default=2000)
    p.add_argument("--tls", action="store_true")
    p.add_argument("--cacert"); p.add_argument("--cert"); p.add_argument("--key")
    p.add_argument("--json", action="store_true")
    args = p.parse_args()
    if args.sample < 1:
        p.error("--sample must be at least 1")

    conns = [Conn(s, args) for s in args.server]
    report = {"servers": {}}
    for c in conns:
        srv = info(c, "server")
        stats = commandstats(c)
        cfg = config(c)
        report["servers"][c.name] = {
            "version": srv.get("redis_version"), "uptime_days": srv.get("uptime_in_days"),
            "keyspace": info(c, "keyspace"), "config": cfg,
            "top_commands": [{"cmd": n, "calls": k, "usec_per_call": u} for n, k, u in stats[:25]],
            "flags": config_flags(cfg, info(c, "replication")) + command_flags(stats),
        }
    # sample from every server so keys that exist on only one side are seen too
    # distribute exactly --sample keys: the first (sample % n) servers take one extra
    base, extra = divmod(args.sample, len(conns))
    samples = {c.name: sample_keys(c, base + (1 if i < extra else 0)) if base + (1 if i < extra else 0) else []
               for i, c in enumerate(conns)}
    keys = sorted(set().union(*samples.values()))
    report["sampled_keys"] = len(keys)
    # each server's shape comes from its own sample, so peer-only keys don't show as "none"
    report["key_shape"] = {c.name: shape(c, samples[c.name]) for c in conns}
    if len(conns) > 1:
        report["divergence"] = compare(conns[0], conns[1:], keys)

    if args.json:
        print(json.dumps(report, indent=2, default=str))
        return
    for name, s in report["servers"].items():
        print(f"\n== {name}  (version {s['version']}, up {s['uptime_days']} days)")
        for db, v in s["keyspace"].items():
            print(f"   {db}: {v}")
        print("   config: " + ", ".join(f"{k}={v}" for k, v in s["config"].items()))
        print("   top commands (calls, usec/call):")
        for c in s["top_commands"][:15]:
            print(f"     {c['cmd']:<20} {c['calls']:>14,}  {c['usec_per_call']:>9.2f}")
        for f in s["flags"]:
            print(f"   ! {f}")
    for name, ks in report["key_shape"].items():
        print(f"\n== key shape on {name} (its own random sample of {len(samples[name])} keys)")
        print(f"   types: {ks['types']}   with TTL: {ks['with_ttl_pct']}%")
        print(f"   ':'-segments per key: {ks['segments']}")
        print(f"   most common first segment: {ks['top_first_segment']}")
    for peer, d in report.get("divergence", {}).items():
        print(f"\n== {conns[0].name} vs {peer}: {d['differing']} of {d['checked']} sampled keys differ"
              f" (still different after re-checks; {d['skipped_large']} large collections and"
              f" {d['skipped_unsupported_type']} keys of unsupported types skipped)")
        for kind, n in d["by_kind"].items():
            print(f"   {kind}: {n}")
        for k in d["examples"]:
            print(f"   e.g. {k}")


if __name__ == "__main__":
    main()
