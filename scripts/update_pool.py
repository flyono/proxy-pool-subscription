#!/usr/bin/env python3
"""Aggregate publicly published proxy nodes into subscription files.

Sources are public aggregator feeds. Nodes are deduplicated, checked for
basic TCP reachability, sorted by connect latency, and capped so clients
stay responsive. TCP reachability does not guarantee a node will work for
a given protocol or destination; clients should use the AUTO url-test
group in clash.yaml.
"""
from __future__ import annotations

import base64
import collections
import concurrent.futures
import datetime as dt
import json
import os
import re
import socket
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
MAX_NODES = int(os.environ.get("MAX_NODES", "300"))
CHECK_TIMEOUT = float(os.environ.get("CHECK_TIMEOUT", "2.5"))
CHECK_WORKERS = int(os.environ.get("CHECK_WORKERS", "80"))
REPO_SLUG = os.environ.get("REPO_SLUG", "flyono/proxy-pool-subscription")
BRANCH = os.environ.get("BRANCH", "main")

URI_SOURCES = [
    ("MetaFetch", "https://raw.githubusercontent.com/lanzm/MetaFetch/master/list.txt"),
    ("NodesRadar", "https://radarhub.top/v2ray.txt"),
    ("awesome-vpn", "https://raw.githubusercontent.com/awesome-vpn/awesome-vpn/master/all"),
    ("free-vpn-subscriptions", "https://github.com/Au1rxx/free-vpn-subscriptions/raw/main/output/v2ray-base64.txt"),
]

CLASH_SOURCES = [
    ("MetaFetch", "https://raw.githubusercontent.com/lanzm/MetaFetch/master/list.meta.yml"),
    ("NodesRadar", "https://radarhub.top/clash.yaml"),
    ("awesome-vpn", "https://raw.githubusercontent.com/awesome-vpn/awesome-vpn/master/clash.yaml"),
    ("free-vpn-subscriptions", "https://github.com/Au1rxx/free-vpn-subscriptions/raw/main/output/clash.yaml"),
]

ALLOWED_SCHEMES = {"ss", "vmess", "vless", "trojan", "hysteria2", "hy2", "tuic", "anytls"}


def fetch_text(url: str) -> str:
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "proxy-pool-subscription/1.0 (+https://github.com/%s)" % REPO_SLUG},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read().decode("utf-8", "ignore")
        except Exception as exc:  # noqa: BLE001 - report source failures in status
            last_error = exc
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"fetch failed: {url}: {last_error}")


def maybe_decode_base64(text: str) -> str:
    if "://" in text:
        return text
    compact = re.sub(r"\s+", "", text.strip())
    if not compact:
        return text
    try:
        padded = compact + "=" * (-len(compact) % 4)
        decoded = base64.b64decode(padded, validate=False).decode("utf-8", "ignore")
        return decoded if "://" in decoded else text
    except Exception:
        return text


def uri_endpoint(uri: str) -> tuple[str, int] | None:
    scheme = uri.split("://", 1)[0].lower()
    try:
        if scheme == "vmess":
            payload = uri.split("://", 1)[1].split("#", 1)[0].strip()
            padded = payload + "=" * (-len(payload) % 4)
            data = json.loads(base64.b64decode(padded).decode("utf-8", "ignore"))
            host = str(data.get("add") or "").strip()
            port = int(data.get("port"))
            return (host, port) if host else None
        parsed = urllib.parse.urlparse(uri)
        if parsed.hostname and parsed.port:
            return parsed.hostname, int(parsed.port)
    except Exception:
        return None
    return None


class EndpointChecker:
    def __init__(self) -> None:
        self.cache: dict[tuple[str, int], float | None] = {}

    def check_one(self, endpoint: tuple[str, int]) -> float | None:
        host, port = endpoint
        start = time.monotonic()
        try:
            with socket.create_connection((host, port), timeout=CHECK_TIMEOUT):
                return (time.monotonic() - start) * 1000
        except Exception:
            return None

    def check_many(self, endpoints: set[tuple[str, int]]) -> dict[tuple[str, int], float | None]:
        todo = [ep for ep in endpoints if ep not in self.cache]
        if todo:
            with concurrent.futures.ThreadPoolExecutor(max_workers=CHECK_WORKERS) as pool:
                for endpoint, latency in zip(todo, pool.map(self.check_one, todo)):
                    self.cache[endpoint] = latency
        return {ep: self.cache.get(ep) for ep in endpoints}


UDP_SCHEMES = {"hysteria2", "hy2", "tuic"}


def round_robin_by_source(items: list[tuple[float, str, object]], limit: int) -> list:
    """items are (latency, source, value); keep source diversity."""
    grouped: dict[str, list[tuple[float, object]]] = collections.defaultdict(list)
    order: list[str] = []
    for latency, source, value in items:
        if source not in grouped:
            order.append(source)
        grouped[source].append((latency, value))
    for source in order:
        grouped[source].sort(key=lambda item: item[0])
    kept = []
    index = 0
    while len(kept) < limit:
        progressed = False
        for source in order:
            bucket = grouped[source]
            if index < len(bucket):
                kept.append(bucket[index][1])
                progressed = True
                if len(kept) >= limit:
                    break
        if not progressed:
            break
        index += 1
    return kept


def collect_uris(checker: EndpointChecker) -> tuple[list[str], dict]:
    seen: dict[str, tuple[str, str]] = {}
    source_counts: dict[str, int] = {}
    errors: dict[str, str] = {}
    for name, url in URI_SOURCES:
        try:
            text = maybe_decode_base64(fetch_text(url))
        except Exception as exc:
            errors[name] = str(exc)
            source_counts[name] = 0
            continue
        count = 0
        for line in text.splitlines():
            uri = line.strip()
            if "://" not in uri:
                continue
            scheme = uri.split("://", 1)[0].lower()
            if scheme not in ALLOWED_SCHEMES:
                continue
            count += 1
            key = uri.split("#", 1)[0]
            seen.setdefault(key, (uri, name))
        source_counts[name] = count

    candidates: list[tuple[str, str, tuple[str, int]]] = []
    for uri, source in seen.values():
        endpoint = uri_endpoint(uri)
        if endpoint:
            candidates.append((uri, source, endpoint))

    tcp_candidates = [
        (uri, source, ep)
        for uri, source, ep in candidates
        if uri.split("://", 1)[0].lower() not in UDP_SCHEMES
    ]
    latencies = checker.check_many({ep for _, _, ep in tcp_candidates})
    alive: list[tuple[float, str, object]] = []
    for uri, source, ep in candidates:
        scheme = uri.split("://", 1)[0].lower()
        if scheme in UDP_SCHEMES:
            alive.append((250.0, source, uri))
        elif latencies.get(ep) is not None:
            alive.append((float(latencies[ep]), source, uri))
    kept = round_robin_by_source(alive, MAX_NODES)
    stats = {
        "sources": source_counts,
        "errors": errors,
        "unique": len(seen),
        "with_endpoint": len(candidates),
        "check_passed": len(alive),
        "kept": len(kept),
        "schemes_kept": dict(collections.Counter(uri.split("://", 1)[0].lower() for uri in kept)),
    }
    return kept, stats


def clean_name(value: object, fallback: str) -> str:
    name = re.sub(r"\s+", " ", str(value or "")).strip().strip("|").strip()
    if not name:
        name = fallback
    return name[:80]


def collect_clash(checker: EndpointChecker) -> tuple[list[dict], dict]:
    seen: dict[str, dict] = {}
    source_counts: dict[str, int] = {}
    errors: dict[str, str] = {}
    for source_name, url in CLASH_SOURCES:
        try:
            doc = yaml.safe_load(fetch_text(url)) or {}
            proxies = doc.get("proxies") or []
        except Exception as exc:
            errors[source_name] = str(exc)
            source_counts[source_name] = 0
            continue
        count = 0
        for proxy in proxies:
            if not isinstance(proxy, dict):
                continue
            if not proxy.get("server") or not proxy.get("port") or not proxy.get("type"):
                continue
            count += 1
            identity = {k: v for k, v in proxy.items() if k != "name"}
            key = json.dumps(identity, ensure_ascii=False, sort_keys=True, default=str)
            if key not in seen:
                item = dict(proxy)
                item["_source"] = source_name
                seen[key] = item
        source_counts[source_name] = count

    candidates: list[tuple[dict, tuple[str, int]]] = []
    for proxy in seen.values():
        try:
            endpoint = (str(proxy["server"]), int(proxy["port"]))
        except Exception:
            continue
        candidates.append((proxy, endpoint))

    tcp_candidates = [
        (proxy, ep)
        for proxy, ep in candidates
        if str(proxy.get("type", "")).lower() not in {"hysteria2", "hysteria", "tuic"}
    ]
    latencies = checker.check_many({ep for _, ep in tcp_candidates})
    alive: list[tuple[float, str, object]] = []
    for proxy, ep in candidates:
        if str(proxy.get("type", "")).lower() in {"hysteria2", "hysteria", "tuic"}:
            alive.append((250.0, str(proxy.get("_source", "")), proxy))
        elif latencies.get(ep) is not None:
            alive.append((float(latencies[ep]), str(proxy.get("_source", "")), proxy))
    selected = round_robin_by_source(alive, MAX_NODES)

    kept: list[dict] = []
    used_names: set[str] = set()
    for proxy in selected:
        item = {k: v for k, v in proxy.items() if not k.startswith("_")}
        base = clean_name(item.get("name"), f"{item.get('type')} node")
        source = proxy.get("_source", "")
        name = f"{base} | {source}" if source and source.lower() not in base.lower() else base
        unique = name
        suffix = 2
        while unique in used_names:
            unique = f"{name} #{suffix}"
            suffix += 1
        used_names.add(unique)
        item["name"] = unique
        kept.append(item)

    stats = {
        "sources": source_counts,
        "errors": errors,
        "unique": len(seen),
        "with_endpoint": len(candidates),
        "check_passed": len(alive),
        "kept": len(kept),
        "types_kept": dict(collections.Counter(str(p.get("type")) for p in kept)),
    }
    return kept, stats


def write_outputs(uris: list[str], proxies: list[dict], status: dict) -> None:
    names = [str(p["name"]) for p in proxies]
    clash = {
        "mixed-port": 7890,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "info",
        "ipv6": True,
        "proxies": proxies,
        "proxy-groups": [
            {
                "name": "AUTO",
                "type": "url-test",
                "url": "http://www.gstatic.com/generate_204",
                "interval": 300,
                "tolerance": 50,
                "proxies": names,
            },
            {
                "name": "PROXY",
                "type": "select",
                "proxies": ["AUTO", "DIRECT", *names],
            },
        ],
        "rules": [
            "DOMAIN-SUFFIX,local,DIRECT",
            "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
            "IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
            "MATCH,PROXY",
        ],
    }
    (ROOT / "clash.yaml").write_text(
        yaml.safe_dump(clash, allow_unicode=True, sort_keys=False, width=120),
        encoding="utf-8",
    )
    plain = "\n".join(uris) + ("\n" if uris else "")
    (ROOT / "list.txt").write_text(plain, encoding="utf-8")
    (ROOT / "subscription.txt").write_text(
        base64.b64encode(plain.encode("utf-8")).decode("ascii") + "\n",
        encoding="utf-8",
    )
    (ROOT / "status.json").write_text(
        json.dumps(status, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    raw = f"https://raw.githubusercontent.com/{REPO_SLUG}/{BRANCH}"
    readme = f"""# Proxy Pool Subscription

Daily updated proxy pool aggregated from publicly published node feeds,
deduplicated and filtered by basic TCP reachability. Last update:
**{status['updated_at']}** (UTC).

## Subscription links

- Clash / Mihomo: `{raw}/clash.yaml`
- Universal Base64 (v2rayNG / Shadowrocket / NekoBox): `{raw}/subscription.txt`
- Plain node list: `{raw}/list.txt`

Import the link that matches your client, then choose the `AUTO` group in
Clash/Mihomo so the client re-tests nodes and picks a working one.

## Current pool

- Clash/Mihomo nodes kept: {status['clash']['kept']} (check passed: {status['clash']['check_passed']}, unique seen: {status['clash']['unique']})
- Universal nodes kept: {status['uri']['kept']} (check passed: {status['uri']['check_passed']}, unique seen: {status['uri']['unique']})

## How it updates

GitHub Actions runs `scripts/update_pool.py` once a day. The script fetches
the public sources below, deduplicates nodes, checks TCP reachability,
keeps the fastest {MAX_NODES} per format, and commits refreshed files.

Sources: MetaFetch, NodesRadar, awesome-vpn, free-vpn-subscriptions.

## Warning

These are publicly shared third-party nodes. They can disappear, be slow,
or be operated by unknown parties. Do not use them for banking or other
sensitive accounts, and do not publish private or paid subscription nodes
in this public repository.
"""
    (ROOT / "README.md").write_text(readme, encoding="utf-8")


def main() -> int:
    checker = EndpointChecker()
    uris, uri_stats = collect_uris(checker)
    proxies, clash_stats = collect_clash(checker)
    status = {
        "updated_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "max_nodes": MAX_NODES,
        "uri": uri_stats,
        "clash": clash_stats,
    }
    print(json.dumps(status, ensure_ascii=False, indent=2))
    if len(uris) < 20 or len(proxies) < 20:
        print("Too few live nodes; keeping existing files.", file=sys.stderr)
        return 1
    write_outputs(uris, proxies, status)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
