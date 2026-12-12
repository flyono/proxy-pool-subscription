#!/usr/bin/env python3
"""Aggregate publicly published proxy nodes into subscription files.

Sources are public aggregator feeds. Nodes are deduplicated and checked
for TCP reachability, then verified end to end with a Mihomo core delay
test (a real HTTP request through each node) when a core binary is
available. Only nodes that pass the delay test are published when
REQUIRE_DELAY_TEST=1, as in GitHub Actions.
"""
from __future__ import annotations

import base64
import collections
import concurrent.futures
import datetime as dt
import json
import os
import re
import shutil
import socket
import subprocess
import tempfile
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
TEST_CANDIDATES = int(os.environ.get("TEST_CANDIDATES", "900"))
DELAY_TIMEOUT_MS = int(os.environ.get("DELAY_TIMEOUT_MS", "5000"))
DELAY_WORKERS = int(os.environ.get("DELAY_WORKERS", "60"))
REQUIRE_DELAY_TEST = os.environ.get("REQUIRE_DELAY_TEST", "0") == "1"
MIHOMO_BIN = os.environ.get("MIHOMO_BIN") or shutil.which("mihomo") or ""

URI_SOURCES = [
    ("free-nodes-cn", "https://raw.githubusercontent.com/passionsu-su/free-nodes/main/v2ray/cn.txt"),
    ("MetaFetch", "https://raw.githubusercontent.com/lanzm/MetaFetch/master/list.txt"),
    ("NodesRadar", "https://radarhub.top/v2ray.txt"),
    ("awesome-vpn", "https://raw.githubusercontent.com/awesome-vpn/awesome-vpn/master/all"),
    ("free-vpn-subscriptions", "https://github.com/Au1rxx/free-vpn-subscriptions/raw/main/output/v2ray-base64.txt"),
]

CLASH_SOURCES = [
    # China-optimized: already Mihomo delay-tested upstream and re-tested
    # against a mainland-China target, sorted by that latency.
    ("free-nodes-cn", "https://raw.githubusercontent.com/passionsu-su/free-nodes/main/clash/cn.yaml"),
    ("free-nodes", "https://raw.githubusercontent.com/passionsu-su/free-nodes/main/clash/all.yaml"),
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


VALID_FINGERPRINTS = {"chrome", "firefox", "safari", "ios", "android", "edge", "random"}


def clean_proxy(proxy: dict) -> dict:
    """Drop empty/invalid fields that make Mihomo reject or misdial a node."""
    item = {}
    for key, value in proxy.items():
        if key.startswith("_"):
            continue
        if value in ("", None, [], {}):
            continue
        if key == "client-fingerprint" and str(value).lower() not in VALID_FINGERPRINTS:
            continue
        if isinstance(value, dict):
            value = {k: v for k, v in value.items() if v not in ("", None, [], {})}
            if not value:
                continue
        item[key] = value
    if str(item.get("network", "")).lower() == "raw":
        item["network"] = "tcp"
    return item


def mihomo_delay_test(proxies: list[dict], target: str = "http://www.gstatic.com/generate_204") -> dict[str, int]:
    """Run a Mihomo core and delay-test every proxy with a real HTTP request.

    Returns {proxy_name: delay_ms} for nodes that actually carried traffic.
    """
    if not MIHOMO_BIN or not proxies:
        return {}
    names = [str(p["name"]) for p in proxies]
    config = {
        "mixed-port": 17890,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "warning",
        "ipv6": True,
        "external-controller": "127.0.0.1:19090",
        "proxies": proxies,
        "proxy-groups": [
            {"name": "PROXY", "type": "select", "proxies": names},
        ],
        "rules": ["MATCH,PROXY"],
    }
    delays: dict[str, int] = {}
    with tempfile.TemporaryDirectory() as tmp:
        cfg_path = Path(tmp) / "config.yaml"
        cfg_path.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8")
        proc = subprocess.Popen(
            [MIHOMO_BIN, "-f", str(cfg_path), "-d", tmp],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            ready = False
            for _ in range(100):
                try:
                    urllib.request.urlopen("http://127.0.0.1:19090/version", timeout=2)
                    ready = True
                    break
                except Exception:
                    time.sleep(0.2)
            if not ready:
                print("Mihomo core did not start; delay test skipped.", file=sys.stderr)
                return {}

            def test_one(name: str) -> tuple[str, int | None]:
                query = urllib.parse.urlencode(
                    {"url": target, "timeout": DELAY_TIMEOUT_MS}
                )
                url = "http://127.0.0.1:19090/proxies/%s/delay?%s" % (
                    urllib.parse.quote(name, safe=""),
                    query,
                )
                try:
                    with urllib.request.urlopen(url, timeout=DELAY_TIMEOUT_MS / 1000 + 3) as resp:
                        delay = json.load(resp).get("delay")
                    return name, int(delay) if delay else None
                except Exception:
                    return name, None

            with concurrent.futures.ThreadPoolExecutor(max_workers=DELAY_WORKERS) as pool:
                for name, delay in pool.map(test_one, names):
                    if delay:
                        delays[name] = delay
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
    return delays


def proxy_to_uri(proxy: dict) -> str | None:
    """Convert a verified Clash proxy back to a share URI where feasible."""
    ptype = str(proxy.get("type", "")).lower()
    server = str(proxy.get("server", ""))
    port = proxy.get("port")
    name = urllib.parse.quote(str(proxy.get("name", "node")), safe="")
    if not server or not port:
        return None
    host = f"[{server}]" if ":" in server and not server.startswith("[") else server
    try:
        if ptype == "ss":
            userinfo = base64.urlsafe_b64encode(
                f"{proxy.get('cipher')}:{proxy.get('password')}".encode()
            ).decode().rstrip("=")
            return f"ss://{userinfo}@{host}:{port}#{name}"
        if ptype == "trojan":
            password = urllib.parse.quote(str(proxy.get("password", "")), safe="")
            params = {}
            if proxy.get("sni"):
                params["sni"] = proxy["sni"]
            if proxy.get("skip-cert-verify"):
                params["allowInsecure"] = "1"
            query = ("?" + urllib.parse.urlencode(params)) if params else ""
            return f"trojan://{password}@{host}:{port}{query}#{name}"
        if ptype in ("hysteria2", "hy2"):
            password = urllib.parse.quote(str(proxy.get("password", "")), safe="")
            params = {}
            if proxy.get("sni"):
                params["sni"] = proxy["sni"]
            if proxy.get("skip-cert-verify"):
                params["insecure"] = "1"
            query = ("?" + urllib.parse.urlencode(params)) if params else ""
            return f"hysteria2://{password}@{host}:{port}{query}#{name}"
        if ptype == "vless":
            params = {"encryption": "none"}
            if proxy.get("tls"):
                params["security"] = "reality" if proxy.get("reality-opts") else "tls"
            if proxy.get("servername") or proxy.get("sni"):
                params["sni"] = proxy.get("servername") or proxy.get("sni")
            if proxy.get("flow"):
                params["flow"] = proxy["flow"]
            if proxy.get("client-fingerprint"):
                params["fp"] = proxy["client-fingerprint"]
            network = str(proxy.get("network", "tcp")).lower()
            params["type"] = network
            if network == "ws":
                ws = proxy.get("ws-opts") or {}
                if ws.get("path"):
                    params["path"] = ws["path"]
                headers = ws.get("headers") or {}
                if headers.get("Host"):
                    params["host"] = headers["Host"]
            reality = proxy.get("reality-opts") or {}
            if reality.get("public-key"):
                params["pbk"] = reality["public-key"]
            if reality.get("short-id"):
                params["sid"] = reality["short-id"]
            query = urllib.parse.urlencode(params)
            return f"vless://{proxy.get('uuid')}@{host}:{port}?{query}#{name}"
        if ptype == "vmess":
            ws = proxy.get("ws-opts") or {}
            headers = ws.get("headers") or {}
            data = {
                "v": "2",
                "ps": str(proxy.get("name", "node")),
                "add": server,
                "port": str(port),
                "id": str(proxy.get("uuid", "")),
                "aid": str(proxy.get("alterId", 0)),
                "scy": str(proxy.get("cipher", "auto")),
                "net": str(proxy.get("network", "tcp")),
                "type": "none",
                "host": headers.get("Host", "") or proxy.get("servername", ""),
                "path": ws.get("path", ""),
                "tls": "tls" if proxy.get("tls") else "",
                "sni": proxy.get("servername", "") or proxy.get("sni", ""),
            }
            payload = base64.b64encode(json.dumps(data).encode()).decode()
            return f"vmess://{payload}"
    except Exception:
        return None
    return None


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
    cn_alive = sorted([a for a in alive if a[1] == "free-nodes-cn"], key=lambda a: a[0])
    other_alive = [a for a in alive if a[1] != "free-nodes-cn"]
    selected = [a[2] for a in cn_alive]
    selected += round_robin_by_source(other_alive, max(0, TEST_CANDIDATES - len(selected)))

    named: list[dict] = []
    used_names: set[str] = set()
    for proxy in selected:
        item = clean_proxy(proxy)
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
        named.append(item)

    delays = mihomo_delay_test(named)
    delay_tested = len(named) if MIHOMO_BIN else 0
    cn_delays: dict[str, int] = {}
    if delays:
        passed = [p for p in named if p["name"] in delays]
        # Second pass: node -> mainland-China target. Combined with the
        # China-optimized source above, this favors nodes with good
        # connectivity toward China; the client AUTO group re-tests the
        # user -> node leg locally.
        cn_delays = mihomo_delay_test(
            passed, target="http://connectivitycheck.platform.hicloud.com/generate_204"
        )
        if len(cn_delays) >= 20:
            verified = [p for p in passed if p["name"] in cn_delays]
            verified.sort(key=lambda p: cn_delays[p["name"]])
        else:
            verified = passed
            verified.sort(key=lambda p: delays[p["name"]])
        kept = verified[:MAX_NODES]
    elif REQUIRE_DELAY_TEST:
        kept = []
    else:
        kept = named[:MAX_NODES]

    stats = {
        "sources": source_counts,
        "errors": errors,
        "unique": len(seen),
        "with_endpoint": len(candidates),
        "check_passed": len(alive),
        "delay_tested": delay_tested,
        "delay_passed": len(delays),
        "cn_delay_passed": len(cn_delays),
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
deduplicated and verified end to end with a Mihomo delay test. Last update:
**{status['updated_at']}** (UTC).

## Subscription links

- Clash / Mihomo: `{raw}/clash.yaml`
- Universal Base64 (v2rayNG / Shadowrocket / NekoBox): `{raw}/subscription.txt`
- Plain node list: `{raw}/list.txt`

Import the link that matches your client, then choose the `AUTO` group in
Clash/Mihomo so the client re-tests nodes and picks a working one.

## Current pool

- Clash/Mihomo nodes kept: {status['clash']['kept']} (delay-test passed: {status['clash'].get('delay_passed', 0)} of {status['clash'].get('delay_tested', 0)} tested, unique seen: {status['clash']['unique']})
- Universal nodes kept: {status['uri']['kept']} (check passed: {status['uri']['check_passed']}, unique seen: {status['uri']['unique']})

## How it updates

GitHub Actions runs `scripts/update_pool.py` once a day. The script fetches
the public sources below, deduplicates nodes, checks TCP reachability,
delay-tests candidates through a Mihomo core (a real HTTP request via
each node), keeps up to {MAX_NODES} verified nodes, and commits refreshed
files. Only nodes that actually carried traffic are published.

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
    if clash_stats.get("delay_passed"):
        verified_uris = [u for u in (proxy_to_uri(p) for p in proxies) if u]
        if len(verified_uris) >= 20:
            uris = verified_uris
            uri_stats = {
                **uri_stats,
                "kept": len(uris),
                "delay_verified": True,
                "schemes_kept": dict(
                    collections.Counter(u.split("://", 1)[0].lower() for u in uris)
                ),
            }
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
