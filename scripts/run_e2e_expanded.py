# -*- coding: utf-8 -*-
"""Run singbox_check with the expanded (~1000 extra) source pool.

Base sources keep the original fetch path; expanded sources are fetched by
expand_sources (concurrency/deadline/Telegram rate limit) and merged as
(url, vless-lines) pairs so load_nodes dedupe/sampling/gates are unchanged.

Also fixes cn_sni_ok always being null: in globalping_cn_reach_probe the
separate SNI probe result overwrites the pre-assigned _tls_ok even when it
is None (no result). Here we capture _tls_ok per host:port from
_gp_http_probe and restore it only when sni_ok ended up None; an explicit
False from the separate SNI probe is preserved and still rejects.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import expand_sources
import singbox_check as S

_TLS_OK_BY_HOST = {}


def install_sni_fix():
    original_http = S._gp_http_probe
    def http_probe(host, port):
        result = original_http(host, port)
        try:
            _TLS_OK_BY_HOST[(host, port)] = result[2]
        except Exception:
            pass
        return result
    S._gp_http_probe = http_probe
    original_probe = S.globalping_cn_reach_probe
    def probe(node):
        key, out = original_probe(node)
        try:
            if out.get("sni_ok") is None and node.get("sec") in ("tls", "reality"):
                tls_ok = _TLS_OK_BY_HOST.get((node.get("host"), node.get("port")))
                if tls_ok is not None:
                    out["sni_ok"] = tls_ok
        except Exception:
            pass
        return key, out
    S.globalping_cn_reach_probe = probe


def main():
    install_sni_fix()
    original_fetch = S.fetch_sources
    def merged_fetch():
        pairs, ok = original_fetch()
        try:
            extra_pairs, extra_ok = expand_sources.fetch_expanded_pairs()
        except Exception as e:
            print(f"[expand] failed, continuing with base sources only: {e}", flush=True)
            return pairs, ok
        print(f"[expand] merged sources ok={ok}+{extra_ok}", flush=True)
        return pairs + extra_pairs, ok + extra_ok
    S.fetch_sources = merged_fetch
    return S.main()


if __name__ == "__main__":
    sys.exit(main())
