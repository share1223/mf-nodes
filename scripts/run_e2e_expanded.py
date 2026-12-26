# -*- coding: utf-8 -*-
"""Run singbox_check with the expanded (~1000 extra) source pool.

Base sources keep the original fetch path; expanded sources are fetched by
expand_sources (concurrency/deadline/Telegram rate limit) and merged as
(url, vless-lines) pairs so load_nodes dedupe/sampling/gates are unchanged.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import expand_sources
import singbox_check as S


def main():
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
