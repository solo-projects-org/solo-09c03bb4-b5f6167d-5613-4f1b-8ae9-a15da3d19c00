#!/usr/bin/env python3
"""把出稿样例 SSE 发给 ``POST /draft``，展示成稿 Markdown、缺证/待核结论
与响应头中的暂存写盘字节数。

用法：
  python3 samples/draft_client.py marker-split                 # 默认 1 字节/块
  python3 samples/draft_client.py long-body --chunk 256        # 长正文
  python3 samples/draft_client.py marker-split --chunk 1 \
      --url http://localhost:8000/api/draft                    # 路径别名
  python3 samples/draft_client.py marker-split --accept-markdown
  python3 samples/draft_client.py missing-evidence --json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import httpx

sys.path.insert(0, os.path.dirname(__file__))
from make_draft_stream import SCENARIOS  # noqa: E402

HEADER_KEYS = (
    "x-staged-bytes-written",
    "x-staged-total-bytes-written",
    "x-staged-body-bytes-written",
    "x-staged-draft-bytes-written",
    "x-staged-memory-limit",
)


def split_bytes(data: bytes, size: int):
    for i in range(0, len(data), size):
        yield data[i : i + size]


def main() -> int:
    ap = argparse.ArgumentParser(description="/draft 出稿 API 样例客户端")
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--url", default="http://localhost:8000/draft")
    ap.add_argument(
        "--chunk",
        type=int,
        default=None,
        help="请求体按多少字节切分发送；默认小场景 1、long-body 256",
    )
    ap.add_argument("--json", action="store_true", help="只打印完整 JSON 响应")
    ap.add_argument(
        "--accept-markdown",
        action="store_true",
        help="发送 Accept: text/markdown，成功时直接打印 Markdown 原文",
    )
    args = ap.parse_args()

    body = SCENARIOS[args.scenario]()
    chunk = args.chunk or (256 if args.scenario == "long-body" else 1)
    headers = {"content-type": "text/event-stream"}
    if args.accept_markdown:
        headers["accept"] = "text/markdown"

    with httpx.Client(timeout=120.0) as client:
        resp = client.post(
            args.url,
            content=split_bytes(body, chunk),
            headers=headers,
        )

    print(f"HTTP {resp.status_code} | scenario={args.scenario} | request chunk={chunk}B")
    for key in HEADER_KEYS:
        if key in resp.headers:
            print(f"{key}: {resp.headers[key]}")

    ctype = resp.headers.get("content-type", "")
    if args.accept_markdown and "markdown" in ctype and resp.status_code == 200:
        print("\n=== 带脚注的 Markdown 成稿 ===")
        print(resp.text)
        return 0

    try:
        data = resp.json()
    except ValueError:
        print(resp.text)
        return 1

    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0

    status = data.get("status")
    if status == "delivered":
        print("\n=== 带出处的 Markdown 成稿 ===")
        print(data.get("markdown", ""))
        print("=== 脚注（按首次引用编号）===")
        print(json.dumps(data.get("footnotes", []), ensure_ascii=False))
        print("=== cite 调用 /verify 核对结果 ===")
        for item in data.get("citations", []):
            print(
                f"  call#{item.get('index')} sid={item.get('sid')} "
                f"status={item.get('status')} match={item.get('match')} "
                f"pairs={item.get('compared_codepoint_pairs')} "
                f"quote_disk_bytes={item.get('bytes_written_to_disk')}"
            )
        print("=== 正文+稿件暂存写盘 ===")
        print(json.dumps(data.get("staging", {}), ensure_ascii=False))
    elif status == "missing_evidence":
        print(
            f"\n[拒收] 完整流但缺证：缺证段号 {data.get('missing_segments')}；"
            f"正文引用次序 {data.get('referenced_segments')}"
        )
        print(json.dumps(data, ensure_ascii=False, indent=2))
    else:
        print(f"\n[待核] status={status} reason={data.get('reason')}")
        print(json.dumps(data, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
