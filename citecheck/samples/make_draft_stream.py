#!/usr/bin/env python3
"""生成 /draft 出稿 API 的样例 SSE 流（基于 data/textbook/S1.txt、S2.txt）。

场景：
  long-body         长正文（UTF-8 远超 8 KiB），含 [[S1]]/[[S2]]，
                    正文/稿件边接收边按共享预算刷盘
  marker-split      [[S1]]、[[S2]] 的括号与段号被切在多个 content 事件之间
  late-cite         全部正文事件先到，cite 调用迟到且 arguments 再分片交错
  missing-evidence  流完整（tool_calls + [DONE]）：S1 核对一致，
                    S2 引文与原文不符，S9 无 cite -> 列出缺证段号
  truncated         流截断：无 finish_reason、无 [DONE]，标记也未闭合 -> 待核

输出原始 SSE 字节到 stdout，可直接管道给 /draft：
  python3 samples/make_draft_stream.py marker-split | \\
    curl -sS -D - -X POST http://localhost:8000/draft \\
      -H "content-type: text/event-stream" --data-binary @-
"""
from __future__ import annotations

import json
import sys

from make_stream import DONE, _segment, event, finish, tool_delta

# 一段反复使用的讲解正文（不含任何 [[ 标记，避免干扰切分演示）
_PARA = (
    "读书要先辨章句、再明义理：逐字逐句核对教材原文，"
    "把讲师的讲解与段落出处互相印证，"
    "才能避免转述中的增删、倒换与误读；"
    "若有疑义，应回到段号所指的原文再读一遍。"
)


def content_delta(text: str) -> bytes:
    return event(
        {"choices": [{"index": 0, "delta": {"content": text}}]}
    )


def _pieces_at_cuts(text: str, cuts: list[int]) -> list[str]:
    """按字符下标切点把 text 切成多段（切点处归右侧），丢弃空段。"""
    pieces: list[str] = []
    prev = 0
    for cut in sorted(set(cuts)):
        if prev < cut <= len(text):
            pieces.append(text[prev:cut])
            prev = cut
    pieces.append(text[prev:])
    return [p for p in pieces if p]


def _content_events_split_markers(body: str) -> bytes:
    """把正文按“每个 [[段号]] 内部再切 3 刀”拆成多个 content 事件。"""
    cuts: list[int] = []
    search = 0
    while True:
        start = body.find("[[", search)
        if start < 0:
            break
        end = body.find("]]", start)
        if end < 0:
            break
        token_end = end + 2
        # 切在 [[ 之后、段号首字符之后、首个 ] 之后，标记横跨至少 3 个事件
        for off in (2, 3, token_end - start - 1):
            cut = start + off
            if start < cut < token_end:
                cuts.append(cut)
        search = token_end
    out = b""
    for piece in _pieces_at_cuts(body, cuts):
        out += content_delta(piece)
    return out


def _cite_call(idx: int, sid: str, quote: str) -> bytes:
    return tool_delta(idx, json.dumps({"sid": sid, "quote": quote}, ensure_ascii=False))


def stream_long_body() -> bytes:
    """长正文：约 14 KiB UTF-8；正文按 ~180 字符/事件分片（每事件远小于 4 KiB）。"""
    body = (
        "【教材讲解·长正文样例】\n"
        "本篇先引用《论语·学而》首章，作为为学之始的出处：[[S1]]\n"
        + _PARA * 70
        + "\n再看《大学》开篇，三纲领与八条目的总纲在：[[S2]]\n"
        + _PARA * 12
        + "\n以上讲解的两处引文均与 S1、S2 原文逐码点核对一致。"
    )
    assert len(body.encode("utf-8")) > 8 * 1024, "长正文样例应超过 8 KiB"
    out = b""
    step = 180
    for i in range(0, len(body), step):
        out += content_delta(body[i : i + step])
    # 两处 cite 调用在长正文之后才到达（也属于“调用迟到”的一种）
    out += _cite_call(0, "S1", _segment("S1"))
    out += _cite_call(1, "S2", _segment("S2"))
    out += finish() + DONE
    return out


def stream_marker_split() -> bytes:
    """标记跨事件：两个标记都被切在多个 content 事件之间；请求侧再由客户端 1 字节切。"""
    body = (
        "《论语·学而》开篇写道：[[S1]] 这正是为学与修身的起点。"
        "《大学》开篇则说：[[S2]] 纲领昭然，次第分明。"
        "两章对读，可见儒家论学的先后次序。"
    )
    out = _content_events_split_markers(body)
    out += _cite_call(0, "S1", _segment("S1"))
    out += _cite_call(1, "S2", _segment("S2"))
    out += finish() + DONE
    return out


def stream_late_cite() -> bytes:
    """调用迟到：全部正文（含标记）先到，cite 调用最后才到且参数分片交错。"""
    body = "先引《学而》首章：[[S1]] 。稍候再引《大学》开篇：[[S2]] 。讲解完毕。"
    # 正文切成 4 个事件（其中一处也刻意切在标记内部）
    out = b""
    for piece in _pieces_at_cuts(body, [12, 20, 34]):
        out += content_delta(piece)

    full0 = json.dumps({"sid": "S1", "quote": _segment("S1")}, ensure_ascii=False)
    full1 = json.dumps({"quote": _segment("S2"), "sid": "S2"}, ensure_ascii=False)
    # 两条调用的 arguments 各自再切片，并按 index 交错到达
    f0a, f0b = full0[:23], full0[23:]
    f1a, f1b = full1[:19], full1[19:]
    out += tool_delta(0, f0a)
    out += tool_delta(1, f1a)
    out += tool_delta(0, f0b)
    out += tool_delta(1, f1b)
    out += finish() + DONE
    return out


def stream_missing_evidence() -> bytes:
    """完整流缺证：S1 一致；S2 只引了首句（相对 S2 全文是短前缀，核对不符）；S9 无调用。"""
    body = (
        "先核对《学而》：[[S1]] ；"
        "再核对《大学》：[[S2]] ；"
        "还有一个尚未入库的段号：[[S9]] 。"
    )
    out = content_delta(body[:18])
    out += content_delta(body[18:40])
    out += content_delta(body[40:])
    # S1：与 S1.txt 完全一致
    out += _cite_call(0, "S1", _segment("S1"))
    # S2：只引第一句，和 S2.txt 全文逐码点比对必在某处不符
    out += _cite_call(
        1, "S2", "大学之道，在明明德，在亲民，在止于至善。"
    )
    # 注意：没有任何针对 S9 的 cite 调用
    out += finish() + DONE
    return out


def stream_truncated() -> bytes:
    """截断：正文在未闭合标记处中断，cite 参数也只到一半，无 finish/DONE。"""
    out = content_delta("教材讲解（未完成）：")
    out += content_delta("先引《学而》首章：[[S1")  # 标记缺少 ]]
    out += tool_delta(0, '{"sid": "S1", "quote": "学而时习之')  # 参数未闭合
    return out


SCENARIOS = {
    "long-body": stream_long_body,
    "marker-split": stream_marker_split,
    "late-cite": stream_late_cite,
    "missing-evidence": stream_missing_evidence,
    "truncated": stream_truncated,
}


def main() -> int:
    if len(sys.argv) != 2 or sys.argv[1] not in SCENARIOS:
        print(__doc__)
        print("可选场景：" + ", ".join(SCENARIOS))
        return 2
    sys.stdout.buffer.write(SCENARIOS[sys.argv[1]]())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
