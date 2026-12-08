"""POST /draft 出稿 API 与 MarkerRewriter/DraftStaging 的自测。

覆盖：脚注编号次序与同段号共用、标记跨事件、任意请求字节切分一致、
调用迟到、长正文共享 8 KiB 内存预算与写盘字节头、缺证列号、截断待核、
Accept 协商、/api/draft 别名与流错误映射。
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.draft import DraftStaging, MarkerRewriter
from helpers import (
    DONE,
    content_event,
    finish_event,
    tool_fragment,
)


def post_draft(client, body: bytes, chunk: int = 1):
    """以指定字节块大小流式 POST 到 /draft（任意字节切分）。"""
    gen = (body[i : i + chunk] for i in range(0, len(body), chunk))
    return client.post(
        "/draft",
        content=gen,
        headers={"content-type": "text/event-stream"},
    )


# ---------------------------------------------------------------------------
# 纯单元：MarkerRewriter
# ---------------------------------------------------------------------------

def _rewrite_one_shot(body: str) -> tuple[str, dict[str, int], list[str]]:
    out: list[str] = []
    rw = MarkerRewriter(out.append)
    rw.feed(body)
    rw.finish()
    return "".join(out), dict(rw.numbers), list(rw.order)


def test_marker_numbering_order_and_shared_number():
    body = "起 [[S2]] 承 [[S1]] 转 [[S2]] 合 [[S1]] 尾"
    rendered, numbers, order = _rewrite_one_shot(body)
    assert order == ["S2", "S1"]
    assert numbers == {"S2": 1, "S1": 2}
    assert rendered == "起 [^1] 承 [^2] 转 [^1] 合 [^2] 尾"


@pytest.mark.parametrize("cut", range(0, 30))
def test_marker_split_at_every_character_boundary(cut):
    body = "前缀文字 [[S1]] 中间 [[S2]] 后缀"
    expected, numbers, order = _rewrite_one_shot(body)
    # 在任意字符位置切开喂入（模拟标记/正文跨 delta.content 事件）
    out: list[str] = []
    rw = MarkerRewriter(out.append)
    rw.feed(body[:cut])
    rw.feed(body[cut:])
    rw.finish()
    assert "".join(out) == expected
    assert (numbers, order) == ({"S1": 1, "S2": 2}, ["S1", "S2"])


def test_marker_rewriter_literal_fallbacks():
    # 流末未闭合：原样照录
    assert _rewrite_one_shot("a [[S1")[0] == "a [[S1"
    assert _rewrite_one_shot("a [[S1]")[0] == "a [[S1]"
    assert _rewrite_one_shot("a [[")[0] == "a [["
    # 空标记 / 非法段号字符 / 单括号 / 三括号均照录
    assert _rewrite_one_shot("[[]]")[0] == "[[]]"
    assert _rewrite_one_shot("[[S 1]]")[0] == "[[S 1]]"
    assert _rewrite_one_shot("[[中文]]")[0] == "[[中文]]"
    assert _rewrite_one_shot("a[b]c")[0] == "a[b]c"
    assert _rewrite_one_shot("[[S1]]]")[0] == "[^1]]"
    # 单个 [ 后接普通字符
    assert _rewrite_one_shot("[S1]")[0] == "[S1]"


def test_marker_rewriter_many_tiny_feeds(tmp_path):
    body = "".join(f"第{i}段 [[S{(i % 3) + 1}]] 。" for i in range(50))
    expected, _, _ = _rewrite_one_shot(body)
    out: list[str] = []
    rw = MarkerRewriter(out.append)
    for ch in body:  # 逐字符
        rw.feed(ch)
    rw.finish()
    assert "".join(out) == expected
    assert rw.order == ["S1", "S2", "S3"]


# ---------------------------------------------------------------------------
# 纯单元：DraftStaging 共享内存预算与写盘统计
# ---------------------------------------------------------------------------

def test_staging_shared_budget_invariant_and_disk_counts(tmp_path):
    body_text = ("正文内容，含中文与标点。" * 400)  # ~12 KiB
    assert len(body_text.encode("utf-8")) > 8 * 1024
    body_path = tmp_path / "body.txt"
    draft_path = tmp_path / "draft.txt"
    st = DraftStaging(body_path, draft_path, max_memory_bytes=8 * 1024)

    rw = MarkerRewriter(st.append_draft_text)
    peak = 0
    for ch in body_text:
        st.append_body_char(ch)
        rw.feed(ch)
        peak = max(peak, st.buffered_bytes)
        assert st.buffered_bytes <= 8 * 1024
    rw.finish()
    for note in rw.footnotes():
        st.append_draft_text(f"[^{note['number']}]: {note['sid']}\n")

    usage = st.close()
    assert st.closed is True
    # close 幂等
    assert st.close().total_bytes_written == usage.total_bytes_written
    assert peak <= 8 * 1024
    # 所有字节最终都落盘：写盘字节 == 两份文本的 UTF-8 长度
    draft_text = Path(draft_path).read_text(encoding="utf-8")
    assert Path(body_path).read_bytes() == body_text.encode("utf-8")
    assert usage.body_bytes_written == len(body_text.encode("utf-8"))
    assert usage.draft_bytes_written == len(draft_text.encode("utf-8"))
    assert usage.total_bytes_written == usage.body_bytes_written + usage.draft_bytes_written
    assert usage.total_bytes_written == len(body_text.encode()) + len(draft_text.encode())


def test_staging_tiny_budget_forces_flushes(tmp_path):
    st = DraftStaging(tmp_path / "b.txt", tmp_path / "d.txt", max_memory_bytes=64)
    text = "学而时习之，不亦说乎？" * 20
    for ch in text:
        st.append_body_char(ch)
        assert st.buffered_bytes <= 64
    usage = st.close()
    assert usage.body_bytes_written == len(text.encode("utf-8"))
    assert (tmp_path / "b.txt").stat().st_size == len(text.encode("utf-8"))


# ---------------------------------------------------------------------------
# 端到端：/draft
# ---------------------------------------------------------------------------

def _draft_stream(env, body: str, cites: list[tuple[int, str, str]],
                  finish_reason: str = "tool_calls", done: bool = True,
                  content_chunks: list[str] | None = None) -> bytes:
    """构造 /draft 请求体。cites: [(index, sid, quote), ...]。"""
    raw = b""
    if content_chunks is None:
        raw += content_event(body)
    else:
        for piece in content_chunks:
            raw += content_event(piece)
    for idx, sid, quote in cites:
        raw += tool_fragment(
            idx, json.dumps({"sid": sid, "quote": quote}, ensure_ascii=False)
        )
    if finish_reason is not None:
        raw += finish_event(finish_reason)
    if done:
        raw += DONE
    return raw


def _canonical_draft(payload: dict) -> dict:
    """抹掉随机暂存/引文路径，保留可比较的成稿与结论。"""
    payload = json.loads(json.dumps(payload, ensure_ascii=False))
    payload.pop("staging", None)
    for item in payload.get("citations", []) or []:
        item.pop("quote_path", None)
    return payload


def test_draft_delivers_numbered_footnotes_with_header(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    s2 = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    body = (
        "《学而》说：[[S1]] 这是为学起点。"
        "《大学》说：[[S2]] 这是纲领。"
        "再回看《学而》：[[S1]] 首尾呼应。"
    )
    stream = _draft_stream(
        env,
        body,
        cites=[(0, "S1", s1), (1, "S2", s2)],
        # 标记刻意切在多个 content 事件之间
        content_chunks=["《学而》说：[[S", "1]] 这是为学起点。",
                        "《大学》说：[[S2", "]] 这是纲领。",
                        "再回看《学而》：[[S1]] 首尾呼应。"],
    )
    r = post_draft(env["client"], stream, chunk=1)
    assert r.status_code == 200
    headers = r.headers
    assert headers["x-staged-bytes-written"] == headers["x-staged-total-bytes-written"]

    data = r.json()
    assert data["status"] == "delivered"
    assert data["missing_segments"] == []
    assert data["referenced_segments"] == ["S1", "S2"]
    assert data["footnotes"] == [
        {"number": 1, "sid": "S1"},
        {"number": 2, "sid": "S2"},
    ]
    md = data["markdown"]
    # 标记全部替换，正文其余部分照录
    assert "[[S1]]" not in md and "[[S2]]" not in md
    assert md.startswith("《学而》说：[^1] 这是为学起点。")
    assert "《大学》说：[^2] 这是纲领。" in md
    assert "再回看《学而》：[^1] 首尾呼应。" in md  # 同段号共用脚注号
    # 脚注定义另起段落写明段号，按编号排列
    assert "\n\n[^1]: S1\n[^2]: S2\n" in md
    assert md.endswith("[^1]: S1\n[^2]: S2\n")
    assert md.index("[^1]: S1") < md.index("[^2]: S2")
    # 响应头总字节 == 正文 UTF-8 字节 + 成稿 UTF-8 字节（全部实际写盘）
    total = int(headers["x-staged-bytes-written"])
    assert total == len(body.encode("utf-8")) + len(md.encode("utf-8"))
    assert int(headers["x-staged-body-bytes-written"]) == len(body.encode("utf-8"))
    assert int(headers["x-staged-draft-bytes-written"]) == len(md.encode("utf-8"))
    assert int(headers["x-staged-memory-limit"]) == 8 * 1024
    # JSON 内 staging 与响应头一致，且文件确实落盘
    staging = data["staging"]
    assert staging["total_bytes_written_to_disk"] == total
    assert Path(staging["body_path"]).stat().st_size == len(body.encode("utf-8"))
    assert Path(staging["draft_path"]).stat().st_size == len(md.encode("utf-8"))
    # 两条 cite 均按 /verify 规则核对一致
    by_index = {it["index"]: it for it in data["citations"]}
    assert by_index[0]["status"] == "verified" and by_index[0]["match"] is True
    assert by_index[1]["status"] == "verified" and by_index[1]["match"] is True


def test_draft_arbitrary_request_splits_same_result(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body = "讲解 [[S1]] 与补充文字，标记跨事件。"
    stream = _draft_stream(
        env,
        body,
        cites=[(0, "S1", s1)],
        content_chunks=["讲解 [[", "S1", "]] 与补充文字，", "标记跨事件。"],
    )
    baseline = _canonical_draft(post_draft(env["client"], stream, chunk=len(stream)).json())
    assert baseline["status"] == "delivered"
    for size in (1, 2, 3, 5, 7, 13, 64, 1024):
        got = _canonical_draft(post_draft(env["client"], stream, chunk=size).json())
        assert got == baseline, f"请求字节切分 {size} 导致成稿/结论不一致"


def test_draft_late_cite_calls_still_deliver(env):
    s2 = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    body = "正文先到：[[S2]]，cite 调用最后才到。"
    # 只有正文事件，cite 由 _draft_stream 统一追加在后面（迟到）
    stream = _draft_stream(env, body, cites=[(7, "S2", s2)])
    r = post_draft(env["client"], stream, chunk=3)
    data = r.json()
    assert r.status_code == 200
    assert data["status"] == "delivered"
    assert data["footnotes"] == [{"number": 1, "sid": "S2"}]
    assert "[^1]: S2\n" in data["markdown"]
    assert data["citations"][0]["index"] == 7
    assert data["citations"][0]["match"] is True
    assert int(r.headers["x-staged-bytes-written"]) > 0


def test_draft_long_body_spills_within_memory_limit(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    s2 = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    para = "读书先辨章句再明义理，逐字核对教材原文，印证讲解与出处。" * 3
    body = (
        "【长正文】" + para * 60 + "\n起 [[S1]]\n" + para * 30 + "\n结 [[S2]]。"
    )
    assert len(body.encode("utf-8")) > 8 * 1024
    # 正文拆成 <4 KiB 的 content 事件
    chunks = [body[i : i + 170] for i in range(0, len(body), 170)]
    stream = _draft_stream(env, body, cites=[(0, "S1", s1), (1, "S2", s2)],
                           content_chunks=chunks)
    r = post_draft(env["client"], stream, chunk=64)
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "delivered", data
    md = data["markdown"]
    assert len(body.encode("utf-8")) > 8 * 1024
    # 长正文照录：去掉脚注替换差异后，正文关键段落都在
    assert para in md
    assert "[[S1]]" not in md and "[[S2]]" not in md
    total = int(r.headers["x-staged-bytes-written"])
    assert total == len(body.encode("utf-8")) + len(md.encode("utf-8"))
    # 写盘字节远超内存上限，说明确实边收边刷盘
    assert data["staging"]["body_bytes_written_to_disk"] == len(body.encode("utf-8"))


def test_draft_missing_evidence_lists_segments_in_order(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    # 夹具里的 S2 只有首句；补成与仓库 data/textbook/S2.txt 同构的更长原文，
    # 这样“只引首句”的 cite 才会按 /verify 规则判为不符
    s2_full = "大学之道，在明明德，在亲民，在止于至善。知止而后有定，定而后能静。\n"
    (env["settings"].textbook_dir / "S2.txt").write_text(s2_full, encoding="utf-8")
    body = "三处出处：[[S1]]、[[S2]]、[[S9]]。"
    stream = _draft_stream(
        env,
        body,
        cites=[
            (0, "S1", s1),                                   # 完全一致 -> 有证
            (1, "S2", "大学之道，在明明德，在亲民，在止于至善。"),  # 短前缀 -> 不符
            # S9 没有任何 cite 调用
        ],
    )
    r = post_draft(env["client"], stream, chunk=1)
    assert r.status_code == 200
    assert r.headers["x-staged-bytes-written"] is not None
    data = r.json()
    assert data["status"] == "missing_evidence"
    assert data["reason"] == "missing_verified_citations"
    assert data["referenced_segments"] == ["S1", "S2", "S9"]
    assert data["missing_segments"] == ["S2", "S9"]  # 按首次引用次序
    assert data["markdown"] is None                  # 缺证绝不交付整稿
    by_index = {it["index"]: it for it in data["citations"]}
    assert by_index[0]["match"] is True
    assert by_index[1]["status"] == "verified" and by_index[1]["match"] is False
    # 响应头仍如实记录已暂存正文/稿件的写盘字节
    assert int(r.headers["x-staged-bytes-written"]) > 0


def test_draft_unknown_marker_segment_is_missing(env):
    body = "引用一个不存在的段号 [[NOPE]]。"
    stream = _draft_stream(
        env,
        body,
        cites=[(0, "NOPE", "随便引文")],  # 未知段号 -> 该 cite rejected
    )
    data = post_draft(env["client"], stream).json()
    assert data["status"] == "missing_evidence"
    assert data["missing_segments"] == ["NOPE"]
    assert data["citations"][0]["status"] == "rejected"
    assert data["citations"][0]["error"] == "unknown_sid"


def test_draft_mismatched_quote_denies_delivery(env):
    body = "[[S1]]"
    stream = _draft_stream(env, body, cites=[(0, "S1", "学而诗习之")])
    data = post_draft(env["client"], stream).json()
    assert data["status"] == "missing_evidence"
    assert data["missing_segments"] == ["S1"]
    assert data["citations"][0]["match"] is False
    assert data["markdown"] is None


def test_draft_truncated_reports_pending(env):
    # 无 finish_reason、无 [DONE]，标记还未闭合
    body_parts = ["讲解开始：", "先引 [[S1"]
    raw = b"".join(content_event(p) for p in body_parts)
    raw += tool_fragment(0, '{"sid": "S1", "quote": "学而时习之')
    r = post_draft(env["client"], raw, chunk=1)
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "pending"
    assert data["reason"] == "stream_truncated"
    assert data["markdown"] is None
    assert data["citations"][0]["status"] == "pending"
    assert "x-staged-bytes-written" in r.headers

    # 有 [DONE] 但 finish_reason 不是 tool_calls：同样待核
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    stream2 = _draft_stream(
        env, "[[S1]]", cites=[(0, "S1", s1)], finish_reason="stop"
    )
    data2 = post_draft(env["client"], stream2).json()
    assert data2["status"] == "pending"
    assert "unexpected_finish_reason" in data2["reason"]


def test_draft_no_markers_delivers_verbatim_body(env):
    # 没有任何引用标记：引用集合为空，条件真空满足，正文照录交付
    body = "这是一篇没有脚注的普通讲解正文。"
    stream = _draft_stream(env, body, cites=[])
    data = post_draft(env["client"], stream).json()
    assert data["status"] == "delivered"
    assert data["markdown"] == body  # 无脚注时正文原样交付，不追加定义
    assert data["footnotes"] == []


def test_draft_accept_markdown_negotiation(env):
    s2 = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    stream = _draft_stream(env, "正文 [[S2]]", cites=[(0, "S2", s2)])
    r = env["client"].post(
        "/draft",
        content=iter([stream]),
        headers={"content-type": "text/event-stream", "accept": "text/markdown"},
    )
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/markdown")
    assert "[^1]: S2" in r.text
    assert int(r.headers["x-staged-bytes-written"]) > 0

    # 缺证时即使 Accept: text/markdown 也返回结构化拒收 JSON
    bad = _draft_stream(env, "[[S9]]", cites=[])
    r2 = env["client"].post(
        "/draft",
        content=iter([bad]),
        headers={"content-type": "text/event-stream", "accept": "text/markdown"},
    )
    assert r2.headers["content-type"].startswith("application/json")
    assert r2.json()["status"] == "missing_evidence"


def test_draft_api_alias_and_stream_errors(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    stream = _draft_stream(env, "[[S1]]", cites=[(0, "S1", s1)])
    r = post_draft(env["client"], stream, chunk=7)
    assert r.json()["status"] == "delivered"
    r_alias = env["client"].post(
        "/api/draft", content=iter([stream]),
        headers={"content-type": "text/event-stream"},
    )
    assert r_alias.status_code == 200
    assert r_alias.json()["status"] == "delivered"

    # 单事件超 4 KiB -> 413
    big = b"data: " + b"x" * 4096 + b"\n\n"
    r413 = post_draft(env["client"], big)
    assert r413.status_code == 413
    assert r413.json()["status"] == "stream_error"

    # 事件载荷不是合法 JSON -> 400
    bad_json = b'data: {not-json\n\n'
    r400 = post_draft(env["client"], bad_json)
    assert r400.status_code == 400
    assert r400.json()["status"] == "stream_error"


def test_draft_rejection_split_invariant(env):
    body = "缺证场景 [[S1]] [[S2]]。"
    stream = _draft_stream(
        env,
        body,
        cites=[(0, "S1", "错误引文")],  # S1 也不符；S2 无调用
    )
    baseline = _canonical_draft(post_draft(env["client"], stream, chunk=len(stream)).json())
    assert baseline["status"] == "missing_evidence"
    assert baseline["missing_segments"] == ["S1", "S2"]
    for size in (1, 2, 5, 33, 512):
        got = _canonical_draft(post_draft(env["client"], stream, chunk=size).json())
        assert got == baseline, f"拒收结论在 chunk={size} 下不一致"
