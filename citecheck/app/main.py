"""教材引文核对与出稿服务（FastAPI）。

- ``POST /verify``：接收 OpenAI Chat Completions 单 choice 的 SSE 字节流
  （请求体即原始 SSE，可在任意字节处切分），按 index 增量还原交错的
  cite tool_call，逐条与本地教材原文逐码点核对。
- ``POST /draft``：同样接收单 choice SSE，额外把 ``delta.content`` 中的
  ``[[段号]]`` 跨事件改写为按首次引用次序编号的 Markdown 脚注。仅当收到
  ``tool_calls`` 结束原因与 ``[DONE]``，且每个引用段号都有按 /verify
  规则核对一致的 cite 调用时才交付整稿；完整流缺证则列出缺证段号，
  流截断则回报待核。响应头给出正文+稿件实际写盘的总字节数。
"""
from __future__ import annotations

import json
import uuid
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from .collector import CallCollector
from .config import Settings, get_settings
from .draft import DraftStaging, MarkerRewriter
from .sse_parser import IncrementalSSEParser, SSEEventTooLarge


def _staging_headers(settings: Settings, usage) -> dict[str, str]:
    """出稿暂存写盘字节响应头：主头为正文+稿件总计，另有分项头。"""
    return {
        "X-Staged-Bytes-Written": str(usage.total_bytes_written),
        "X-Staged-Total-Bytes-Written": str(usage.total_bytes_written),
        "X-Staged-Body-Bytes-Written": str(usage.body_bytes_written),
        "X-Staged-Draft-Bytes-Written": str(usage.draft_bytes_written),
        "X-Staged-Memory-Limit": str(settings.max_draft_buffer_bytes),
    }


def _finish_reason_reason(done_marker: bool, finish_reason: str | None) -> str:
    """与 /verify 一致的截断原因措辞。"""
    if not done_marker:
        return "stream_truncated"
    return f"unexpected_finish_reason: {finish_reason!r}"


def _feed_content(
    payload: dict, staging: DraftStaging, rewriter: MarkerRewriter
) -> None:
    """把一个事件里的 delta.content 同时写入正文暂存并喂给标记改写器。"""
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        return
    choice = choices[0]  # 单 choice 流
    if not isinstance(choice, dict):
        return
    delta = choice.get("delta")
    if not isinstance(delta, dict):
        return
    content = delta.get("content")
    if isinstance(content, str) and content:
        # 正文照录（含 [[段号]] 原样），稿件侧由 rewriter 产出改写结果
        staging.append_body_text(content)
        rewriter.feed(content)


def _build_app(settings: Settings) -> FastAPI:
    app = FastAPI(title="citecheck", version="1.1.0")

    def ensure_dirs() -> None:
        settings.quote_dir.mkdir(parents=True, exist_ok=True)
        if not settings.textbook_dir.is_dir():
            raise RuntimeError(f"textbook dir not found: {settings.textbook_dir}")

    async def read_sse(request: Request, on_data) -> None:
        """逐块解析 SSE 并把 data 事件 JSON 交给 on_data；统一异常映射。"""
        sse = IncrementalSSEParser(settings.max_event_bytes)
        async for chunk in request.stream():
            for event in sse.feed(chunk):
                if event[0] == "done":
                    await on_data(None, done=True)
                else:
                    try:
                        payload = json.loads(event[1].decode("utf-8"))
                    except (ValueError, UnicodeDecodeError) as exc:
                        raise ValueError(
                            f"event data is not valid JSON: {exc}"
                        ) from exc
                    await on_data(payload, done=False)

    async def process_verify(request: Request) -> JSONResponse:
        ensure_dirs()
        collector = CallCollector(settings)
        done_marker = False

        async def on_event(payload, done: bool) -> None:
            nonlocal done_marker
            if done:
                done_marker = True
            else:
                collector.feed_payload(payload)

        try:
            await read_sse(request, on_event)
        except SSEEventTooLarge as exc:
            return JSONResponse(
                status_code=413,
                content={"status": "stream_error", "error": f"event_too_large: {exc}"},
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=400,
                content={"status": "stream_error", "error": str(exc)},
            )

        confirmed = (
            done_marker
            and collector.finish_reason == "tool_calls"
        )

        if not confirmed:
            # 流截断（缺 [DONE] 或 finish_reason）：整批待核，不做比对结论
            reason = _finish_reason_reason(done_marker, collector.finish_reason)
            return JSONResponse(
                status_code=200,
                content={
                    "status": "pending",
                    "reason": reason,
                    "items": collector.pending_items(),
                },
            )

        items = collector.finalize_all()
        if not items:
            return JSONResponse(
                status_code=400,
                content={
                    "status": "stream_error",
                    "error": "tool_calls finish_reason but no tool_call received",
                },
            )
        return JSONResponse(
            status_code=200,
            content={
                "status": "confirmed",
                "finish_reason": collector.finish_reason,
                "items": items,
            },
        )

    async def process_draft(request: Request) -> Response:
        ensure_dirs()
        collector = CallCollector(settings)
        # 正文/稿件暂存复用引文暂存卷（CITECHECK_QUOTE_DIR），与 quote-*.txt 并列
        body_path = settings.quote_dir / f"draft-body-{uuid.uuid4().hex}.txt"
        draft_path = settings.quote_dir / f"draft-markdown-{uuid.uuid4().hex}.txt"
        staging = DraftStaging(
            body_path, draft_path, settings.max_draft_buffer_bytes
        )
        rewriter = MarkerRewriter(staging.append_draft_text)
        done_marker = False

        async def on_event(payload, done: bool) -> None:
            nonlocal done_marker
            if done:
                done_marker = True
                return
            _feed_content(payload, staging, rewriter)
            collector.feed_payload(payload)

        try:
            await read_sse(request, on_event)
        except SSEEventTooLarge as exc:
            usage = staging.close()
            collector.close_open_sinks()
            return JSONResponse(
                status_code=413,
                content={"status": "stream_error", "error": f"event_too_large: {exc}"},
                headers=_staging_headers(settings, usage),
            )
        except ValueError as exc:
            usage = staging.close()
            collector.close_open_sinks()
            return JSONResponse(
                status_code=400,
                content={"status": "stream_error", "error": str(exc)},
                headers=_staging_headers(settings, usage),
            )
        except Exception as exc:  # 防御性兜底：关闭暂存句柄并返回结构化 500
            usage = staging.close()
            collector.close_open_sinks()
            return JSONResponse(
                status_code=500,
                content={"status": "stream_error", "error": f"internal_error: {exc}"},
                headers=_staging_headers(settings, usage),
            )

        # 流内标记全部喂完：把流末未闭合候选按原文落进稿件
        rewriter.finish()

        confirmed = done_marker and collector.finish_reason == "tool_calls"
        footnotes = rewriter.footnotes()
        referenced = list(rewriter.order)

        if not confirmed:
            # 截断（或缺 [DONE] / 结束原因不是 tool_calls）：报待核，
            # 不做缺证判定，也不交付稿件。
            reason = _finish_reason_reason(done_marker, collector.finish_reason)
            items = collector.pending_items()
            usage = staging.close()
            return JSONResponse(
                status_code=200,
                content={
                    "status": "pending",
                    "reason": reason,
                    "referenced_segments": referenced,
                    "missing_segments": [],
                    "footnotes": footnotes,
                    "markdown": None,
                    "draft": None,
                    "citations": items,
                    "staging": usage.to_dict(),
                },
                headers=_staging_headers(settings, usage),
            )

        # 完整流：按 /verify 同规则收尾全部 cite 调用
        items = collector.finalize_all()
        verified_sids = CallCollector.verified_sids(items)
        missing = [seg for seg in referenced if seg not in verified_sids]

        if missing:
            # 完整流但缺证：列出缺证段号（保持正文首次引用次序），不交付整稿
            usage = staging.close()
            return JSONResponse(
                status_code=200,
                content={
                    "status": "missing_evidence",
                    "reason": "missing_verified_citations",
                    "finish_reason": collector.finish_reason,
                    "referenced_segments": referenced,
                    "missing_segments": missing,
                    "footnotes": footnotes,
                    "markdown": None,
                    "draft": None,
                    "citations": items,
                    "staging": usage.to_dict(),
                },
                headers=_staging_headers(settings, usage),
            )

        # 全部引用段号均有核对一致的 cite：追加脚注定义并交付整稿。
        # 先补空行，保证脚注定义从行首开始（正文末未必带换行）。
        if footnotes:
            staging.append_draft_text("\n\n")
            for note in footnotes:
                staging.append_draft_text(f"[^{note['number']}]: {note['sid']}\n")
        usage = staging.close()
        markdown = Path(staging.draft_path).read_text(encoding="utf-8")

        payload = {
            "status": "delivered",
            "finish_reason": collector.finish_reason,
            "markdown": markdown,
            # 字段别名：部分编辑端/调用方按 draft 取成稿
            "draft": markdown,
            "footnotes": footnotes,
            "referenced_segments": referenced,
            "missing_segments": [],
            "citations": items,
            "staging": usage.to_dict(),
        }
        headers = _staging_headers(settings, usage)

        # 编辑器可用 Accept: text/markdown 直接取 Markdown 原文；
        # 默认（JSON / */*）返回带结构化核对结果的 JSON。
        accept = request.headers.get("accept", "")
        if "text/markdown" in accept and "application/json" not in accept:
            return Response(
                content=markdown,
                media_type="text/markdown; charset=utf-8",
                headers=headers,
            )
        return JSONResponse(status_code=200, content=payload, headers=headers)

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/segments")
    async def list_segments() -> dict:
        ensure_dirs()
        root = settings.textbook_dir
        sids = sorted(p.stem for p in root.glob("*.txt")) if root.is_dir() else []
        return {"segments": sids}

    @app.post("/verify")
    async def verify(request: Request) -> JSONResponse:
        return await process_verify(request)

    @app.post("/draft", response_model=None)
    async def draft(request: Request) -> Response:
        return await process_draft(request)

    # 路径别名：与 /draft 同处理，方便不同网关/调用方习惯
    app.add_api_route(
        "/api/draft",
        draft,
        methods=["POST"],
        response_model=None,
    )

    return app


app = _build_app(get_settings())
