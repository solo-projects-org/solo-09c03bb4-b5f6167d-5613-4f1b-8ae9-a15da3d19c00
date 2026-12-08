"""单 choice SSE 中交错 cite tool_call 的收集与 /verify 规则核对。

从 ``app.main`` 抽出的共享批次状态机：``POST /verify`` 与 ``POST /draft``
都通过 :class:`CallCollector` 处理 tool_calls，保证出稿 API 对“每个引用
段号是否存在按 /verify 规则与原文核对一致的 cite 调用”的判定与 /verify
完全同源、同规则（增量 arguments 解析、8 KiB 单条引文上限、逐码点比对、
未知段号只退该条）。
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .args_parser import ArgumentsError, IncrementalArgumentsParser
from .compare import compare_quote
from .config import Settings
from .quote_sink import QuoteBufferOverflow, QuoteSink
from .textbook import is_known_sid, segment_path


@dataclass
class CallState:
    index: int
    parser: Optional[IncrementalArgumentsParser] = None
    sink: Optional[QuoteSink] = None
    sink_path: Optional[str] = None
    error: Optional[str] = None          # 该条自身的参数/缓冲错误，只退该条
    bytes_written: int = 0


class CallCollector:
    """累积一个 SSE 批次内按 ``index`` 区分的全部 cite 调用状态。"""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.calls: dict[int, CallState] = {}
        self.finish_reason: Optional[str] = None

    def make_sink(self, call: CallState) -> QuoteSink:
        # 同一条引文无论分多少片段，都写入同一个暂存文件
        if call.sink is None:
            name = f"quote-{uuid.uuid4().hex}.txt"
            path = self.settings.quote_dir / name
            call.sink_path = str(path)
            call.sink = QuoteSink(path, self.settings.max_quote_buffer_bytes)
        return call.sink

    def feed_payload(self, payload: dict) -> None:
        """处理一个已解析的 SSE data 事件 JSON（单 choice，其余 choice 忽略）。"""
        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices:
            return
        choice = choices[0]  # 单 choice 流，其余 choice 忽略
        if not isinstance(choice, dict):
            return

        delta = choice.get("delta")
        if isinstance(delta, dict):
            for tc in delta.get("tool_calls") or []:
                if not isinstance(tc, dict) or "index" not in tc:
                    continue
                idx = tc["index"]
                if not isinstance(idx, int) or isinstance(idx, bool):
                    continue
                call = self.calls.get(idx)
                if call is None:
                    call = CallState(index=idx)
                    self.calls[idx] = call
                    call.parser = IncrementalArgumentsParser(
                        sink_factory=lambda c=call: self.make_sink(c)
                    )
                fn = tc.get("function") or {}
                fragment = fn.get("arguments")
                if isinstance(fragment, str) and fragment and call.error is None:
                    try:
                        assert call.parser is not None
                        call.parser.feed(fragment.encode("utf-8"))
                    except ArgumentsError as exc:
                        call.error = f"invalid_arguments: {exc}"
                    except QuoteBufferOverflow as exc:
                        call.error = f"quote_buffer_overflow: {exc}"

        reason = choice.get("finish_reason")
        if reason is not None:
            self.finish_reason = reason

    def finalize_call(self, call: CallState) -> dict:
        """一条 tool_call 收尾：落盘、查段号、逐码点核对。"""
        settings = self.settings
        result: dict = {"index": call.index, "status": "rejected"}
        if call.sink_path is not None:
            result["quote_path"] = call.sink_path
        result["bytes_written_to_disk"] = call.bytes_written
        result["compared_codepoint_pairs"] = 0

        if call.error is not None:
            # 出错条目也要关闭已打开的暂存文件，并回报已写盘字节
            if call.sink is not None and not call.sink.closed:
                try:
                    call.bytes_written = call.sink.close()
                except OSError:
                    pass
                result["bytes_written_to_disk"] = call.bytes_written
            result["error"] = call.error
            return result

        parser = call.parser
        assert parser is not None
        try:
            parser.finish()
        except ArgumentsError as exc:
            result["error"] = f"invalid_arguments: {exc}"
            return result

        if call.sink is not None:
            call.bytes_written = call.sink.close()
        result["bytes_written_to_disk"] = call.bytes_written
        if parser.sid is None or call.sink is None:
            result["error"] = "invalid_arguments: missing sid or quote"
            return result

        sid = parser.sid
        result["sid"] = sid
        if not is_known_sid(sid, settings.textbook_dir):
            # 段号未知：只退该条，其余条目照常核对
            result["error"] = "unknown_sid"
            return result

        verdict = compare_quote(
            Path(call.sink_path),
            segment_path(sid, settings.textbook_dir),
            settings,
        )
        result["status"] = "verified"
        result.update(verdict)
        return result

    def finalize_all(self) -> list[dict]:
        """按 index 排序核对全部调用。"""
        return [
            self.finalize_call(self.calls[idx]) for idx in sorted(self.calls)
        ]

    def close_open_sinks(self) -> None:
        """截断路径：关闭所有尚未关闭的引文暂存文件。"""
        for call in self.calls.values():
            if call.sink is not None and not call.sink.closed:
                try:
                    call.bytes_written = call.sink.close()
                except OSError:
                    pass

    def pending_items(self) -> list[dict]:
        """截断路径的逐条 pending 回报（不做任何比对结论）。"""
        items = []
        for idx in sorted(self.calls):
            call = self.calls[idx]
            if call.sink is not None and not call.sink.closed:
                try:
                    call.bytes_written = call.sink.close()
                except OSError:
                    pass
            items.append(
                {
                    "index": idx,
                    "status": "pending",
                    "quote_path": call.sink_path,
                    "bytes_written_to_disk": call.bytes_written,
                    "compared_codepoint_pairs": 0,
                    "error": call.error,
                }
            )
        return items

    @staticmethod
    def verified_sids(items: list[dict]) -> set[str]:
        """按 /verify 规则判定“核对一致”的段号集合。

        只有 ``status=verified`` 且 ``match=true``（逐码点完全一致）的
        调用才算该段号有证据；参数错误、未知段号、引文不符均不计入。
        """
        return {
            item["sid"]
            for item in items
            if item.get("status") == "verified"
            and item.get("match") is True
            and isinstance(item.get("sid"), str)
        }
