"""出稿（``POST /draft``）核心：``[[段号]]`` 脚注改写与受控暂存。

两部分：

- :class:`MarkerRewriter`：逐字符流式把正文里的 ``[[段号]]`` 改写成
  Markdown 脚注引用 ``[^n]``。标记的任意部分都可以跨 ``delta.content``
  事件（请求字节切分则由 :mod:`app.sse_parser` 保证同结论）。脚注号按
  段号**首次引用**的次序分配，同一段号始终共用同一个编号；无法构成合法
  标记的候选（非法段号字符、超长、流末未闭合）一律按原文照录。
- :class:`DraftStaging`：正文原文与待交稿件各落一个无缓冲暂存文件，
  两个内存写缓冲的 UTF-8 字节**合计**受 ``max_memory_bytes``（默认
  8 KiB）共享上限约束，任一字符入缓冲前先把最满的缓冲刷盘；实际
  ``os.write`` 字节精确累计，供响应头上报“暂存正文和稿件实际写盘的
  总字节数”。单条 cite 引文的 8 KiB 上限仍由 :class:`app.quote_sink.QuoteSink`
  独立保证，不在本模块预算内。
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

# 段号语法与 app.textbook 的安全白名单保持一致（文件名即段号）
_SEGMENT_ID_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
)
MAX_SEGMENT_ID_CHARS = 255  # 与常见文件名上限同量级，仅约束待决候选状态


class DraftBufferOverflow(Exception):
    """正文+稿件的共享内存暂存在合法配置下仍无法容纳新字符。"""


@dataclass(frozen=True)
class DiskUsage:
    body_path: str
    draft_path: str
    body_bytes_written: int
    draft_bytes_written: int
    total_bytes_written: int

    def to_dict(self) -> dict:
        return {
            "body_path": self.body_path,
            "draft_path": self.draft_path,
            "body_bytes_written_to_disk": self.body_bytes_written,
            "draft_bytes_written_to_disk": self.draft_bytes_written,
            "total_bytes_written_to_disk": self.total_bytes_written,
        }


class MarkerRewriter:
    """``[[段号]] -> [^n]`` 的增量状态机，输出经 ``emit`` 逐段写出。

    状态：
      normal      正文逐字输出，等待第一个 ``[``
      one_open    已见一个 ``[``（待决，尚未输出）
      inner       已见 ``[[``，正在收集段号
      one_close   段号后已见第一个 ``]``，等待第二个 ``]``
    """

    def __init__(self, emit: Callable[[str], None]) -> None:
        self._emit = emit
        self._state = "normal"
        self._inner = ""
        #: 段号 -> 脚注编号（dict 插入顺序即首次引用次序）
        self.numbers: dict[str, int] = {}
        #: 按首次引用次序去重后的段号
        self.order: list[str] = []

    # ---- 对外接口 ----
    def feed(self, text: str) -> None:
        for ch in text:
            self._feed_char(ch)

    def finish(self) -> None:
        """流结束：把仍悬而未决的标记候选按原文照录。"""
        if self._state == "one_open":
            self._emit("[")
        elif self._state == "inner":
            self._emit("[[" + self._inner)
        elif self._state == "one_close":
            self._emit("[[" + self._inner + "]")
        self._state = "normal"
        self._inner = ""

    def footnotes(self) -> list[dict]:
        return [
            {"number": self.numbers[seg], "sid": seg}
            for seg in self.order
        ]

    # ---- 内部状态机 ----
    def _feed_char(self, ch: str) -> None:
        state = self._state
        if state == "normal":
            if ch == "[":
                self._state = "one_open"
            else:
                self._emit(ch)
            return

        if state == "one_open":
            if ch == "[":
                # 确认是标记开头：两个 '[' 被替换流程吞掉，不进稿件
                self._state = "inner"
                self._inner = ""
            else:
                # 单个 '[' 只是普通正文
                self._emit("[")
                self._reprocess_normal(ch)
            return

        if state == "inner":
            if ch == "]":
                self._state = "one_close"
            elif ch in _SEGMENT_ID_CHARS and len(self._inner) < MAX_SEGMENT_ID_CHARS:
                self._inner += ch
            else:
                # 段号含非法字符或超长：候选不是标记，[[inner 整体回退照录
                self._emit("[[" + self._inner)
                self._state = "normal"
                self._reprocess_normal(ch)
            return

        # state == "one_close"
        if ch == "]":
            self._complete_marker()
        else:
            # [[inner] 后面不是 ]：候选回退为字面正文，当前字符重新判定
            self._emit("[[" + self._inner + "]")
            self._state = "normal"
            self._reprocess_normal(ch)

    def _reprocess_normal(self, ch: str) -> None:
        """回退后把当前字符当作 normal 状态的输入重新走一遍。"""
        if ch == "[":
            self._state = "one_open"
        else:
            self._state = "normal"
            self._emit(ch)

    def _complete_marker(self) -> None:
        seg = self._inner
        self._state = "normal"
        self._inner = ""
        if not seg:
            # [[]] 不是合法段号标记，原样照录
            self._emit("[[]]")
            return
        if seg not in self.numbers:
            self.numbers[seg] = len(self.order) + 1
            self.order.append(seg)
        self._emit(f"[^{self.numbers[seg]}]")


class DraftStaging:
    """正文原文 + 待交稿件的双缓冲、双文件受控暂存。

    内存中只保留两个尚未刷盘的 str 缓冲，其 UTF-8 字节合计永不超过
    ``max_memory_bytes``（每个字符加入前调用 :meth:`_reserve` 腾位，
    必要时刷掉当前字节最多的缓冲）。落盘使用无缓冲原始 IO，
    ``*_bytes_written`` 即实际 ``os.write`` 的字节累计。
    """

    def __init__(
        self,
        body_path: Path,
        draft_path: Path,
        max_memory_bytes: int,
    ) -> None:
        if max_memory_bytes < 4:
            raise ValueError("max_memory_bytes must be >= 4")
        self._limit = max_memory_bytes
        self._body_fd = os.open(
            body_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644
        )
        self._draft_fd = os.open(
            draft_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644
        )
        self.body_path = str(body_path)
        self.draft_path = str(draft_path)
        self._body_buf = ""
        self._draft_buf = ""
        self._body_buf_bytes = 0
        self._draft_buf_bytes = 0
        self.body_bytes_written = 0
        self.draft_bytes_written = 0
        self.closed = False

    @property
    def buffered_bytes(self) -> int:
        """当前两个内存缓冲合计的 UTF-8 字节数（审计/测试用）。"""
        return self._body_buf_bytes + self._draft_buf_bytes

    # ---- 写入接口 ----
    def append_body_char(self, ch: str) -> None:
        self._append("body", ch)

    def append_draft_char(self, ch: str) -> None:
        self._append("draft", ch)

    def append_body_text(self, text: str) -> None:
        for ch in text:
            self.append_body_char(ch)

    def append_draft_text(self, text: str) -> None:
        for ch in text:
            self.append_draft_char(ch)

    # ---- 内部实现 ----
    def _append(self, target: str, ch: str) -> None:
        n = len(ch.encode("utf-8"))
        self._reserve(n)
        if target == "body":
            self._body_buf += ch
            self._body_buf_bytes += n
        else:
            self._draft_buf += ch
            self._draft_buf_bytes += n

    def _reserve(self, need: int) -> None:
        while self.buffered_bytes + need > self._limit:
            # 优先刷占用最大的缓冲；两个都空仍放不下（仅可能配置非法）则报错
            if self._body_buf_bytes >= self._draft_buf_bytes:
                if not self._flush_body() and not self._flush_draft():
                    break
            else:
                if not self._flush_draft() and not self._flush_body():
                    break
        if self.buffered_bytes + need > self._limit:
            raise DraftBufferOverflow(
                f"draft staging memory exceeds {self._limit} UTF-8 bytes"
            )

    def _flush_body(self) -> bool:
        if not self._body_buf:
            return False
        payload = self._body_buf.encode("utf-8")
        os.write(self._body_fd, payload)
        self.body_bytes_written += len(payload)
        self._body_buf = ""
        self._body_buf_bytes = 0
        return True

    def _flush_draft(self) -> bool:
        if not self._draft_buf:
            return False
        payload = self._draft_buf.encode("utf-8")
        os.write(self._draft_fd, payload)
        self.draft_bytes_written += len(payload)
        self._draft_buf = ""
        self._draft_buf_bytes = 0
        return True

    def close(self) -> DiskUsage:
        """刷残余缓冲、关闭文件并返回实际写盘字节统计。幂等。"""
        if not self.closed:
            self._flush_body()
            self._flush_draft()
            os.close(self._body_fd)
            os.close(self._draft_fd)
            self.closed = True
        return self.usage()

    def usage(self) -> DiskUsage:
        return DiskUsage(
            body_path=self.body_path,
            draft_path=self.draft_path,
            body_bytes_written=self.body_bytes_written,
            draft_bytes_written=self.draft_bytes_written,
            total_bytes_written=self.body_bytes_written
            + self.draft_bytes_written,
        )
