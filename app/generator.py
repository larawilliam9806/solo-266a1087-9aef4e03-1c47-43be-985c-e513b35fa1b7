"""Local, token-by-token stand-in for a customer-service model.

The gateway does not depend on a real model: it consumes any object exposing
``stream(prompt)`` that returns an async iterator of text fragments.  This
module provides a deterministic local generator so the demo can run offline.
"""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import AsyncIterator

# Keyword -> reply.  The first keyword found in the prompt selects the reply;
# the fallback is a generic greeting.  Replies are Chinese on purpose: the
# tokenizer splits by characters, which makes cross-token stop words easy to
# observe in the browser.
_REPLIES: tuple[tuple[tuple[str, ...], str], ...] = (
    (
        ("退款", "退货", "refund"),
        "您好，退款申请提交后一般会在 1-3 个工作日内完成审核。"
        "审核通过后款项将原路退回，具体到账时间以银行处理为准。"
        "如果超过 3 个工作日仍未到账，请提供订单号，我来帮您催办。",
    ),
    (
        ("物流", "快递", "发货", "shipping"),
        "您好，您的包裹目前正在运输途中。"
        "正常情况下会在 2-4 天内送达，偏远地区可能需要更长时间。"
        "您可以在订单详情页查看实时物流轨迹，如遇异常请随时联系我们。",
    ),
    (
        ("发票", "开票", "invoice"),
        "您好，电子发票会在订单完成后自动开具，并发送到您预留的邮箱。"
        "如果需要修改抬头或税号，请在开票前联系我们更新信息。",
    ),
    (
        ("密码", "登录", "账号", "account"),
        "您好，请先确认账号和密码输入无误。"
        "如果忘记密码，可以在登录页点击“忘记密码”并通过手机验证码重置。"
        "多次失败后账号可能会临时锁定，请稍后再试。",
    ),
)

_GENERIC_REPLY = (
    "您好，很高兴为您服务。我已经收到您的问题，"
    "会先核对相关信息，再给您准确的答复。"
    "请问您方便提供订单号或更多细节吗？"
)

_TOKEN_SIZES = (1, 2, 1, 3, 2, 1, 2, 1, 3, 1, 2)

_WHITESPACE = re.compile(r"\s+")


def pick_reply(prompt: str) -> str:
    lowered = (prompt or "").lower()
    for keywords, reply in _REPLIES:
        if any(keyword.lower() in lowered for keyword in keywords):
            return reply
    return _GENERIC_REPLY


def iter_tokens(text: str) -> list[str]:
    """Split text into deterministic fragments of 1-3 characters."""
    tokens = []
    index = 0
    step = 0
    while index < len(text):
        size = _TOKEN_SIZES[step % len(_TOKEN_SIZES)]
        tokens.append(text[index : index + size])
        index += size
        step += 1
    return tokens


class LocalGenerator:
    """Deterministic local generator with a configurable per-token delay."""

    def __init__(self, token_delay_ms: float = 35.0):
        self.token_delay = max(0.0, float(token_delay_ms)) / 1000.0

    @classmethod
    def from_env(cls) -> "LocalGenerator":
        raw = os.environ.get("TOKEN_DELAY_MS", "35")
        try:
            delay = float(raw)
        except ValueError:
            delay = 35.0
        return cls(delay)

    def reply_for(self, prompt: str) -> str:
        return pick_reply(prompt)

    async def stream(self, prompt: str) -> AsyncIterator[str]:
        text = self.reply_for(prompt)
        for token in iter_tokens(text):
            if self.token_delay:
                await asyncio.sleep(self.token_delay)
            yield token
