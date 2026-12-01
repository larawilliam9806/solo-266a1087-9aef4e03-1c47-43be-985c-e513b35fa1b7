"""Incremental stop-word matcher for streaming text.

The gateway must never emit text that could later turn out to be the beginning
of a stop word.  The matcher therefore holds back the longest suffix of
everything received so far that is still a *proper* prefix of some stop word,
and publishes every other character immediately.  When the text ends naturally
the held-back tail is flushed; when a stop word matches, nothing from the start
of the match onwards is ever published.

Stop words are matched as literal, case-sensitive strings.  Because matching
runs on the concatenated text rather than on individual tokens, a stop word can
span any number of token (chunk) boundaries.
"""

from __future__ import annotations

from dataclasses import dataclass, field


def _dedupe(stop_words):
    seen = set()
    ordered = []
    for word in stop_words:
        if not isinstance(word, str):
            raise TypeError("stop words must be strings")
        if word not in seen:
            seen.add(word)
            ordered.append(word)
    return ordered


@dataclass
class StopWordFilter:
    """Stateful streaming stop-word filter.

    Feed text with :meth:`feed`, which returns the text that is safe to
    publish.  Call :meth:`flush` at the natural end of the stream.  Once
    :attr:`matched` is true no further text is emitted.

    An empty stop word matches immediately, before any text is generated, and
    suppresses the whole reply.
    """

    stop_words: list[str]
    _pending: str = field(init=False, default="", repr=False)
    _matched_word: str | None = field(init=False, default=None)
    _empty_match: bool = field(init=False, default=False)

    def __post_init__(self):
        self.stop_words = _dedupe(self.stop_words)
        # Longest first so that, when several words start at the same offset,
        # the reported word is the most specific one.
        self.stop_words.sort(key=len, reverse=True)
        self._empty_match = "" in self.stop_words

    @property
    def matched(self) -> bool:
        return self._matched_word is not None or self._empty_match

    @property
    def matched_word(self) -> str | None:
        if self._empty_match and self._matched_word is None:
            return ""
        return self._matched_word

    @property
    def held_back(self) -> str:
        """Suffix withheld because it may still grow into a stop word."""
        return self._pending

    def feed(self, chunk: str) -> str:
        """Consume ``chunk`` and return the newly safe prefix to publish."""
        if not isinstance(chunk, str):
            raise TypeError("chunk must be a string")
        if not chunk or self.matched:
            return ""

        text = self._pending + chunk

        # A stop word may begin in the previously withheld text and finish in
        # this chunk, so scan the combined text.  The earliest start wins:
        # everything from that point on must be suppressed.
        best_index = -1
        best_word = None
        for word in self.stop_words:
            if not word:
                continue
            index = text.find(word)
            if index != -1 and (best_index == -1 or index < best_index):
                best_index = index
                best_word = word

        if best_word is not None:
            safe = text[:best_index]
            self._matched_word = best_word
            self._pending = ""
            return safe

        # No complete match.  Only a proper prefix of a stop word needs to be
        # withheld; every character before the longest such suffix is certain
        # never to become part of a stop word.
        hold = 0
        for word in self.stop_words:
            if not word:
                continue
            longest = min(len(word) - 1, len(text))
            for length in range(longest, hold, -1):
                if text.endswith(word[:length]):
                    hold = length
                    break

        cut = len(text) - hold
        safe = text[:cut]
        self._pending = text[cut:]
        return safe

    def flush(self) -> str:
        """Natural end of stream: release the held-back tail (no match)."""
        tail = self._pending
        self._pending = ""
        if self.matched:
            return ""
        return tail
