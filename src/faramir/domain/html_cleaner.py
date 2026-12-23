from __future__ import annotations

import html
import re
from html.parser import HTMLParser

_WHITESPACE_RE = re.compile(r"\s+")
_SKIP_TAGS = frozenset({"script", "style", "noscript", "svg", "iframe", "canvas", "template"})
_CHROME_STRIP_TAGS = frozenset({"head", "nav", "footer", "aside"})
_PROMPT_DELIMITER_TAGS = frozenset(
    {"untrusted_dom_snippet", "site_playbook", "system", "developer", "assistant", "instructions"}
)
_IGNORED_VISIBLE_TAGS = frozenset({"script", "style", "noscript", "svg"})
_CONTENT_TAGS = frozenset({"article", "main", "p", "li"})
_SPA_ROOT_IDS = frozenset({"__next", "root", "app"})
_SCRIPT_RENDER_MARKERS = (
    "document.write(",
    ".innerhtml",
    "document.createelement(",
    "__initial_state__",
    "__nuxt__",
)
_MIN_SNIPPET_VISIBLE_CHARS = 100
_VOID_ELEMENTS = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)
_KEEP_ATTRS = frozenset(
    {
        "id",
        "class",
        "href",
        "src",
        "datetime",
        "aria-label",
        "role",
        "itemprop",
        "rel",
        "title",
        "alt",
        "name",
        "content",
        "lang",
        "type",
        "value",
    }
)
_MAX_DATA_ATTR_LEN = 120
_MIN_VISIBLE_TEXT_CHARS = 250
_MIN_RICH_CONTENT_ELEMENTS = 3
_MIN_ELEMENT_TEXT_CHARS = 20
_MIN_SCRIPT_CHARS = 4_000
_MIN_SCRIPT_TAGS = 3


def _truncate_utf8_str(text: str, max_bytes: int) -> str:
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


class _JsShellDetector(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._ignore_depth = 0
        self._in_script = 0
        self._in_noscript = 0
        self.script_count = 0
        self.script_chars = 0
        self.has_module_script = False
        self.has_spa_marker = False
        self._visible_chunks: list[str] = []
        self._content_stack: list[tuple[str, list[str]]] = []
        self.rich_content_count = 0

    def _check_spa_attrs(self, attrs: list[tuple[str, str | None]]) -> None:
        if self.has_spa_marker:
            return
        for name, value in attrs:
            attr = name.lower()
            if attr == "id" and value is not None and value.strip().lower() in _SPA_ROOT_IDS:
                self.has_spa_marker = True
                return
            if attr in ("data-reactroot", "ng-version"):
                self.has_spa_marker = True
                return

    def _pop_content_frame(self, chunks: list[str]) -> None:
        collapsed = _WHITESPACE_RE.sub(" ", "".join(chunks)).strip()
        if len(collapsed) >= _MIN_ELEMENT_TEXT_CHARS:
            self.rich_content_count += 1

    @staticmethod
    def _is_module_script(attrs: list[tuple[str, str | None]]) -> bool:
        return any(
            name.lower() == "type" and value is not None and value.strip().lower() == "module"
            for name, value in attrs
        )

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        self._check_spa_attrs(attrs)
        if t == "script":
            self.script_count += 1
            self._in_script += 1
            if not self.has_module_script and self._is_module_script(attrs):
                self.has_module_script = True
        elif t == "noscript":
            self._in_noscript += 1
        if t in _IGNORED_VISIBLE_TAGS:
            self._ignore_depth += 1
            return
        if self._ignore_depth == 0 and t in _CONTENT_TAGS:
            self._content_stack.append((t, []))

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        self._check_spa_attrs(attrs)
        if t == "script":
            self.script_count += 1
            if not self.has_module_script and self._is_module_script(attrs):
                self.has_module_script = True

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "script":
            self._in_script = max(0, self._in_script - 1)
        elif t == "noscript":
            self._in_noscript = max(0, self._in_noscript - 1)
        if t in _IGNORED_VISIBLE_TAGS:
            self._ignore_depth = max(0, self._ignore_depth - 1)
            return
        if self._ignore_depth == 0 and t in _CONTENT_TAGS:
            for idx in range(len(self._content_stack) - 1, -1, -1):
                if self._content_stack[idx][0] == t:
                    while len(self._content_stack) > idx:
                        _, chunks = self._content_stack.pop()
                        self._pop_content_frame(chunks)
                    break

    def handle_data(self, data: str) -> None:
        if self._in_script > 0:
            self.script_chars += len(data)
            if not self.has_spa_marker:
                lowered = data.lower()
                if any(marker in lowered for marker in _SCRIPT_RENDER_MARKERS):
                    self.has_spa_marker = True
        if self._in_noscript > 0 and "javascript" in data.lower():
            self.has_spa_marker = True
        if self._ignore_depth == 0:
            self._visible_chunks.append(data)
            for _, chunks in self._content_stack:
                chunks.append(data)

    def finalize(self) -> bool:
        while self._content_stack:
            _, chunks = self._content_stack.pop()
            self._pop_content_frame(chunks)
        visible_text = _WHITESPACE_RE.sub(" ", "".join(self._visible_chunks)).strip()
        low_content = (
            len(visible_text) < _MIN_VISIBLE_TEXT_CHARS
            and self.rich_content_count < _MIN_RICH_CONTENT_ELEMENTS
        )
        heavy_scripts = (
            self.script_chars >= _MIN_SCRIPT_CHARS
            or self.script_count >= _MIN_SCRIPT_TAGS
            or self.has_module_script
        )
        return low_content and heavy_scripts and self.has_spa_marker


def detect_js_rendered_shell(raw_html: str) -> bool:
    """Return True only when all 3 client-side SPA shell signals hold on raw HTML."""
    if not raw_html or not raw_html.strip():
        return False
    detector = _JsShellDetector()
    detector.feed(raw_html)
    detector.close()
    return detector.finalize()


def _format_kept_attrs(attrs: list[tuple[str, str | None]]) -> str:
    rendered: list[str] = []
    for name, value in attrs:
        attr = name.lower()
        if attr in ("style", "srcset") or attr.startswith("on"):
            continue
        if attr in ("src", "href") and value is not None and value.lstrip().lower().startswith(
            "data:"
        ):
            continue
        if attr == "data-testid":
            keep = True
        elif attr.startswith("data-"):
            keep = value is None or len(value) <= _MAX_DATA_ATTR_LEN
        else:
            keep = attr in _KEEP_ATTRS
        if not keep:
            continue
        if value is None:
            rendered.append(f" {attr}")
        else:
            rendered.append(f' {attr}="{html.escape(value, quote=True)}"')
    return "".join(rendered)


class _HtmlCleaner(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        self._parts.append(f"<{t}{_format_kept_attrs(attrs)}>")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS or self._skip_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        attr_str = _format_kept_attrs(attrs)
        if t in _VOID_ELEMENTS:
            self._parts.append(f"<{t}{attr_str}>")
        else:
            self._parts.append(f"<{t}{attr_str}></{t}>")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0 or t in _VOID_ELEMENTS or t in _PROMPT_DELIMITER_TAGS:
            return
        self._parts.append(f"</{t}>")

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        collapsed = _WHITESPACE_RE.sub(" ", data)
        if not collapsed:
            return
        if collapsed == " " and (not self._parts or self._parts[-1].endswith(" ")):
            return
        self._parts.append(html.escape(collapsed, quote=False))

    def handle_comment(self, data: str) -> None:
        return None

    def result(self) -> str:
        return "".join(self._parts).strip()


def clean_html_for_llm(
    raw_html: str,
    *,
    max_bytes: int | None = None,
    max_chars: int | None = None,
) -> str:
    """Strip non-semantic HTML noise while preserving selector attributes, then optionally slice."""
    if max_chars is not None and max_chars < 0:
        raise ValueError("max_chars must be non-negative")
    if max_bytes is not None and max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")

    cleaner = _HtmlCleaner()
    cleaner.feed(raw_html)
    cleaner.close()
    cleaned = cleaner.result()

    if max_chars is not None and len(cleaned) > max_chars:
        cleaned = cleaned[:max_chars]
    if max_bytes is not None:
        cleaned = _truncate_utf8_str(cleaned, max_bytes)
    return cleaned


class _SnippetHtmlExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._chrome_depth = 0
        self._stripped_header_depth = 0
        self._header_stack: list[bool] = []
        self._body_depth = 0
        self._main_depth = 0
        self._article_depth = 0

        self._all_parts: list[str] = []
        self._all_visible_len = 0
        self._body_parts: list[str] = []
        self._body_visible_len = 0
        self._main_blocks: list[tuple[str, int]] = []
        self._current_main_parts: list[str] = []
        self._current_main_visible_len = 0

    def _is_suppressed(self) -> bool:
        return (
            self._skip_depth > 0
            or self._chrome_depth > 0
            or self._stripped_header_depth > 0
        )

    def _emit_markup(self, chunk: str) -> None:
        self._all_parts.append(chunk)
        if self._body_depth > 0:
            self._body_parts.append(chunk)
        if self._main_depth > 0:
            self._current_main_parts.append(chunk)

    def _emit_text(self, escaped: str, visible_chars: int) -> None:
        if escaped == " ":
            if self._all_parts and not self._all_parts[-1].endswith(" "):
                self._all_parts.append(" ")
            if self._body_depth > 0 and self._body_parts and not self._body_parts[-1].endswith(" "):
                self._body_parts.append(" ")
            if (
                self._main_depth > 0
                and self._current_main_parts
                and not self._current_main_parts[-1].endswith(" ")
            ):
                self._current_main_parts.append(" ")
            return

        self._all_parts.append(escaped)
        self._all_visible_len += visible_chars
        if self._body_depth > 0:
            self._body_parts.append(escaped)
            self._body_visible_len += visible_chars
        if self._main_depth > 0:
            self._current_main_parts.append(escaped)
            self._current_main_visible_len += visible_chars

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return
        if t in _CHROME_STRIP_TAGS:
            self._chrome_depth += 1
            return
        if self._chrome_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        if t == "header":
            strip_header = self._main_depth == 0 and self._article_depth == 0
            self._header_stack.append(strip_header)
            if strip_header:
                self._stripped_header_depth += 1
                return
        if self._stripped_header_depth > 0:
            return

        rendered = f"<{t}{_format_kept_attrs(attrs)}>"
        if t == "body":
            self._body_depth += 1
        elif t == "main":
            if self._main_depth == 0:
                self._current_main_parts = []
                self._current_main_visible_len = 0
            self._main_depth += 1
        elif t == "article":
            self._article_depth += 1
        self._emit_markup(rendered)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if (
            t in _SKIP_TAGS
            or t in _CHROME_STRIP_TAGS
            or t in _PROMPT_DELIMITER_TAGS
            or self._is_suppressed()
        ):
            return
        if t == "header" and self._main_depth == 0 and self._article_depth == 0:
            return
        attr_str = _format_kept_attrs(attrs)
        rendered = f"<{t}{attr_str}>" if t in _VOID_ELEMENTS else f"<{t}{attr_str}></{t}>"
        self._emit_markup(rendered)

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0:
            return
        if t in _CHROME_STRIP_TAGS:
            self._chrome_depth = max(0, self._chrome_depth - 1)
            return
        if self._chrome_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        if t == "header":
            if self._header_stack:
                was_stripped = self._header_stack.pop()
                if was_stripped:
                    self._stripped_header_depth = max(0, self._stripped_header_depth - 1)
                    return
            else:
                self._stripped_header_depth = max(0, self._stripped_header_depth - 1)
                return
        if self._stripped_header_depth > 0 or t in _VOID_ELEMENTS:
            return

        closing = f"</{t}>"
        self._emit_markup(closing)
        if t == "article":
            self._article_depth = max(0, self._article_depth - 1)
        elif t == "main" and self._main_depth > 0:
            self._main_depth -= 1
            if self._main_depth == 0:
                self._main_blocks.append(
                    ("".join(self._current_main_parts).strip(), self._current_main_visible_len)
                )
                self._current_main_parts = []
                self._current_main_visible_len = 0
        elif t == "body":
            self._body_depth = max(0, self._body_depth - 1)

    def handle_data(self, data: str) -> None:
        if self._is_suppressed():
            return
        collapsed = _WHITESPACE_RE.sub(" ", data)
        if not collapsed:
            return
        escaped = html.escape(collapsed, quote=False)
        visible_chars = len(collapsed.strip())
        self._emit_text(escaped, visible_chars)

    def handle_comment(self, data: str) -> None:
        return None

    def select_snippet(self) -> str | None:
        if self._main_depth > 0 and self._current_main_parts:
            self._main_blocks.append(
                ("".join(self._current_main_parts).strip(), self._current_main_visible_len)
            )
            self._current_main_parts = []
            self._current_main_visible_len = 0

        qualifying_mains = [
            (content, vlen)
            for content, vlen in self._main_blocks
            if vlen >= _MIN_SNIPPET_VISIBLE_CHARS
        ]
        if qualifying_mains:
            best_main = max(qualifying_mains, key=lambda pair: pair[1])[0]
            return best_main
        if self._body_visible_len >= _MIN_SNIPPET_VISIBLE_CHARS:
            return "".join(self._body_parts).strip()
        if self._all_visible_len >= _MIN_SNIPPET_VISIBLE_CHARS:
            return "".join(self._all_parts).strip()
        return None


def extract_llm_dom_snippet(raw_html: str, *, max_bytes: int = 16_384) -> str:
    """Extract a content-focused, chrome-stripped DOM snippet anchored to <main> when rich."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    extractor = _SnippetHtmlExtractor()
    extractor.feed(raw_html)
    extractor.close()
    selected = extractor.select_snippet()
    if selected is None:
        return clean_html_for_llm(raw_html, max_bytes=max_bytes)
    return _truncate_utf8_str(selected, max_bytes)
