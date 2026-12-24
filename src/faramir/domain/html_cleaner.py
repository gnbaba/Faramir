from __future__ import annotations

import html
import json
import re
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Any

_WHITESPACE_RE = re.compile(r"\s+")
_SKIP_TAGS = frozenset({"script", "style", "noscript", "svg", "iframe", "canvas", "template"})
_CHROME_STRIP_TAGS = frozenset({"head", "nav", "footer", "aside"})
_PROMPT_DELIMITER_TAGS = frozenset(
    {
        "untrusted_dom_snippet",
        "untrusted_anchor_samples",
        "untrusted_extracted_preview",
        "site_playbook",
        "system",
        "developer",
        "assistant",
        "instructions",
    }
)
_PAGINATION_KEYWORDS = ("pagin", "pager", "next", "load-more", "show-more")
_MAX_EMBEDDED_STATE_COMMENT_BYTES = 400
_MAX_JSON_SKELETON_STR_CHARS = 160
_INITIAL_STATE_RE = re.compile(
    r"(?:window\.)?(__INITIAL_STATE__|__NUXT__|__PRELOADED_STATE__)\s*=",
    re.IGNORECASE,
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


@dataclass
class _DomNode:
    tag: str | None  # None for text nodes
    attrs: tuple[tuple[str, str | None], ...] = ()
    text: str = ""
    children: list[_DomNode] = field(default_factory=list)


def _attr_map(attrs: tuple[tuple[str, str | None], ...]) -> dict[str, str]:
    out: dict[str, str] = {}
    for name, val in attrs:
        if val is not None:
            out[name.lower()] = val
    return out


def _primary_class_signature(attrs: tuple[tuple[str, str | None], ...]) -> str:
    for name, val in attrs:
        if name.lower() == "class" and val:
            tokens = [tok for tok in val.split() if tok]
            if tokens:
                return tokens[0]
            return ""
    return ""


def _is_direct_pagination_node(node: _DomNode) -> bool:
    if node.tag is None:
        return False
    attrs = _attr_map(node.attrs)
    rel_val = attrs.get("rel", "").lower()
    if "next" in rel_val.split():
        return True
    if node.tag == "nav" and "pag" in attrs.get("aria-label", "").lower():
        return True
    id_and_class = f"{attrs.get('id', '')} {attrs.get('class', '')}".lower()
    return any(kw in id_and_class for kw in _PAGINATION_KEYWORDS)


def _contains_pagination_descendant(node: _DomNode) -> bool:
    if _is_direct_pagination_node(node):
        return True
    return any(_contains_pagination_descendant(child) for child in node.children)


def _extract_embedded_state_summary(
    attrs: list[tuple[str, str | None]],
    body: str,
) -> str | None:
    attr_dict = {name.lower(): (val or "").strip() for name, val in attrs}
    script_type = attr_dict.get("type", "").lower()
    script_id = attr_dict.get("id", "")

    if script_type == "application/ld+json":
        try:
            parsed = json.loads(body)
        except ValueError:
            return 'script[type="application/ld+json"]'
        if isinstance(parsed, dict):
            ld_type = parsed.get("@type")
            keys = list(parsed.keys())[:8]
            type_note = f" @type={ld_type}" if isinstance(ld_type, str) else ""
            return f"ld+json{type_note} keys={','.join(str(k) for k in keys)}"
        if isinstance(parsed, list):
            return f"ld+json list(len={len(parsed)})"
        return 'script[type="application/ld+json"]'

    if script_id == "__NEXT_DATA__":
        try:
            parsed = json.loads(body)
        except ValueError:
            return "script#__NEXT_DATA__"
        if isinstance(parsed, dict):
            top_keys = [str(k) for k in list(parsed.keys())[:6]]
            page_props = (
                parsed.get("props", {}).get("pageProps")
                if isinstance(parsed.get("props"), dict)
                else None
            )
            if isinstance(page_props, dict) and page_props:
                pp_keys = [str(k) for k in list(page_props.keys())[:8]]
                return (
                    f"#__NEXT_DATA__ keys={','.join(top_keys)} "
                    f"props.pageProps={','.join(pp_keys)}"
                )
            return f"#__NEXT_DATA__ keys={','.join(top_keys)}"
        return "script#__NEXT_DATA__"

    match = _INITIAL_STATE_RE.search(body)
    if match is not None:
        var_name = match.group(1)
        rest = body[match.end() :].lstrip()
        keys_note = ""
        if rest.startswith("{"):
            decoder = json.JSONDecoder()
            try:
                parsed_obj, _ = decoder.raw_decode(rest)
            except ValueError:
                parsed_obj = None
            if isinstance(parsed_obj, dict):
                keys = [str(k) for k in list(parsed_obj.keys())[:8]]
                keys_note = f" keys={','.join(keys)}"
        return f"window.{var_name}{keys_note}"

    return None


class _DomSkeletonBuilder(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._root = _DomNode(tag="__root__")
        self._stack: list[_DomNode] = [self._root]
        self._skip_depth = 0
        self._in_script = False
        self._script_attrs: list[tuple[str, str | None]] = []
        self._script_chunks: list[str] = []
        self.embedded_summaries: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t == "script":
            self._skip_depth += 1
            if not self._in_script:
                self._in_script = True
                self._script_attrs = list(attrs)
                self._script_chunks = []
            return
        if t in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        node = _DomNode(tag=t, attrs=tuple(attrs))
        self._stack[-1].children.append(node)
        if t not in _VOID_ELEMENTS:
            self._stack.append(node)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS or self._skip_depth > 0 or t in _PROMPT_DELIMITER_TAGS:
            return
        self._stack[-1].children.append(_DomNode(tag=t, attrs=tuple(attrs)))

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "script":
            self._skip_depth = max(0, self._skip_depth - 1)
            if self._in_script:
                summary = _extract_embedded_state_summary(
                    self._script_attrs,
                    "".join(self._script_chunks),
                )
                if summary is not None and summary not in self.embedded_summaries:
                    self.embedded_summaries.append(summary)
                self._in_script = False
                self._script_attrs = []
                self._script_chunks = []
            return
        if t in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0 or t in _VOID_ELEMENTS or t in _PROMPT_DELIMITER_TAGS:
            return
        for idx in range(len(self._stack) - 1, 0, -1):
            if self._stack[idx].tag == t:
                del self._stack[idx:]
                break

    def handle_data(self, data: str) -> None:
        if self._in_script:
            if sum(len(chunk) for chunk in self._script_chunks) < 65_536:
                self._script_chunks.append(data)
            return
        if self._skip_depth > 0:
            return
        collapsed = _WHITESPACE_RE.sub(" ", data)
        if not collapsed:
            return
        parent = self._stack[-1]
        if collapsed == " " and (not parent.children or parent.children[-1].tag is None):
            return
        parent.children.append(_DomNode(tag=None, text=html.escape(collapsed, quote=False)))

    def handle_comment(self, data: str) -> None:
        return None

    def root(self) -> _DomNode:
        return self._root


def _render_dom_node(node: _DomNode, *, keep_siblings: int = 2) -> str:
    if node.tag is None:
        return node.text
    if node.tag == "__comment__":
        return node.text

    inner_parts = _render_collapsed_children(node.children, keep_siblings=keep_siblings)
    inner = "".join(inner_parts)
    if node.tag == "__root__":
        return inner.strip()

    attr_str = _format_kept_attrs(list(node.attrs))
    if node.tag in _VOID_ELEMENTS:
        return f"<{node.tag}{attr_str}>"
    return f"<{node.tag}{attr_str}>{inner}</{node.tag}>"


def _render_collapsed_children(children: list[_DomNode], *, keep_siblings: int = 2) -> list[str]:
    out: list[str] = []
    idx = 0
    total = len(children)
    while idx < total:
        child = children[idx]
        if child.tag is None or child.tag in _VOID_ELEMENTS or _is_direct_pagination_node(child):
            out.append(_render_dom_node(child, keep_siblings=keep_siblings))
            idx += 1
            continue

        sig = (child.tag, _primary_class_signature(child.attrs))
        run_elements: list[_DomNode] = [child]
        scan = idx + 1
        while scan < total:
            nxt = children[scan]
            if nxt.tag is None and not nxt.text.strip():
                scan += 1
                continue
            if (
                nxt.tag is not None
                and not _is_direct_pagination_node(nxt)
                and (nxt.tag, _primary_class_signature(nxt.attrs)) == sig
            ):
                run_elements.append(nxt)
                scan += 1
                continue
            break

        if len(run_elements) > 3:
            for kept in run_elements[:keep_siblings]:
                out.append(_render_dom_node(kept, keep_siblings=keep_siblings))
            collapsed_count = len(run_elements) - keep_siblings
            out.append(
                f"<!-- ... {collapsed_count} similar <{child.tag}> siblings collapsed ... -->"
            )
            idx = scan
        else:
            out.append(_render_dom_node(child, keep_siblings=keep_siblings))
            idx += 1
    return out


def _collect_pagination_nodes(node: _DomNode, out: list[_DomNode]) -> None:
    for child in node.children:
        if child.tag is None:
            continue
        if _is_direct_pagination_node(child):
            out.append(child)
            continue
        _collect_pagination_nodes(child, out)


def _format_embedded_state_comment(summaries: list[str]) -> str:
    if not summaries:
        return ""
    joined = "; ".join(summaries).replace("--", "- -").replace("<", "&lt;").replace(">", "&gt;")
    prefix = "<!-- embedded_state: "
    suffix = " -->"
    inner_budget = max(0, _MAX_EMBEDDED_STATE_COMMENT_BYTES - len(prefix) - len(suffix))
    bounded = _truncate_utf8_str(joined, inner_budget)
    return f"{prefix}{bounded}{suffix}\n"


def build_llm_dom_skeleton(raw_html: str, *, max_bytes: int = 16_384) -> str:
    """Build a sibling-collapsed DOM skeleton preserving embedded-state hints and pagination."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    if not raw_html or max_bytes == 0:
        return ""

    builder = _DomSkeletonBuilder()
    builder.feed(raw_html)
    builder.close()
    root = builder.root()

    embedded_comment = _format_embedded_state_comment(builder.embedded_summaries)
    body_rendered = _render_dom_node(root, keep_siblings=2)
    full = f"{embedded_comment}{body_rendered}".strip()
    if len(full.encode("utf-8")) <= max_bytes:
        return full

    pagination_nodes: list[_DomNode] = []
    _collect_pagination_nodes(root, pagination_nodes)
    pagination_tail = ""
    if pagination_nodes:
        raw_pag = "".join(_render_dom_node(node, keep_siblings=2) for node in pagination_nodes[:3])
        if raw_pag:
            pag_budget = min(2_048, max(0, max_bytes // 4))
            bounded_pag = _truncate_utf8_str(raw_pag, pag_budget)
            if bounded_pag:
                pagination_tail = f"\n<!-- pagination_tail -->\n{bounded_pag}"

    prefix_bytes = len(embedded_comment.encode("utf-8"))
    tail_bytes = len(pagination_tail.encode("utf-8"))
    body_budget = max(0, max_bytes - prefix_bytes - tail_bytes)
    if body_budget == 0:
        return _truncate_utf8_str(full, max_bytes)

    truncated_body = _truncate_utf8_str(body_rendered, body_budget)
    if pagination_tail and pagination_nodes:
        first_pag_rendered = _render_dom_node(pagination_nodes[0], keep_siblings=2)
        if first_pag_rendered and first_pag_rendered in truncated_body:
            return _truncate_utf8_str(f"{embedded_comment}{truncated_body}", max_bytes)

    combined = f"{embedded_comment}{truncated_body}{pagination_tail}"
    return _truncate_utf8_str(combined, max_bytes)


def _prune_json_value(value: Any, *, max_str_chars: int) -> Any:
    if isinstance(value, str):
        if len(value) > max_str_chars:
            if max_str_chars <= 3:
                return value[:max_str_chars]
            return f"{value[: max_str_chars - 3]}..."
        return value
    if isinstance(value, list):
        if len(value) > 3:
            kept = [_prune_json_value(item, max_str_chars=max_str_chars) for item in value[:2]]
            kept.append({"__collapsed_items__": len(value) - 2})
            return kept
        return [_prune_json_value(item, max_str_chars=max_str_chars) for item in value]
    if isinstance(value, dict):
        return {
            str(key): _prune_json_value(val, max_str_chars=max_str_chars)
            for key, val in value.items()
        }
    return value


def build_llm_json_skeleton(raw_json: str, *, max_bytes: int = 16_384) -> str:
    """Build a compact JSON schema skeleton collapsing >3-item lists while keeping all keys."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    if not raw_json or max_bytes == 0:
        return ""
    try:
        parsed: Any = json.loads(raw_json)
    except (ValueError, TypeError):
        return _truncate_utf8_str(raw_json, max_bytes)

    for str_cap in (_MAX_JSON_SKELETON_STR_CHARS, 80, 40):
        pruned = _prune_json_value(parsed, max_str_chars=str_cap)
        rendered = json.dumps(pruned, ensure_ascii=False, separators=(",", ":"))
        if len(rendered.encode("utf-8")) <= max_bytes:
            return rendered
    return _truncate_utf8_str(rendered, max_bytes)
