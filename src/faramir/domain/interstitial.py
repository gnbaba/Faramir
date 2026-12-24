from __future__ import annotations

import re
from enum import StrEnum
from html.parser import HTMLParser

from pydantic import BaseModel, ConfigDict, Field

_MAX_SCAN_CHARS = 262_144
_WHITESPACE_RE = re.compile(r"\s+")
_IGNORED_VISIBLE_TAGS = frozenset({"head", "script", "style", "noscript", "svg"})
_RICH_BLOCK_TAGS = frozenset({"p", "article", "li", "tr"})
_HEADING_TAGS = frozenset({"h1", "h2", "h3"})
_NON_HTML_CONTENT_TOKENS = (
    "json",
    "xml",
    "rss",
    "atom",
    "plain",
    "javascript",
    "css",
    "octet-stream",
    "pdf",
)
_MIN_RICH_BLOCK_CHARS = 30
_CHALLENGE_MAX_VISIBLE_CHARS = 1_800
_CHALLENGE_MAX_RICH_BLOCKS = 4
_WALL_MAX_VISIBLE_CHARS = 1_500
_WALL_MAX_RICH_BLOCKS = 4
_SHORT_PHRASE_MAX_VISIBLE_CHARS = 1_200
_INTERSTITIAL_PREFIX = "interstitial_block:"

_LOGIN_TITLE_HINTS = (
    "sign in",
    "log in",
    "login",
    "sign-in",
    "authenticate",
    "member login",
    "account login",
)
_LOGIN_REQUIRED_PHRASES = (
    "sign in to continue",
    "log in to continue",
    "login required",
    "please sign in",
    "please log in",
)
_CONSENT_HINTS = (
    "before you continue",
    "cookie consent",
    "accept cookies",
    "privacy choices",
    "we value your privacy",
    "manage your privacy",
    "your privacy choices",
    "consent to cookies",
)
_CONSENT_ACTION_HINTS = ("accept", "consent", "agree", "cookies", "reject all")
_CONSENT_HOSTS = ("consent.google.", "consent.yahoo.", "consent.youtube.")


class InterstitialKind(StrEnum):
    """Classification of HTTP 200 soft-block / interstitial pages."""

    CLOUDFLARE_CHALLENGE = "cloudflare_challenge"
    CAPTCHA_WALL = "captcha_wall"
    BOT_PROTECTION = "bot_protection"
    LOGIN_WALL = "login_wall"
    CONSENT_WALL = "consent_wall"


class InterstitialDetection(BaseModel):
    """Deterministic classification result for an interstitial block page."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: InterstitialKind
    evidence: str = Field(min_length=1)
    summary: str = Field(min_length=1)


def format_interstitial_violation(detection: InterstitialDetection) -> str:
    """Format a stable machine-readable violation tag for quarantine and healing."""
    return f"{_INTERSTITIAL_PREFIX}{detection.kind.value}:{detection.evidence}"


def is_interstitial_violation(violation: str) -> bool:
    """Return True if a violation string represents an interstitial soft-block tag."""
    return violation.startswith(_INTERSTITIAL_PREFIX)


def _is_non_html_payload(body_str: str, content_type: str | None) -> bool:
    if content_type:
        media_type = content_type.split(";", 1)[0].strip().lower()
        if (
            media_type
            and "html" not in media_type
            and (
                media_type.startswith("image/")
                or any(token in media_type for token in _NON_HTML_CONTENT_TOKENS)
            )
        ):
            return True
    stripped = body_str.lstrip("\ufeff \t\r\n")
    if not stripped:
        return True
    prefix_lower = stripped[:16].lower()
    return stripped[0] in {"{", "["} or prefix_lower.startswith("<?xml")


class _InterstitialHtmlInspector(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._ignore_depth = 0
        self._in_title = 0
        self._in_script = 0
        self._heading_depth = 0
        self._block_stack: list[tuple[str, list[str]]] = []

        self.title_chunks: list[str] = []
        self.heading_chunks: list[str] = []
        self.visible_chunks: list[str] = []
        self.script_srcs: list[str] = []
        self.inline_scripts: list[str] = []
        self.form_actions: list[str] = []
        self.dom_tokens: set[str] = set()
        self.has_password_input = False
        self.has_form = False
        self.rich_block_count = 0

    def _record_attrs(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map: dict[str, str] = {}
        for name, value in attrs:
            key = name.lower()
            val = (value or "").strip()
            attr_map[key] = val
            if key in {"id", "name", "data-testid"} and val:
                self.dom_tokens.add(val.lower())
            elif key == "class" and val:
                for cls_token in val.lower().split():
                    self.dom_tokens.add(cls_token)

        if tag in {"script", "iframe"}:
            src = attr_map.get("src", "").lower()
            if src:
                self.script_srcs.append(src)
        elif tag == "form":
            self.has_form = True
            action = attr_map.get("action", "").lower()
            if action:
                self.form_actions.append(action)
        elif tag == "input" and attr_map.get("type", "").lower() == "password":
            self.has_password_input = True

    def _pop_block(self, chunks: list[str]) -> None:
        collapsed = _WHITESPACE_RE.sub(" ", "".join(chunks)).strip()
        if len(collapsed) >= _MIN_RICH_BLOCK_CHARS:
            self.rich_block_count += 1

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        self._record_attrs(t, attrs)
        if t == "title":
            self._in_title += 1
        elif t == "script":
            self._in_script += 1
        elif t in _HEADING_TAGS and self._ignore_depth == 0:
            self._heading_depth += 1

        if t in _IGNORED_VISIBLE_TAGS:
            self._ignore_depth += 1
            return
        if self._ignore_depth == 0 and t in _RICH_BLOCK_TAGS:
            self._block_stack.append((t, []))

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self._record_attrs(tag.lower(), attrs)

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "title":
            self._in_title = max(0, self._in_title - 1)
        elif t == "script":
            self._in_script = max(0, self._in_script - 1)
        elif t in _HEADING_TAGS:
            self._heading_depth = max(0, self._heading_depth - 1)

        if t in _IGNORED_VISIBLE_TAGS:
            self._ignore_depth = max(0, self._ignore_depth - 1)
            return
        if self._ignore_depth == 0 and t in _RICH_BLOCK_TAGS:
            for idx in range(len(self._block_stack) - 1, -1, -1):
                if self._block_stack[idx][0] == t:
                    while len(self._block_stack) > idx:
                        _, chunks = self._block_stack.pop()
                        self._pop_block(chunks)
                    break

    def handle_data(self, data: str) -> None:
        if self._in_title > 0:
            self.title_chunks.append(data)
        if self._in_script > 0:
            self.inline_scripts.append(data.lower())
        if self._ignore_depth == 0:
            self.visible_chunks.append(data)
            if self._heading_depth > 0:
                self.heading_chunks.append(data)
            for _, chunks in self._block_stack:
                chunks.append(data)

    def finalize(self) -> tuple[str, str, str]:
        while self._block_stack:
            _, chunks = self._block_stack.pop()
            self._pop_block(chunks)
        title = _WHITESPACE_RE.sub(" ", "".join(self.title_chunks)).strip().lower()
        headings = _WHITESPACE_RE.sub(" ", "".join(self.heading_chunks)).strip().lower()
        visible = _WHITESPACE_RE.sub(" ", "".join(self.visible_chunks)).strip().lower()
        return title, headings, visible


def _check_cloudflare(
    inspector: _InterstitialHtmlInspector,
    *,
    title: str,
    raw_lower: str,
) -> InterstitialDetection | None:
    all_srcs = " ".join(inspector.script_srcs)
    all_inline = " ".join(inspector.inline_scripts)
    all_actions = " ".join(inspector.form_actions)
    tokens = inspector.dom_tokens

    if "/cdn-cgi/challenge-platform" in all_srcs or "/cdn-cgi/challenge-platform" in all_inline:
        return InterstitialDetection(
            kind=InterstitialKind.CLOUDFLARE_CHALLENGE,
            evidence="cdn_cgi_challenge_platform",
            summary="Cloudflare challenge platform script detected",
        )
    if (
        "cf-browser-verification" in tokens
        or "cf-browser-verification" in all_inline
        or "/cdn-cgi/l/chk_jschl" in all_actions
    ):
        return InterstitialDetection(
            kind=InterstitialKind.CLOUDFLARE_CHALLENGE,
            evidence="cf_browser_verification",
            summary="Cloudflare browser verification interstitial detected",
        )
    if (
        "cf-turnstile" in tokens
        or "challenges.cloudflare.com/turnstile" in all_srcs
        or "challenges.cloudflare.com/turnstile" in all_inline
    ):
        return InterstitialDetection(
            kind=InterstitialKind.CLOUDFLARE_CHALLENGE,
            evidence="cf_turnstile",
            summary="Cloudflare Turnstile verification widget detected",
        )
    if "just a moment" in title and (
        "cloudflare" in raw_lower
        or "cf-ray" in raw_lower
        or "__cf_chl" in raw_lower
        or "cf_chl_" in raw_lower
    ):
        return InterstitialDetection(
            kind=InterstitialKind.CLOUDFLARE_CHALLENGE,
            evidence="cf_just_a_moment",
            summary="Cloudflare 'Just a moment...' challenge page detected",
        )
    return None


def _check_captcha(inspector: _InterstitialHtmlInspector) -> InterstitialDetection | None:
    all_srcs = " ".join(inspector.script_srcs)
    all_inline = " ".join(inspector.inline_scripts)
    tokens = inspector.dom_tokens

    if "g-recaptcha" in tokens or "recaptcha/api.js" in all_srcs:
        return InterstitialDetection(
            kind=InterstitialKind.CAPTCHA_WALL,
            evidence="recaptcha",
            summary="Google reCAPTCHA verification wall detected",
        )
    if "h-captcha" in tokens or "js.hcaptcha.com" in all_srcs:
        return InterstitialDetection(
            kind=InterstitialKind.CAPTCHA_WALL,
            evidence="hcaptcha",
            summary="hCaptcha verification wall detected",
        )
    if "geo.captcha-delivery.com" in all_srcs or "geo.captcha-delivery.com" in all_inline:
        return InterstitialDetection(
            kind=InterstitialKind.CAPTCHA_WALL,
            evidence="datadome_captcha",
            summary="DataDome CAPTCHA delivery wall detected",
        )
    if "_pxcaptcha" in tokens or "_pxcaptcha" in all_inline or "px-captcha" in tokens:
        return InterstitialDetection(
            kind=InterstitialKind.CAPTCHA_WALL,
            evidence="perimeterx_captcha",
            summary="PerimeterX CAPTCHA challenge detected",
        )
    return None


def _check_bot_protection(
    inspector: _InterstitialHtmlInspector,
    *,
    title: str,
    headings: str,
    visible: str,
) -> InterstitialDetection | None:
    all_srcs = " ".join(inspector.script_srcs)
    all_inline = " ".join(inspector.inline_scripts)

    if "datadome" in all_srcs or "_incapsula_resource" in all_srcs:
        return InterstitialDetection(
            kind=InterstitialKind.BOT_PROTECTION,
            evidence="bot_waf_script",
            summary="Automated bot-protection challenge script detected",
        )
    if "perimeterx" in all_inline or "_pxappid" in all_inline:
        return InterstitialDetection(
            kind=InterstitialKind.BOT_PROTECTION,
            evidence="perimeterx",
            summary="PerimeterX bot-protection interstitial detected",
        )

    title_or_heading = f"{title} {headings}".strip()
    is_short_page = (
        len(visible) < _SHORT_PHRASE_MAX_VISIBLE_CHARS
        and inspector.rich_block_count < _CHALLENGE_MAX_RICH_BLOCKS
    )
    phrase_targets = (
        ("verify you are human", "verify_human", "Human verification challenge page detected"),
        ("checking your browser", "checking_browser", "Browser check interstitial detected"),
        ("access denied", "access_denied", "Access Denied bot-protection page detected"),
    )
    for phrase, evidence, summary in phrase_targets:
        if phrase in title_or_heading or (is_short_page and phrase in visible):
            return InterstitialDetection(
                kind=InterstitialKind.BOT_PROTECTION,
                evidence=evidence,
                summary=summary,
            )
    if "attention required" in title:
        return InterstitialDetection(
            kind=InterstitialKind.BOT_PROTECTION,
            evidence="attention_required",
            summary="Security 'Attention Required' interstitial detected",
        )
    return None


def _check_login_and_consent(
    inspector: _InterstitialHtmlInspector,
    *,
    title: str,
    headings: str,
    visible: str,
    url: str | None,
) -> InterstitialDetection | None:
    if (
        len(visible) >= _WALL_MAX_VISIBLE_CHARS
        or inspector.rich_block_count >= _WALL_MAX_RICH_BLOCKS
    ):
        return None

    title_or_heading = f"{title} {headings}".strip()
    all_actions = " ".join(inspector.form_actions)
    url_lower = (url or "").lower()

    if inspector.has_password_input and (
        any(hint in title_or_heading for hint in _LOGIN_TITLE_HINTS)
        or any(tok in all_actions for tok in ("login", "signin", "sign-in", "auth"))
        or len(visible) < 600
    ):
        return InterstitialDetection(
            kind=InterstitialKind.LOGIN_WALL,
            evidence="password_login_wall",
            summary="Authentication login wall detected",
        )
    if any(phrase in title_or_heading for phrase in _LOGIN_REQUIRED_PHRASES):
        return InterstitialDetection(
            kind=InterstitialKind.LOGIN_WALL,
            evidence="login_required",
            summary="Login-required gate detected",
        )

    has_consent_host = any(
        host in url_lower or host in all_actions for host in _CONSENT_HOSTS
    )
    has_consent_heading = any(hint in title_or_heading for hint in _CONSENT_HINTS)
    has_consent_action = any(hint in visible for hint in _CONSENT_ACTION_HINTS)
    if has_consent_host or (
        has_consent_heading and (inspector.has_form or has_consent_action)
    ):
        return InterstitialDetection(
            kind=InterstitialKind.CONSENT_WALL,
            evidence="cookie_consent_wall",
            summary="Cookie or privacy consent interstitial detected",
        )
    return None


def classify_interstitial(
    body: bytes | str,
    *,
    content_type: str | None = None,
    url: str | None = None,
) -> InterstitialDetection | None:
    """Classify an HTTP 200 HTML response as a soft-block interstitial, or return None."""
    body_str = body.decode("utf-8", errors="ignore") if isinstance(body, bytes) else body
    if _is_non_html_payload(body_str, content_type):
        return None

    bounded = body_str[:_MAX_SCAN_CHARS]
    inspector = _InterstitialHtmlInspector()
    inspector.feed(bounded)
    inspector.close()
    title, headings, visible = inspector.finalize()

    lacks_rich_content = (
        len(visible) < _CHALLENGE_MAX_VISIBLE_CHARS
        and inspector.rich_block_count < _CHALLENGE_MAX_RICH_BLOCKS
    ) or (inspector.rich_block_count < 2 and len(visible) < 4_000)

    if lacks_rich_content:
        raw_lower = bounded.lower()
        for detector in (
            _check_cloudflare(inspector, title=title, raw_lower=raw_lower),
            _check_captcha(inspector),
            _check_bot_protection(inspector, title=title, headings=headings, visible=visible),
        ):
            if detector is not None:
                return detector

    return _check_login_and_consent(
        inspector, title=title, headings=headings, visible=visible, url=url
    )
