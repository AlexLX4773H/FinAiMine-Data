"""
Notebooks as HTML for the app's pages (job notebooks and executed notebook runs). No script ever runs:
markdown and HTML outputs are cleaned with bleach, code and text are escaped, images must be plain base64.
"""

import re
from dataclasses import dataclass, field
from typing import Any, List, Mapping, Optional

import bleach
import mistune
from markupsafe import Markup, escape

MD_TAGS = ["p", "h1", "h2", "h3", "h4", "h5", "h6", "ul", "ol", "li", "code", "pre", "em", "strong", "a",
           "blockquote", "table", "thead", "tbody", "tr", "th", "td", "hr", "br"]
HTML_TAGS = ["table", "thead", "tbody", "tfoot", "tr", "th", "td", "caption", "div", "span", "b", "i"]
_CELL_ATTRS = ["colspan", "rowspan"]
_HTML_ATTRS = {"th": _CELL_ATTRS, "td": _CELL_ATTRS}

_SCRIPT_STYLE = re.compile(r"<(script|style)\b[^>]*>.*?</\1\s*>", re.S | re.I)
_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_BASE64 = re.compile(r"^[A-Za-z0-9+/=\s]+$")


@dataclass
class RenderedCell:
    kind: str  # "markdown", "code" or "raw"
    html: Markup
    outputs: List[Markup] = field(default_factory=list)
    execution_count: Optional[int] = None


def _text(value: Any) -> str:
    """nbformat stores text as a string or a list of lines."""
    if isinstance(value, list):
        return "".join(str(v) for v in value)
    return "" if value is None else str(value)


def strip_ansi(text: str) -> str:
    return _ANSI.sub("", text)


def markdown_html(source: str) -> Markup:
    html = mistune.html(_SCRIPT_STYLE.sub("", source))
    return Markup(bleach.clean(html, tags=MD_TAGS, attributes={"a": ["href", "title"]},
                               protocols=["http", "https", "mailto"], strip=True))


def output_html(html: str) -> Markup:
    return Markup(bleach.clean(_SCRIPT_STYLE.sub("", html), tags=HTML_TAGS, attributes=_HTML_ATTRS, strip=True))


def _pre(text: str, css: str) -> Markup:
    return Markup('<pre class="{}">{}</pre>').format(css, strip_ansi(text))


def _render_output(output: Mapping[str, Any]) -> Optional[Markup]:
    kind = output.get("output_type")
    if kind == "stream":
        css = "nb-out nb-err" if output.get("name") == "stderr" else "nb-out"
        return _pre(_text(output.get("text")), css)
    if kind == "error":
        lines = output.get("traceback") or [f"{output.get('ename', 'Error')}: {output.get('evalue', '')}"]
        return _pre("\n".join(_text(line) for line in lines), "nb-out nb-err")
    if kind in ("execute_result", "display_data"):
        data = output.get("data") or {}
        png = _text(data.get("image/png")).strip()
        if png and _BASE64.match(png):
            return Markup('<img src="data:image/png;base64,{}" alt="">').format(re.sub(r"\s", "", png))
        if "text/html" in data:
            return Markup('<div class="nb-html">{}</div>').format(output_html(_text(data["text/html"])))
        if "text/plain" in data:
            return _pre(_text(data["text/plain"]), "nb-out")
    return None


def render_notebook(nb: Mapping[str, Any], with_outputs: bool = True) -> List[RenderedCell]:
    cells: List[RenderedCell] = []
    for cell in nb.get("cells") or []:
        kind = cell.get("cell_type")
        source = _text(cell.get("source"))
        if kind == "markdown":
            cells.append(RenderedCell("markdown", markdown_html(source)))
        elif kind == "code":
            outputs = []
            if with_outputs:
                outputs = [html for html in map(_render_output, cell.get("outputs") or []) if html is not None]
            cells.append(RenderedCell("code", Markup('<pre class="nb-code"><code>{}</code></pre>').format(source),
                                      outputs, cell.get("execution_count")))
        else:
            cells.append(RenderedCell("raw", _pre(source, "nb-raw")))
    return cells
