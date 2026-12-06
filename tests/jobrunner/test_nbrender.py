"""Notebook rendering: never a script, never an event handler, outputs readable."""

from jobrunner.nbrender import render_notebook


def nb_with(markdown=None, code=None, outputs=None):
    cells = []
    if markdown is not None:
        cells.append({"cell_type": "markdown", "metadata": {}, "source": markdown})
    if code is not None or outputs is not None:
        cells.append({"cell_type": "code", "metadata": {}, "execution_count": 3, "source": code or "",
                      "outputs": outputs or []})
    return {"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": cells}


def html_output(html, plain="<DataFrame>"):
    return {"output_type": "display_data", "metadata": {}, "data": {"text/html": html, "text/plain": plain}}


def test_markdown_script_and_handlers_are_removed():
    cells = render_notebook(nb_with(markdown="hi <script>alert(1)</script> <img src=x onerror=alert(2)>"))
    assert cells[0].kind == "markdown"
    html = str(cells[0].html)
    assert "hi" in html
    assert "<script" not in html and "onerror" not in html and "alert" not in html


def test_markdown_keeps_headings_lists_and_safe_links():
    md = "# Title\n\n- one\n- **two**\n\n[ok](https://example.org) [bad](javascript:alert(1))\n"
    html = str(render_notebook(nb_with(markdown=md))[0].html)
    assert "<h1>Title</h1>" in html and "<li>one</li>" in html and "<strong>two</strong>" in html
    assert 'href="https://example.org"' in html and "javascript:" not in html


def test_html_output_keeps_tables_drops_scripts_and_styles():
    out = render_notebook(nb_with(code="df", outputs=[html_output(
        "<style>.a{}</style><script>x()</script><table class='dataframe' onclick='y()'><tr><td colspan='2'>1</td></tr></table>")]))
    html = str(out[0].outputs[0])
    assert "<table>" in html and 'colspan="2"' in html
    assert "<script" not in html and ".a{}" not in html and "x()" not in html and "onclick" not in html


def test_code_is_escaped():
    cell = render_notebook(nb_with(code=["x = '<b>'\n", "print(x)"]))[0]
    assert cell.kind == "code" and cell.execution_count == 3
    assert "&lt;b&gt;" in str(cell.html) and "<b>" not in str(cell.html)
    assert "print(x)" in str(cell.html)


def test_stream_output_is_escaped_text():
    out = render_notebook(nb_with(code="print()", outputs=[
        {"output_type": "stream", "name": "stdout", "text": ["<i>hi</i>\n", "there"]}]))[0].outputs
    assert "&lt;i&gt;hi&lt;/i&gt;" in str(out[0]) and "there" in str(out[0])


def test_error_output_strips_ansi():
    out = render_notebook(nb_with(code="raise", outputs=[
        {"output_type": "error", "ename": "ValueError", "evalue": "bad <x>",
         "traceback": ["\x1b[31mValueError\x1b[0m: bad <x>"]}]))[0].outputs
    text = str(out[0])
    assert "ValueError" in text and "\x1b" not in text and "[31m" not in text and "&lt;x&gt;" in text


def test_png_output_becomes_an_image():
    out = render_notebook(nb_with(code="plot", outputs=[
        {"output_type": "display_data", "metadata": {}, "data": {"image/png": "iVBORw0KGgo=\n", "text/plain": "<Figure>"}}]))
    assert '<img src="data:image/png;base64,iVBORw0KGgo=" alt="">' in str(out[0].outputs[0])


def test_bad_png_is_dropped():
    out = render_notebook(nb_with(code="plot", outputs=[
        {"output_type": "display_data", "metadata": {}, "data": {"image/png": "not base64!\" onerror=\"x()"}}]))
    assert all("<img" not in str(o) for o in out[0].outputs)


def test_without_outputs():
    out = render_notebook(nb_with(code="df", outputs=[html_output("<table></table>")]), with_outputs=False)
    assert out[0].outputs == []
