"""Render worker Markdown using Slack's structured rich text elements."""

from collections.abc import Iterator
from typing import Any
from urllib.parse import urlsplit

from markdown_it import MarkdownIt
from markdown_it.tree import SyntaxTreeNode

_PARSER = MarkdownIt("commonmark", {"html": False})
# Preserve the existing cutoff for falling back to the plain message body.
_MARKDOWN_LIMIT = 12_000

Element = dict[str, Any]


def markdown_blocks(text: str) -> list[Element] | None:
    if len(text) > _MARKDOWN_LIMIT:
        return None
    source = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    tree = SyntaxTreeNode(_PARSER.parse(text))
    elements = [element for node in tree.children for element in _blocks(node, source)]
    if not elements:
        return None
    return [{"type": "rich_text", "elements": elements}]


def _blocks(node: SyntaxTreeNode, source: list[str]) -> Iterator[Element]:
    match node.type:
        case "paragraph" | "heading":
            style = {"bold": True} if node.type == "heading" else {}
            if paragraph := _paragraph(node, style):
                yield paragraph
            return
        case "fence" | "code_block":
            if node.content:
                yield {"type": "rich_text_preformatted", "elements": [_text(node.content)]}
            return
        case "bullet_list" | "ordered_list":
            if rendered := _render_list(node):
                yield from rendered
                return

    # Keep unsupported blocks readable using their original source.
    if node.map:
        start, end = node.map
        yield _section([_text("\n".join(source[start:end]))])


def _paragraph(node: SyntaxTreeNode, style: dict[str, bool]) -> Element | None:
    if elements := list(_inline(node.children[0], style)):
        return _section(elements)
    return None


def _render_list(node: SyntaxTreeNode, indent: int = 0) -> list[Element] | None:
    ordered = node.type == "ordered_list"
    start = node.attrGet("start")
    offset = int(start) - 1 if start is not None else 0
    elements: list[Element] = []
    current: Element | None = None

    for index, item in enumerate(node.children):
        if not item.children or item.children[0].type != "paragraph":
            return None
        paragraph, *nested_lists = item.children
        if not (section := _paragraph(paragraph, {})):
            return None
        if current is None:
            current = {
                "type": "rich_text_list",
                "style": "ordered" if ordered else "bullet",
                "elements": [],
            }
            if indent:
                current["indent"] = indent
            if ordered and offset + index:
                current["offset"] = offset + index
            elements.append(current)
        current["elements"].append(section)

        for nested in nested_lists:
            if nested.type not in {"bullet_list", "ordered_list"}:
                return None
            if not (rendered := _render_list(nested, indent + 1)):
                return None
            elements.extend(rendered)
            current = None

    return elements


def _inline(node: SyntaxTreeNode, style: dict[str, bool]) -> Iterator[Element]:
    match node.type:
        case "text":
            if node.content:
                yield _text(node.content, style)
        case "softbreak" | "hardbreak":
            yield _text("\n", style)
        case "code_inline":
            yield _text(node.content, style | {"code": True})
        case "strong" | "em":
            key = "bold" if node.type == "strong" else "italic"
            for child in node.children:
                yield from _inline(child, style | {key: True})
        case "link":
            label = list(_inline_children(node, style))
            url = str(node.attrGet("href") or "")
            if _is_web_url(url):
                element: Element = {"type": "link", "url": url, "text": "".join(part["text"] for part in label) or url}
                if style:
                    element["style"] = style
                yield element
            else:
                yield from label
                if url and url != "".join(part["text"] for part in label):
                    yield _text(f" ({url})", style)
        case "image":
            yield _text(node.content or "[image]", style)
        case _:
            yield from _inline_children(node, style)


def _inline_children(node: SyntaxTreeNode, style: dict[str, bool]) -> Iterator[Element]:
    for child in node.children:
        yield from _inline(child, style)


def _is_web_url(url: str) -> bool:
    try:
        parts = urlsplit(url)
        return parts.scheme in {"http", "https"} and bool(parts.hostname)
    except ValueError:
        return False


def _section(elements: list[Element]) -> Element:
    return {"type": "rich_text_section", "elements": elements}


def _text(text: str, style: dict[str, bool] | None = None) -> Element:
    # Slack interprets mentions only through dedicated rich text element types.
    element: Element = {"type": "text", "text": text}
    if style:
        element["style"] = style
    return element
