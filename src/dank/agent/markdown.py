"""Render briefing and chat Markdown for the reader using DANK's parser."""

from markdown_it import MarkdownIt

# Raw source HTML stays text. The reader also sanitizes rendered markup.
MARKDOWN = MarkdownIt("commonmark", {"html": False}).enable("table")


def rendered(markdown: str) -> str:
    return MARKDOWN.render(markdown)
