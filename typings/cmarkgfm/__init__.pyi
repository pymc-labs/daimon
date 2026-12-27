class Options:
    CMARK_OPT_SOURCEPOS: int
    CMARK_OPT_UNSAFE: int

def github_flavored_markdown_to_html(text: str, options: int = 0) -> str: ...
