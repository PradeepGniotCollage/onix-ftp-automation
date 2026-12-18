"""SQL script parsing utilities shared by database initialization and test suites."""

from __future__ import annotations


def split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into statements, respecting quotes and comments.

    Handles single quotes, double quotes, backticks, escaped characters (\\ and doubled
    quotes), inline `--` / `#` comments, and `/* ... */` block comments.
    """
    statements: list[str] = []
    buf: list[str] = []
    n = len(sql_text)
    i = 0
    in_quote: str | None = None
    in_line_comment = False
    in_block_comment = False

    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""

        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                buf.append(ch)
            i += 1
            continue

        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                i += 2
            else:
                i += 1
            continue

        if in_quote is not None:
            buf.append(ch)
            if ch == "\\" and i + 1 < n:
                buf.append(nxt)
                i += 2
                continue
            if ch == in_quote:
                if nxt == in_quote:
                    buf.append(nxt)
                    i += 2
                    continue
                in_quote = None
            i += 1
            continue

        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue
        if ch == "#":
            in_line_comment = True
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            i += 2
            continue
        if ch in {"'", '"', "`"}:
            in_quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf.clear()
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements
