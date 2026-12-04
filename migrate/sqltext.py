"""Operations on SQL text that work from the tokens, without parsing it:
the shape of a statement, redacting its literals, renaming tables in place.

Working from tokens rather than a parse tree keeps the statement exactly as
it was written apart from what is changed, and works for statements that
sqlglot cannot parse. Comments are not tokens, so they drop out of shapes
and redacted text.
"""

from __future__ import annotations

import hashlib
import re

import sqlglot
from sqlglot.tokens import Token, TokenType

# Tokens whose text is a value written in the statement.
LITERALS = {
    getattr(TokenType, name)
    for name in (
        "STRING", "NUMBER", "NATIONAL_STRING", "RAW_STRING", "NATIONAL_RAW_STRING", "HEREDOC_STRING",
        "HEX_STRING", "BIT_STRING", "BYTE_STRING", "UNICODE_STRING",
    )
    if hasattr(TokenType, name)
}
NAMES = {TokenType.VAR, TokenType.IDENTIFIER}
# Words after which a name is a table's.
TABLE_WORDS = {"INTO", "TABLE", "FROM", "JOIN", "UPDATE", "USING"}
_WORD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_CLAUSE_END_FROM = {
    "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "QUALIFY", "WINDOW",
    "UNION", "INTERSECT", "EXCEPT", "MINUS", "SET", "VALUES", "SELECT", "RETURNING",
    "FOR", "INTO", "WHEN", "THEN", "ELSE", "END", "PREWHERE", "SETTINGS",
    "CLUSTER", "DISTRIBUTE", "SORT", "CONNECT", "START",
}
_NON_ALIAS_WORDS = _CLAUSE_END_FROM | {
    "AS", "ON", "USING", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER",
    "NATURAL", "SEMI", "ANTI", "ASOF", "STRAIGHT_JOIN", "LATERAL", "GLOBAL",
    "PIVOT", "UNPIVOT", "SAMPLE", "TABLESAMPLE", "AT", "BEFORE", "CHANGES",
    "MATCH_RECOGNIZE", "WITH", "OVER", "FILTER", "WITHIN", "AND", "OR", "NOT",
    "IS", "IN", "LIKE", "ILIKE", "RLIKE", "BETWEEN", "CASE", "FROM", "BY",
    "UPDATE", "DELETE", "INSERT", "MERGE", "CREATE", "DROP", "ALTER", "TRUNCATE",
    "CLONE", "OVERWRITE", "IF", "EXISTS", "TABLE", "VIEW", "ALL", "DISTINCT",
    "ASC", "DESC", "NULLS", "FIRST", "LAST", "ROWS", "RANGE", "GROUPS",
}
_AS_NON_ALIAS = {"SELECT", "WITH", "VALUES", "TABLE", "MATERIALIZED", "NOT"}
_FUNC_FROM_WORDS = {"EXTRACT", "TRIM", "SUBSTRING", "SUBSTR", "OVERLAY"}

# Functions whose result depends on when, or on chance, rather than on the
# data alone: the same statement run twice need not return the same rows.
TIME_FUNCTIONS = {
    "CURRENT_DATE", "CURRENT_TIMESTAMP", "CURRENT_TIME", "LOCALTIMESTAMP", "LOCALTIME", "GETDATE", "SYSDATE",
    "SYSTIMESTAMP", "NOW", "CURRENT_DATETIME", "UNIX_TIMESTAMP", "CURDATE", "TODAY",
}
RANDOM_FUNCTIONS = {"RANDOM", "RAND", "UUID_STRING", "UUID", "SAMPLE", "TABLESAMPLE", "SEQ1", "SEQ2", "SEQ4", "SEQ8",
                    "NORMAL", "UNIFORM", "RANDSTR", "ZIPF", "GEN_RANDOM_UUID"}
# Functions that describe the session or the platform, which differ
# between the source and Igloo by design.
SESSION_FUNCTIONS = {"CURRENT_USER", "CURRENT_ROLE", "CURRENT_DATABASE", "CURRENT_SCHEMA", "CURRENT_SCHEMAS",
                     "CURRENT_WAREHOUSE", "CURRENT_ACCOUNT", "CURRENT_ACCOUNT_NAME", "CURRENT_REGION",
                     "CURRENT_SESSION", "CURRENT_VERSION", "CURRENT_CLIENT", "CURRENT_IP_ADDRESS",
                     "CURRENT_AVAILABLE_ROLES", "CURRENT_SECONDARY_ROLES", "CURRENT_ORGANIZATION_NAME",
                     "CURRENT_CATALOG", "LAST_QUERY_ID", "SESSION_USER", "CURRENT_STATEMENT",
                     "CURRENT_TRANSACTION"}


def tokenize(sql: str, dialect: str) -> list[Token]:
    """The statement's tokens; raises on text the tokenizer cannot read."""
    return sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)


def normalize(sql: str, dialect: str) -> str:
    """The statement's shape: its tokens with literals replaced by ?,
    keywords in upper case, unquoted names in lower case, no comments, and
    lists of values (IN lists, VALUES rows) collapsed so that their length
    does not matter."""
    try:
        tokens = tokenize(sql, dialect)
    except Exception:  # noqa: BLE001 - fall back to a cruder shape
        return _normalize_text(sql)
    while tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens = tokens[:-1]
    out = []
    for t in tokens:
        if t.token_type in LITERALS or t.token_type == TokenType.PLACEHOLDER:
            out.append("?")
        elif t.token_type == TokenType.VAR:
            out.append(t.text.lower())
        elif t.token_type == TokenType.IDENTIFIER:
            out.append('"' + t.text.replace('"', '""') + '"')
        else:
            out.append(t.text.upper())
    return _collapse_lists(" ".join(out))


def _collapse_lists(text: str) -> str:
    text = re.sub(r"\bIN \( \?(?: , \?)* \)", "IN ( ?+ )", text)
    # VALUES (?, ?), (?, ?), ... -> one row.
    return re.sub(r"(\( [^()]* \))(?: , \1)+", r"\1 , ...", text)


def _normalize_text(sql: str) -> str:
    """A shape for text the tokenizer rejects: comments, string and number
    literals and runs of whitespace removed."""
    text = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S)
    text = re.sub(r"'(?:[^']|'')*'", "?", text)
    text = re.sub(r"(?<![\w.])-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?\b", "?", text)
    return _collapse_lists(" ".join(re.findall(r"\w+|[^\w\s]", text.strip().rstrip(";"))).lower())


def shape_hash(normalized: str) -> str:
    return hashlib.sha256(normalized.encode()).hexdigest()[:16]


def redact(sql: str, dialect: str) -> str:
    """The statement with every literal replaced by ? and comments removed,
    otherwise as written."""
    try:
        tokens = tokenize(sql, dialect)
    except Exception:  # noqa: BLE001
        return _redact_text(sql)
    out, pos = [], 0
    for t in tokens:
        out.append(_strip_comments(sql[pos:t.start]))
        out.append("?" if t.token_type in LITERALS else sql[t.start:t.end + 1])
        pos = t.end + 1
    out.append(_strip_comments(sql[pos:]))
    return re.sub(r"[ \t]+\n", "\n", "".join(out)).strip()


def _strip_comments(gap: str) -> str:
    # Between tokens there is only whitespace and comments (-- , // and /* */).
    return re.sub(r"--[^\n]*|//[^\n]*|/\*.*?\*/", "", gap, flags=re.S)


def _redact_text(sql: str) -> str:
    text = _strip_comments(sql)
    text = re.sub(r"'(?:[^']|'')*'|\$\$.*?\$\$", "?", text, flags=re.S)
    return re.sub(r"(?<![\w.])\d+(?:\.\d+)?(?:[eE][-+]?\d+)?\b", "?", text).strip()


def redact_message(message: str | None) -> str | None:
    """An error message without the values it quotes: quoted strings
    become '?', and the excerpt of the statement that DuckDB and
    PostgreSQL append (LINE n: ...) is dropped."""
    if message is None:
        return None
    message = re.split(r"\n\s*LINE \d+:", message)[0]
    message = re.sub(r"'(?:[^']|'')*'", "'?'", message)
    return message.strip()


def first_line(message: str | None, limit: int = 300) -> str | None:
    if message is None:
        return None
    line = message.strip().splitlines()[0] if message.strip() else ""
    return line[:limit]


def volatility(sql: str, dialect: str) -> set[str]:
    """'time' if the statement's result depends on when it runs, 'random' if
    it depends on chance, 'session' if on who runs it and where."""
    try:
        words = {t.text.upper() for t in tokenize(sql, dialect) if t.token_type not in LITERALS}
    except Exception:  # noqa: BLE001
        words = {w.upper() for w in re.findall(r"\w+", _strip_comments(sql))}
    flags = set()
    if words & TIME_FUNCTIONS:
        flags.add("time")
    if words & RANDOM_FUNCTIONS:
        flags.add("random")
    if words & SESSION_FUNCTIONS:
        flags.add("session")
    return flags


def _is_name_token(t: Token) -> bool:
    return t.token_type in NAMES or (t.token_type not in LITERALS and bool(_WORD_RE.match(t.text)))


def _skip_dotted(tokens: list[Token], i: int) -> int:
    j = i
    while (j + 2 < len(tokens) and tokens[j + 1].token_type == TokenType.DOT
           and _is_name_token(tokens[j + 2])):
        j += 2
    return j


def _skip_parens(tokens: list[Token], i: int) -> int:
    depth = 0
    for j in range(i, len(tokens)):
        if tokens[j].token_type == TokenType.L_PAREN:
            depth += 1
        elif tokens[j].token_type == TokenType.R_PAREN:
            depth -= 1
            if depth == 0:
                return j
    return len(tokens) - 1


def _analyze_tokens(tokens: list[Token]):
    """Find table-name positions, alias definitions, table aliases, and CTEs
    from the token stream alone."""
    n = len(tokens)
    table_pos: set[int] = set()
    col_list_pos: set[int] = set()
    alias_defs: set[int] = set()
    table_aliases: set[str] = set()
    aliased_tables: set[str] = set()
    unaliased_tables: set[str] = set()
    ctes: set[str] = set()

    # Pass 1: CTE definitions (WITH [RECURSIVE] name [(cols)] AS [NOT] [MATERIALIZED] (...), ...)
    for i, tok in enumerate(tokens):
        if tok.token_type in LITERALS or tok.token_type == TokenType.IDENTIFIER or tok.text.upper() != "WITH":
            continue
        if i > 0 and tokens[i - 1].text.upper() in ("START", "TIME", "TIMESTAMP"):
            continue
        j = i + 1
        if j < n and tokens[j].text.upper() == "RECURSIVE":
            j += 1
        while j < n and _is_name_token(tokens[j]):
            cte_idx = j
            k = j + 1
            if k < n and tokens[k].token_type == TokenType.L_PAREN:
                k = _skip_parens(tokens, k) + 1
            if k >= n or tokens[k].text.upper() != "AS":
                break
            k += 1
            if k < n and tokens[k].text.upper() == "NOT":
                k += 1
            if k < n and tokens[k].text.upper() == "MATERIALIZED":
                k += 1
            if k >= n or tokens[k].token_type != TokenType.L_PAREN:
                break
            ctes.add(tokens[cte_idx].text.lower())
            alias_defs.add(cte_idx)
            k = _skip_parens(tokens, k) + 1
            if k < n and tokens[k].token_type == TokenType.COMMA:
                j = k + 1
            else:
                break

    # Pass 2: table positions and aliases
    depth = 0
    from_depths: set[int] = set()
    paren_func: list[str] = []

    def record_table(t_idx: int, col_list: bool):
        if t_idx < n and tokens[t_idx].text.upper() in ("LATERAL", "ONLY") and tokens[t_idx].token_type != TokenType.IDENTIFIER:
            t_idx += 1
        if t_idx >= n or not _is_name_token(tokens[t_idx]):
            return
        end = _skip_dotted(tokens, t_idx)
        called = end + 1 < n and tokens[end + 1].token_type == TokenType.L_PAREN
        if called and not col_list:
            return
        table_pos.add(t_idx)
        if col_list:
            col_list_pos.add(t_idx)
        # Check for an explicit or implicit table alias right after the table name.
        a = end + 1
        alias_idx = None
        if (a + 1 < n and tokens[a].token_type not in LITERALS and tokens[a].token_type != TokenType.IDENTIFIER
                and tokens[a].text.upper() == "AS" and _is_name_token(tokens[a + 1])
                and tokens[a + 1].text.upper() not in _AS_NON_ALIAS
                and not (a + 2 < n and tokens[a + 2].token_type == TokenType.DOT)):
            alias_idx = a + 1
        elif (a < n and _is_name_token(tokens[a])
              and (tokens[a].token_type == TokenType.IDENTIFIER or tokens[a].text.upper() not in _NON_ALIAS_WORDS)
              and not (a + 1 < n and tokens[a + 1].token_type == TokenType.DOT)):
            alias_idx = a
        if alias_idx is not None:
            alias_defs.add(alias_idx)
            table_aliases.add(tokens[alias_idx].text.lower())
            if end == t_idx:
                aliased_tables.add(tokens[t_idx].text.lower())
        elif end == t_idx:
            unaliased_tables.add(tokens[t_idx].text.lower())

    for i, tok in enumerate(tokens):
        tt = tok.token_type
        if tt == TokenType.L_PAREN:
            prev_word = (tokens[i - 1].text.upper()
                         if i > 0 and _is_name_token(tokens[i - 1]) and tokens[i - 1].token_type != TokenType.IDENTIFIER
                         else "")
            paren_func.append(prev_word)
            depth += 1
            continue
        if tt == TokenType.R_PAREN:
            from_depths.discard(depth)
            depth = max(0, depth - 1)
            if paren_func:
                paren_func.pop()
            if depth in from_depths:
                a = i + 1
                if (a + 1 < n and tokens[a].token_type not in LITERALS and tokens[a].token_type != TokenType.IDENTIFIER
                        and tokens[a].text.upper() == "AS" and _is_name_token(tokens[a + 1])
                        and tokens[a + 1].text.upper() not in _AS_NON_ALIAS
                        and not (a + 2 < n and tokens[a + 2].token_type == TokenType.DOT)):
                    alias_defs.add(a + 1)
                    table_aliases.add(tokens[a + 1].text.lower())
                elif (a < n and _is_name_token(tokens[a])
                      and (tokens[a].token_type == TokenType.IDENTIFIER or tokens[a].text.upper() not in _NON_ALIAS_WORDS)
                      and not (a + 1 < n and tokens[a + 1].token_type == TokenType.DOT)):
                    alias_defs.add(a)
                    table_aliases.add(tokens[a].text.lower())
            continue
        if tt == TokenType.SEMICOLON:
            from_depths.discard(depth)
            continue
        if tt == TokenType.COMMA:
            if depth in from_depths:
                record_table(i + 1, col_list=False)
            continue
        if tt in LITERALS or tt == TokenType.IDENTIFIER:
            continue
        w = tok.text.upper()
        if w == "AS":
            if (i + 1 < n and _is_name_token(tokens[i + 1])
                    and tokens[i + 1].text.upper() not in _AS_NON_ALIAS
                    and not (i + 2 < n and tokens[i + 2].token_type == TokenType.DOT)):
                alias_defs.add(i + 1)
        if w in _CLAUSE_END_FROM:
            from_depths.discard(depth)
        if w == "FROM":
            if not (paren_func and paren_func[-1] in _FUNC_FROM_WORDS):
                from_depths.add(depth)
                record_table(i + 1, col_list=False)
        elif w == "JOIN":
            from_depths.add(depth)
            record_table(i + 1, col_list=False)
        elif w == "USING":
            if i + 1 < n and tokens[i + 1].token_type != TokenType.L_PAREN:
                from_depths.add(depth)
                record_table(i + 1, col_list=False)
        elif w == "INTO":
            record_table(i + 1, col_list=True)
        elif w == "TABLE":
            if i + 1 < n and tokens[i + 1].token_type != TokenType.L_PAREN:
                j = i + 1
                if (j + 2 < n and tokens[j].text.upper() == "IF"
                        and tokens[j + 1].text.upper() == "NOT" and tokens[j + 2].text.upper() == "EXISTS"):
                    j += 3
                elif j + 1 < n and tokens[j].text.upper() == "IF" and tokens[j + 1].text.upper() == "EXISTS":
                    j += 2
                record_table(j, col_list=True)
        elif w == "UPDATE":
            if i + 1 < n and tokens[i + 1].text.upper() != "SET":
                record_table(i + 1, col_list=False)
        elif w == "TRUNCATE":
            if i + 1 < n and tokens[i + 1].text.upper() != "TABLE":
                record_table(i + 1, col_list=False)
        elif w == "CLONE":
            record_table(i + 1, col_list=False)
        elif w == "OVERWRITE":
            if i + 1 < n and tokens[i + 1].text.upper() not in ("TABLE", "INTO"):
                record_table(i + 1, col_list=True)
        elif w == "DELETE":
            if i + 1 < n and tokens[i + 1].text.upper() not in ("FROM", ";", "WHERE"):
                record_table(i + 1, col_list=False)

    return table_pos, col_list_pos, alias_defs, table_aliases, aliased_tables, unaliased_tables, ctes


def name_runs(tokens: list[Token], table_positions: set[int] | None = None) -> list[tuple[int, int, list[str]]]:
    """Runs of dotted names (a, a.b, a.b.c, ...): (first token index, last
    token index, the names in lower case). Recognizes non-reserved SQL
    keywords when adjacent to a dot or in a table-name position."""
    runs, i = [], 0
    n_tok = len(tokens)
    while i < n_tok:
        prev_dot = i > 0 and tokens[i - 1].token_type == TokenType.DOT
        if not prev_dot and _is_name_token(tokens[i]):
            next_dot = i + 1 < n_tok and tokens[i + 1].token_type == TokenType.DOT
            in_table_pos = (
                i in table_positions if table_positions is not None
                else (i > 0 and tokens[i - 1].text.upper() in TABLE_WORDS)
            )
            if tokens[i].token_type in NAMES or next_dot or in_table_pos:
                j = _skip_dotted(tokens, i)
                runs.append((i, j, [tokens[k].text.lower() for k in range(i, j + 1, 2)]))
                i = j + 1
                continue
        i += 1
    return runs


def rename_tables(sql: str, dialect: str, renames: dict[tuple[str, ...], str]) -> str:
    """Rewrites table names in the text and leaves everything else as
    written. renames maps a name as written, in lower-case parts (('db',
    'schema', 'table') or ('table',)), to its replacement text. A name is
    replaced in table positions and where it qualifies a column reference of
    an unaliased table (orders.o_orderkey), while aliases, CTE definitions
    and alias.col qualifiers stay untouched. A one-part name followed by a
    parenthesis is a function call, and is not replaced, unless it comes
    where a table with a column list does (INSERT INTO t (a, b))."""
    if not renames:
        return sql
    tokens = tokenize(sql, dialect)
    table_pos, col_list_pos, alias_defs, table_aliases, aliased_tables, unaliased_tables, ctes = _analyze_tokens(tokens)
    edits = []
    for first, _last, parts in name_runs(tokens, table_pos):
        if first in alias_defs:
            continue
        in_table = first in table_pos
        for n in (3, 2, 1):
            key = tuple(parts[:n])
            if len(parts) < n or key not in renames:
                continue
            end = first + 2 * (n - 1)
            has_more = len(parts) > n or (end + 1 < len(tokens) and tokens[end + 1].token_type == TokenType.DOT)
            if n == 1:
                if key[0] in ctes:
                    break
                called = end + 1 < len(tokens) and tokens[end + 1].token_type == TokenType.L_PAREN
                if called and first not in col_list_pos:
                    break
                if not in_table:
                    if not has_more:
                        break
                    if key[0] in table_aliases or (key[0] in aliased_tables and key[0] not in unaliased_tables):
                        break
            elif n == 2 and not in_table and len(parts) == 2 and parts[0] in table_aliases:
                continue
            edits.append((tokens[first].start, tokens[end].end + 1, renames[key]))
            break
    out, pos = [], 0
    for start, end, text in edits:
        out.append(sql[pos:start])
        out.append(text)
        pos = end
    out.append(sql[pos:])
    return "".join(out)
