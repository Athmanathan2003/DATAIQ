"""
DataIQ - AI Data Analytics Platform (single-file backend)

Run from this folder: python3 -m uvicorn main:app --port 8001
Then open: http://127.0.0.1:8001

What this file contains (top to bottom)
  1. Settings
  2. Database helpers
  3. Dataset profile (the "schema profile" the AI reads instead of raw rows)
  4. Word understanding: synonyms, fuzzy matching, value matching
  5. Local AI client (Ollama)
  6. SQL assistant: question -> SQL -> safety check -> auto-repair -> run -> retry
  7. Chart agent (AG-UI style event stream) that decides the best chart type
  8. AI analyst
  9. API routes and static frontend
"""

from __future__ import annotations

import difflib
import json
import os
import re
import sqlite3
import time
import uuid
import warnings
from io import BytesIO
from pathlib import Path
from typing import Any, Optional

import httpx
import pandas as pd
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# 1. Settings
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
FRONTEND_DIR = BASE_DIR / "frontend"
DATA_DIR = Path(os.getenv("DATA_DIR", str(BASE_DIR / "storage")))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "analytics.db"

# Use 127.0.0.1, not "localhost": name lookup failed on some laptops.
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://127.0.0.1:11434/api/generate")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:3b")
MAX_UPLOAD_MB = 20
MAX_SQL_ATTEMPTS = 3

app = FastAPI(title="DataIQ - AI Data Analytics Platform", version="3.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class PromptRequest(BaseModel):
    dataset_id: str
    prompt: str


class AnalystRequest(BaseModel):
    dataset_id: str
    prompt: str
    history: list[dict] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# 2. Database helpers
# ---------------------------------------------------------------------------
def connect(readonly: bool = False) -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    if readonly:
        con.execute("PRAGMA query_only = ON")  # the AI can never change data
    return con


def init_db() -> None:
    with connect() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS datasets (
                id TEXT PRIMARY KEY, filename TEXT NOT NULL, table_name TEXT NOT NULL,
                rows_count INTEGER NOT NULL, columns_json TEXT NOT NULL, profile_json TEXT NOT NULL
            )""")


init_db()


def get_dataset(dataset_id: str) -> dict:
    with connect() as con:
        row = con.execute("SELECT * FROM datasets WHERE id=?", (dataset_id,)).fetchone()
    if not row:
        raise HTTPException(
            status_code=404, detail="Dataset not found. Please upload it again."
        )
    meta = dict(row)
    meta["profile"] = json.loads(meta["profile_json"])
    return meta


def load_df(table: str) -> pd.DataFrame:
    with connect() as con:
        return pd.read_sql_query(f'SELECT * FROM "{table}"', con)


def run_query(sql: str) -> pd.DataFrame:
    con = connect(readonly=True)
    try:
        return pd.read_sql_query(sql, con)
    finally:
        con.close()


def records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> list of dicts that is safe to send as JSON (NaN becomes null)."""
    return df.astype(object).where(pd.notna(df), None).to_dict(orient="records")


# ---------------------------------------------------------------------------
# 3. Dataset cleaning and profile
# ---------------------------------------------------------------------------
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}")
TIME_RE = re.compile(r"^\d{1,2}:\d{2}(:\d{2})?$")
DATE_LIKE = re.compile(
    r"^(\d{4}[-/]\d{1,2}[-/]\d{1,2}|\d{1,2}[-/]\d{1,2}[-/]\d{2,4})([ T]\d{1,2}:\d{2}(:\d{2})?)?$"
)


def clean_columns(columns) -> list[str]:
    """'Total Amount' -> 'total_amount'. Blank names get a number. Duplicates get a suffix."""
    cleaned, seen = [], {}
    for i, col in enumerate(columns):
        name = (
            re.sub(r"[^0-9a-zA-Z]+", "_", str(col).strip()).strip("_").lower()
            or f"column_{i + 1}"
        )
        count = seen.get(name, 0)
        seen[name] = count + 1
        cleaned.append(name if count == 0 else f"{name}_{count}")
    return cleaned


def normalise_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Store every date as ISO text (YYYY-MM-DD) so SQL can compare and group dates reliably."""
    for col in df.columns:
        s = df[col]
        if pd.api.types.is_datetime64_any_dtype(s):
            df[col] = s.dt.strftime("%Y-%m-%d")
        elif s.dtype == object:
            sample = s.dropna().astype(str).head(50)
            if len(sample) >= 3 and sample.str.match(DATE_LIKE).mean() >= 0.8:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    parsed = pd.to_datetime(s, errors="coerce")
                if parsed.notna().mean() >= 0.8:
                    has_time = bool(
                        (
                            (parsed.dt.hour.fillna(0) + parsed.dt.minute.fillna(0)) != 0
                        ).any()
                    )
                    df[col] = parsed.dt.strftime(
                        "%Y-%m-%d %H:%M" if has_time else "%Y-%m-%d"
                    )
    return df


def read_csv_robust(content: bytes) -> tuple[pd.DataFrame, int]:
    """Read a CSV without failing. Lines with extra commas (text that was not quoted) are repaired
    by merging the extra pieces into the first column. Returns the table and how many lines were repaired.
    """
    last_error: Exception | None = None
    for encoding in ("utf-8-sig", "latin-1"):
        for sep in (",", None):  # None = let pandas detect tab, ; or |
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    ncols = len(
                        pd.read_csv(
                            BytesIO(content),
                            sep=sep,
                            engine="python",
                            encoding=encoding,
                            nrows=0,
                        ).columns
                    )
                    fixed: list = []

                    def on_bad(row, ncols=ncols, fixed=fixed):
                        if len(row) > ncols and ncols >= 2:
                            keep = len(row) - ncols + 1
                            fixed.append(1)
                            return [",".join(str(p) for p in row[:keep])] + list(
                                row[keep:]
                            )
                        return None  # cannot repair: skip the line

                    df = pd.read_csv(
                        BytesIO(content),
                        sep=sep,
                        engine="python",
                        encoding=encoding,
                        index_col=False,
                        on_bad_lines=on_bad,
                    )
            except Exception as exc:  # noqa: BLE001
                last_error = exc
                continue
            if len(df.columns) == 1 and sep == ",":
                continue  # maybe another delimiter; try auto-detect
            return df, len(fixed)
    if last_error:
        raise last_error
    raise ValueError("Could not read the CSV file.")


def build_profile(df: pd.DataFrame) -> dict:
    """A compact description of every column. The AI reads this instead of thousands of rows."""
    n = len(df)
    columns = []
    for c in df.columns:
        s = df[c]
        distinct = int(s.nunique(dropna=True))
        info: dict[str, Any] = {
            "name": c,
            "missing": int(s.isna().sum()),
            "distinct": distinct,
        }
        if pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s):
            info["kind"] = "number"
            for key, fn in (("min", s.min), ("max", s.max), ("mean", s.mean)):
                v = fn()
                info[key] = None if pd.isna(v) else round(float(v), 2)
            info["id_like"] = bool(re.search(r"(^|_)id($|_)", c)) or (
                distinct == n and n > 20
            )
        else:
            strs = s.dropna().astype(str)
            if len(strs) and strs.str.match(ISO_DATE).mean() >= 0.9:
                info.update(kind="date", min=str(strs.min()), max=str(strs.max()))
            elif len(strs) and strs.str.match(TIME_RE).mean() >= 0.9:
                info.update(kind="time", min=str(strs.min()), max=str(strs.max()))
            else:
                info["kind"] = "text"
                info["free_text"] = bool(distinct > 30 and distinct > 0.5 * n)
                if distinct <= 30:
                    info["values"] = sorted(v[:40] for v in strs.unique().tolist())
                else:
                    info["examples"] = [v[:40] for v in strs.head(3).tolist()]
        columns.append(info)
    return {"rows": n, "columns": columns}


def col_info(profile: dict, name: Optional[str]) -> Optional[dict]:
    for c in profile["columns"]:
        if name and c["name"].lower() == str(name).lower():
            return c
    return None


def schema_text(profile: dict) -> str:
    """The profile as plain text for the AI prompt."""
    lines = []
    for c in profile["columns"]:
        k = c["kind"]
        if k == "number":
            lines.append(
                f"- {c['name']} (number, min {c['min']}, max {c['max']}, average {c['mean']})"
            )
        elif k == "date":
            lines.append(
                f"- {c['name']} (date stored as text YYYY-MM-DD, from {c['min']} to {c['max']})"
            )
        elif k == "time":
            lines.append(
                f"- {c['name']} (time of day stored as text HH:MM, from {c['min']} to {c['max']})"
            )
        elif c.get("values"):
            lines.append(f"- {c['name']} (text, values: {', '.join(c['values'])})")
        else:
            lines.append(
                f"- {c['name']} (long text, {c['distinct']} different values, e.g. {c.get('examples')})"
            )
    return "\n".join(lines)


def auto_insights(df: pd.DataFrame, profile: dict) -> str:
    """Facts computed by code (not by the AI), so the analyst cannot invent numbers."""
    out = [f"The dataset has {len(df)} rows and {len(df.columns)} columns."]
    dup = int(df.duplicated().sum())
    if dup:
        out.append(f"{dup} rows are exact duplicates.")
    missing = [
        f"{c['name']} ({c['missing']})" for c in profile["columns"] if c["missing"]
    ]
    if missing:
        out.append("Columns with missing values: " + ", ".join(missing) + ".")
    nums = [
        c for c in profile["columns"] if c["kind"] == "number" and not c.get("id_like")
    ]
    for c in nums[:5]:
        total = df[c["name"]].sum()
        out.append(
            f"{c['name']}: total {total:,.2f}, average {c['mean']}, lowest {c['min']}, highest {c['max']}."
        )
    for c in profile["columns"]:
        if c["kind"] == "text" and c.get("values") and 2 <= c["distinct"] <= 12:
            top = df[c["name"]].value_counts().head(3)
            out.append(
                f"Most common {c['name']}: "
                + ", ".join(f"{k} ({v})" for k, v in top.items())
                + "."
            )
    for c in profile["columns"]:
        if c["kind"] == "date":
            out.append(f"{c['name']} runs from {c['min']} to {c['max']}.")
    if len(nums) >= 2:
        corr = df[[c["name"] for c in nums]].corr(numeric_only=True)
        best, pair = 0.0, None
        for i, a in enumerate(corr.columns):
            for b in corr.columns[i + 1 :]:
                v = corr.loc[a, b]
                if pd.notna(v) and abs(v) > abs(best):
                    best, pair = float(v), (a, b)
        if pair and abs(best) >= 0.5:
            out.append(
                f"{pair[0]} and {pair[1]} move together (correlation {best:.2f})."
            )
    return "\n".join(out)


# ---------------------------------------------------------------------------
# 4. Word understanding: synonyms + fuzzy matching + value matching
# ---------------------------------------------------------------------------
# Words in one group mean (almost) the same thing. Add your own groups here.
SYNONYM_GROUPS = [
    {
        "sale",
        "sales",
        "revenue",
        "income",
        "amount",
        "total",
        "price",
        "cost",
        "fare",
        "value",
        "spend",
        "spending",
        "turnover",
        "earning",
        "money",
        "payment",
        "charge",
        "fee",
        "sold",
        "profit",
    },
    {"qty", "quantity", "unit", "piece", "item", "volume", "count", "number"},
    {"date", "day", "when", "timestamp", "month", "year", "period"},
    {
        "customer",
        "client",
        "buyer",
        "user",
        "person",
        "member",
        "passenger",
        "people",
        "employee",
    },
    {"product", "good", "article", "sku", "merchandise"},
    {"category", "type", "kind", "class", "group", "segment", "department", "genre"},
    {"city", "town", "place", "location", "region", "area", "state", "country"},
    {"source", "origin", "from", "start", "departure"},
    {"destination", "dest", "to", "target", "arrival"},
    {"age", "year", "old"},
    {"gender", "sex"},
    {"status", "condition", "result", "outcome", "label"},
    {
        "email",
        "mail",
        "message",
        "text",
        "body",
        "content",
        "description",
        "comment",
        "review",
    },
    {"rating", "score", "star", "grade", "mark"},
    {"salary", "wage", "pay", "compensation"},
    {"seat", "capacity"},
    {"name", "title"},
]

# Different spellings of the same place. Used when matching values.
VALUE_ALIASES = {
    "bangaluru": "bangalore",
    "bengaluru": "bangalore",
    "bombay": "mumbai",
    "madras": "chennai",
    "calcutta": "kolkata",
    "trivandrum": "thiruvananthapuram",
    "cochin": "kochi",
    "pondicherry": "puducherry",
    "gurgaon": "gurugram",
    "mysuru": "mysore",
    "coimbatore": "coimbatore",
}

MONTHS = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "sept": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}

STOPWORDS = set(
    "the and for with from that this these those into onto over under about show list give get find display tell "
    "what which who whom how many much are was were has have had can could would should please all each every "
    "any some data dataset query write chart charts graph plot visual dashboard create make build need want "
    "table rows row record records using use also than then there their they them its our your you me my".split()
)


def stem(word: str) -> str:
    w = word.lower()
    return w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w


SYN_INDEX: dict[str, set[int]] = {}
for _i, _group in enumerate(SYNONYM_GROUPS):
    for _w in _group:
        SYN_INDEX.setdefault(stem(_w), set()).add(_i)


def name_tokens(name: str) -> list[str]:
    return [stem(t) for t in re.split(r"[^a-zA-Z0-9]+", name) if t]


def token_sim(a: str, b: str) -> float:
    if a == b:
        return 100.0
    if SYN_INDEX.get(a, set()) & SYN_INDEX.get(b, set()):
        return 90.0
    ratio = difflib.SequenceMatcher(None, a, b).ratio() * 100
    return ratio if ratio >= 80 else 0.0


def column_score(word: str, column: str) -> float:
    wt, ct = name_tokens(word), name_tokens(column)
    if not wt or not ct:
        return 0.0
    score = sum(max(token_sim(w, c) for c in ct) for w in wt) / len(wt)
    if (
        score >= 90
    ):  # break ties: prefer "total / amount" columns over "per unit" columns
        if any(t in ("total", "amount", "revenue", "sale") for t in ct):
            score += 3
        if any(t in ("unit", "per", "each", "rate") for t in ct):
            score -= 3
    return score


def match_column(word: str, profile: dict, threshold: float = 75.0) -> Optional[str]:
    """Find the real column that best matches a word, by spelling OR by meaning."""
    best_name, best_score = None, 0.0
    for c in profile["columns"]:
        score = column_score(word, c["name"])
        if score > best_score:
            best_name, best_score = c["name"], score
    return best_name if best_score >= threshold else None


def question_words(text: str) -> list[str]:
    return [
        w
        for w in re.findall(r"[a-z]+", text.lower())
        if len(w) >= 3 and w not in STOPWORDS
    ]


def columns_mentioned(text: str, profile: dict) -> list[str]:
    """Columns the user is talking about, even when they use different words."""
    found: list[str] = []
    for w in question_words(text):
        col = match_column(w, profile, threshold=85)
        if col and col not in found:
            found.append(col)
    return found


def best_value(candidate: str, profile: dict) -> Optional[tuple[str, str]]:
    """Closest real value (and its column) for a misspelled word, e.g. Bangaluru -> Bangalore.
    Returns None when the word is already exactly a real value, or when nothing is close.
    """
    original = candidate.lower()
    cand = VALUE_ALIASES.get(original, original)
    words = len(cand.split())
    best, best_score = None, 0.0
    for c in profile["columns"]:
        if c["kind"] != "text":
            continue
        for v in c.get("values", []):
            vl = v.lower()
            if vl == cand:
                return None if original == vl else (v, c["name"])
            if len(vl.split()) != words or abs(len(cand) - len(vl)) > 3:
                continue
            score = difflib.SequenceMatcher(None, cand, vl).ratio() * 100
            if score > best_score:
                best, best_score = (v, c["name"]), score
    return best if best and best_score >= 82 and len(cand) >= 4 else None


def build_hints(question: str, profile: dict, table: str) -> list[str]:
    """Plain-English notes that help the AI understand what the user meant."""
    hints: list[str] = []
    q = question.lower()
    for w in question_words(question):
        col = match_column(w, profile, threshold=90)
        if col and stem(w) not in name_tokens(col):
            hints.append(f"The word '{w}' means the column {col}.")
    # values the user typed (exact or misspelled)
    tokens = re.findall(r"[a-z0-9']+", q)
    grams = {
        " ".join(tokens[i : i + n])
        for n in (1, 2, 3)
        for i in range(len(tokens) - n + 1)
    }
    for g in sorted(grams, key=len, reverse=True):
        if len(g) < 4 or g in STOPWORDS:
            continue
        fixed = best_value(g, profile)
        if fixed:
            hints.append(
                f"The user wrote '{g}' but the data value is '{fixed[0]}' (column {fixed[1]})."
            )
            continue
        exact_cols = [
            c["name"]
            for c in profile["columns"]
            if c["kind"] == "text" and any(v.lower() == g for v in c.get("values", []))
        ]
        if exact_cols:
            hints.append(
                f"'{g}' is a value found in column(s): {', '.join(exact_cols)}."
            )
    date_col = next(
        (c["name"] for c in profile["columns"] if c["kind"] == "date"), None
    )
    if date_col:
        for w, n in MONTHS.items():
            if re.search(rf"\b{w}\b", q):
                hints.append(
                    f"Month '{w}' means strftime('%m', {date_col}) = '{n:02d}'."
                )
                break
        if re.search(r"\b(first|1st|earliest)\s+month\b", q):
            hints.append(
                f"'first month' means the earliest month in the data: strftime('%Y-%m', {date_col}) = "
                f"(SELECT MIN(strftime('%Y-%m', {date_col})) FROM {table})."
            )
        if re.search(r"\b(last|latest)\s+month\b", q):
            hints.append(
                f"'last month' means the latest month in the data: strftime('%Y-%m', {date_col}) = "
                f"(SELECT MAX(strftime('%Y-%m', {date_col})) FROM {table})."
            )
        year = re.search(r"\b(19|20)\d{2}\b", q)
        if year:
            hints.append(
                f"Year {year.group(0)} means strftime('%Y', {date_col}) = '{year.group(0)}'."
            )
    for m in re.finditer(r"\b(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b", q):
        hour = int(m.group(1)) % 12 + (12 if m.group(3) == "pm" else 0)
        hints.append(
            f"The time '{m.group(0)}' is '{hour:02d}:{m.group(2) or '00'}' in 24-hour HH:MM text."
        )
    return hints[:10]


# ---------------------------------------------------------------------------
# 5. Local AI client (Ollama)
# ---------------------------------------------------------------------------
async def ask_llm(
    prompt: str, json_mode: bool = False, temperature: float = 0.1
) -> Optional[str]:
    payload: dict[str, Any] = {
        "model": OLLAMA_MODEL,
        "prompt": prompt,
        "stream": False,
        "options": {"num_ctx": 4096, "temperature": temperature},
    }
    if json_mode:
        payload["format"] = "json"
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(300.0, connect=10.0)
        ) as client:
            r = await client.post(OLLAMA_URL, json=payload)
            r.raise_for_status()
            return (r.json().get("response") or "").strip() or None
    except Exception as exc:  # noqa: BLE001
        print("OLLAMA ERROR:", repr(exc))
        return None


def parse_json(text: Optional[str]) -> Optional[dict]:
    if not text:
        return None
    match = re.search(r"\{.*\}", text, re.S)
    if not match:
        return None
    try:
        data = json.loads(match.group(0))
        return data if isinstance(data, dict) else None
    except Exception:  # noqa: BLE001
        return None


# ---------------------------------------------------------------------------
# 6. SQL assistant
# ---------------------------------------------------------------------------
SQL_KEYWORDS = set(
    """select from where group by order limit offset asc desc and or not in like glob collate nocase as distinct
    count sum avg min max round abs strftime date datetime time case when then else end between is null having on
    join left right inner outer cross union all cast integer real text numeric substr substring length lower upper
    trim coalesce ifnull nullif exists with over partition row_number rank julianday total group_concat true false
    current_date current_time""".split()
)
FORBIDDEN = r"\b(insert|update|delete|drop|alter|create|pragma|attach|detach|replace)\b"


def clean_sql(text: str) -> str:
    text = re.sub(r"^```(?:sql)?|```$", "", text.strip(), flags=re.I).strip()
    return text.rstrip(";").strip()


def is_safe_sql(sql: str) -> bool:
    """Exactly one read-only SELECT. Nothing that can change or delete data."""
    if not re.match(r"(?is)^select\b", sql) or ";" in sql:
        return False
    return not re.search(FORBIDDEN, sql, re.I)


def fix_literal(literal: str, profile: dict, notes: list[str]) -> str:
    inner = literal[1:-1]
    if (
        "%" in inner
        or len(inner) < 4
        or re.search(r"\d", inner)
        or not re.search(r"[A-Za-z]", inner)
    ):
        return literal
    fixed = best_value(inner, profile)
    if fixed and fixed[0] != inner:
        notes.append(
            f"Changed value '{inner}' to '{fixed[0]}' (found in column {fixed[1]})."
        )
        return "'" + fixed[0].replace("'", "''") + "'"
    return literal


def repair_sql(sql: str, table: str, profile: dict, notes: list[str]) -> str:
    """Fix wrong table, column and value names the AI may have invented."""
    real = {c["name"].lower(): c["name"] for c in profile["columns"]}
    aliases = {a.lower() for a in re.findall(r"\bas\s+([A-Za-z_]\w*)", sql, re.I)}
    parts = re.split(r"('(?:[^']|'')*')", sql)
    out = []
    for i, part in enumerate(parts):
        if i % 2 == 1:
            out.append(fix_literal(part, profile, notes))
            continue

        def repl(m: re.Match, part: str = part) -> str:
            word, low = m.group(0), m.group(0).lower()
            if m.start() > 0 and part[m.start() - 1].isdigit():
                return word
            if (
                low in SQL_KEYWORDS
                or low in aliases
                or part[m.end() :].lstrip()[:1] == "("
            ):
                return word
            if low == table.lower():
                return word
            if low in real:
                return real[low]
            prev = re.findall(r"[A-Za-z_]+", part[: m.start()])[-1:]
            if prev and prev[0].lower() in ("from", "join"):
                notes.append(f"Changed table name '{word}' to the real table.")
                return table
            best = match_column(low, profile)
            if best:
                notes.append(f"Changed '{word}' to the real column '{best}'.")
                return best
            return word

        out.append(re.sub(r"[A-Za-z_][A-Za-z0-9_]*", repl, part))
    return "".join(out)


def resolve_value(gram: str, profile: dict) -> Optional[tuple[str, list[str]]]:
    """A word the user typed -> the real value in the data, and every column that contains it."""
    cand = VALUE_ALIASES.get(gram.lower(), gram.lower())
    hit = best_value(gram, profile)
    value = hit[0] if hit else None
    if value is None:
        for c in profile["columns"]:
            if c["kind"] == "text":
                value = next(
                    (v for v in c.get("values", []) if v.lower() == cand), None
                )
            if value:
                break
    if value is None:
        return None
    cols = [
        c["name"]
        for c in profile["columns"]
        if c["kind"] == "text" and value in c.get("values", [])
    ]
    return value, cols


def resolve_phrase(phrase: str, profile: dict) -> Optional[tuple[str, list[str]]]:
    words = re.findall(r"[a-z]+", phrase.lower())
    for n in (2, 1):
        for i in range(len(words) - n + 1):
            found = resolve_value(" ".join(words[i : i + n]), profile)
            if found:
                return found
    return None


def add_condition(sql: str, cond: str) -> str:
    m = re.search(r"(?i)\b(group by|order by|limit|having)\b", sql)
    head, tail = (sql[: m.start()].rstrip(), " " + sql[m.start() :]) if m else (sql, "")
    head += f" AND {cond}" if re.search(r"(?i)\bwhere\b", head) else f" WHERE {cond}"
    return head + tail


ORIGIN_WORDS = {"source", "origin", "from", "start", "departure", "pickup"}
DEST_WORDS = {"destination", "dest", "to", "target", "arrival", "drop"}
PHRASE_END = r"(?=\s+(?:to|for|from|after|before|on|at|in|and|by|with|the|under|over|between)\b|[,.?]|$)"


def enforce_direction(sql: str, question: str, profile: dict, notes: list[str]) -> str:
    """'from X' must be the origin column and 'to / for Y' the destination column. Small models often swap them."""
    q = question.lower()
    f_m = re.search(r"\bfrom\s+([a-z][a-z ]*?)" + PHRASE_END, q)
    t_m = re.search(r"\b(?:to|for|towards|into)\s+([a-z][a-z ]*?)" + PHRASE_END, q)
    if not (f_m and t_m):
        return sql
    f_val, t_val = resolve_phrase(f_m.group(1), profile), resolve_phrase(
        t_m.group(1), profile
    )
    if not (f_val and t_val):
        return sql

    def role_col(cols: list[str], words: set[str]) -> Optional[str]:
        return next(
            (c for c in cols if set(name_tokens(c)) & {stem(w) for w in words}), None
        )

    o_col, d_col = role_col(f_val[1], ORIGIN_WORDS), role_col(t_val[1], DEST_WORDS)
    if not o_col or not d_col or o_col == d_col:
        return sql
    for col, value in ((o_col, f_val[0]), (d_col, t_val[0])):
        pat = re.compile(rf"(?i)\b{re.escape(col)}\b\s*=\s*'(?:[^']|'')*'")
        lit = value.replace("'", "''")
        if pat.search(sql):
            sql = pat.sub(f"{col} = '{lit}'", sql, count=1)
        else:
            sql = add_condition(sql, f"{col} = '{lit}' COLLATE NOCASE")
    notes.append(
        f"Set {o_col} = '{f_val[0]}' and {d_col} = '{t_val[0]}' to match 'from ... to ...' in your question."
    )
    return sql


TIME_PHRASE = re.compile(
    r"\b(after|later than|past|before|earlier than)\s+(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b",
    re.I,
)


def enforce_time(sql: str, question: str, profile: dict, notes: list[str]) -> str:
    """'after 6pm' means time >= '18:00', 'before 9am' means time < '09:00'."""
    m = TIME_PHRASE.search(question)
    times = [c["name"] for c in profile["columns"] if c["kind"] == "time"]
    if not m or not times:
        return sql
    hhmm = f"{int(m.group(2)) % 12 + (12 if m.group(4).lower() == 'pm' else 0):02d}:{m.group(3) or '00'}"
    op = ">=" if m.group(1).lower() in ("after", "later than", "past") else "<"
    col = (
        next(
            (t for t in times if re.search(rf"\b{t}\b\s*(?:=|<|>|like)", sql, re.I)),
            None,
        )
        or next(
            (
                t
                for t in times
                if {"departure", "start", "pickup"} & set(name_tokens(t))
            ),
            None,
        )
        or times[0]
    )
    pat = re.compile(
        rf"(?i)\b{re.escape(col)}\b\s*(?:NOT\s+LIKE|LIKE|<>|>=|<=|=|>|<)\s*'[^']*'"
    )
    sql = (
        pat.sub(f"{col} {op} '{hhmm}'", sql, count=1)
        if pat.search(sql)
        else add_condition(sql, f"{col} {op} '{hhmm}'")
    )
    notes.append(f"Set the time filter to {col} {op} '{hhmm}' as in your question.")
    return sql


def sql_prompt(question: str, table: str, schema: str, hints: list[str]) -> str:
    hint_text = "\n".join(f"- {h}" for h in hints) or "- (none)"
    return f"""Convert the question into ONE SQLite SELECT query.
Table name: {table}
Columns:
{schema}
Notes about the question:
{hint_text}
Question: {question}
Rules:
- Return only the SQL, nothing else.
- Write FROM {table} exactly. Never use another table name.
- Use only the column names listed above, spelled exactly. Never invent a column.
- The user may use different words than the column names. Pick the column with the same MEANING.
- For every text comparison use COLLATE NOCASE.
- Dates are text YYYY-MM-DD. Use strftime for months and years. Times are text HH:MM (24-hour).
- Lowest/cheapest/smallest: ORDER BY that number column ASC. Highest/biggest/most: DESC. Add LIMIT for "top N" or "the one".
- Totals, averages, counts and "each": use SUM, AVG, COUNT with GROUP BY.
- To search inside text use LIKE '%word%'.
- Never use INSERT, UPDATE, DELETE, DROP, ALTER, CREATE, PRAGMA, ATTACH or more than one statement."""


def repair_prompt(
    question: str, table: str, schema: str, hints: list[str], bad_sql: str, error: str
) -> str:
    return (
        sql_prompt(question, table, schema, hints)
        + f"\n\nYour previous query was:\n{bad_sql}\nIt failed because: {error}\n"
        "Write a corrected query. Use only the real column names listed above. Return only the SQL."
    )


async def nl_to_sql(
    meta: dict, question: str, max_attempts: int = MAX_SQL_ATTEMPTS
) -> dict:
    """question -> SQL -> safety check -> auto-repair -> run. If it fails, ask the AI to fix itself."""
    profile, table = meta["profile"], meta["table_name"]
    hints = build_hints(question, profile, table)
    schema = schema_text(profile)
    prompt = sql_prompt(question, table, schema, hints)
    last_sql, last_error = "", ""
    empty: Optional[dict] = None
    retried_empty = False

    for attempt in range(1, max_attempts + 1):
        raw = await ask_llm(prompt)
        if raw is None:
            if empty:
                break
            preview = f'SELECT * FROM "{table}" LIMIT 20'
            return {
                "sql": preview,
                "df": run_query(preview),
                "attempts": attempt,
                "notes": [
                    "The AI model is not reachable, so the first 20 rows are shown. Start Ollama and try again."
                ],
            }
        sql = clean_sql(raw)
        last_sql = sql
        if not is_safe_sql(sql):
            last_error = "The reply was not a single read-only SELECT statement."
            prompt = repair_prompt(question, table, schema, hints, sql, last_error)
            continue
        notes: list[str] = []
        sql = repair_sql(sql, table, profile, notes)
        sql = enforce_direction(sql, question, profile, notes)
        sql = enforce_time(sql, question, profile, notes)
        last_sql = sql
        try:
            df = run_query(sql)
        except Exception as exc:  # noqa: BLE001
            last_error = str(exc)
            prompt = repair_prompt(question, table, schema, hints, sql, last_error)
            continue
        if df.empty and not retried_empty and attempt < max_attempts:
            retried_empty = True
            empty = {"sql": sql, "df": df, "attempts": attempt, "notes": notes}
            last_error = "it returned 0 rows. Check the filter values against the real values listed above."
            prompt = repair_prompt(question, table, schema, hints, sql, last_error)
            continue
        if attempt > 1:
            notes.append(
                f"The first query had a problem, so the AI corrected itself ({attempt} tries)."
            )
        return {"sql": sql, "df": df, "attempts": attempt, "notes": notes}

    if empty:
        empty["notes"].append(
            "No rows matched. Check the spelling of the values in your question."
        )
        return empty
    raise HTTPException(
        status_code=400,
        detail=f"Could not build a working query. Last problem: {last_error} Last SQL: {last_sql}",
    )


# ---------------------------------------------------------------------------
# 7. Chart agent (AG-UI style events) - decides the best chart type
# ---------------------------------------------------------------------------
INTENTS = {
    "trend": (
        "trend",
        "over time",
        "timeline",
        "growth",
        "monthly",
        "daily",
        "weekly",
        "yearly",
        "progress",
        "change",
    ),
    "share": (
        "share",
        "proportion",
        "percent",
        "percentage",
        "breakdown",
        "composition",
        "split",
        "contribution",
    ),
    "distribution": (
        "distribution",
        "histogram",
        "frequency",
        "how often",
        "spread of",
    ),
    "relationship": (
        "relationship",
        "correlation",
        "versus",
        " vs ",
        "against",
        "compare with",
    ),
    "spread": ("outlier", "spread", "range", "variation", "box", "violin"),
}
TYPE_INTENT = {
    "line": "trend",
    "pie": "share",
    "histogram": "distribution",
    "scatter": "relationship",
    "box": "spread",
    "violin": "spread",
    "bar": "compare",
}


def intents_of(prompt: str) -> set[str]:
    p = f" {prompt.lower()} "
    return {k for k, words in INTENTS.items() if any(w in p for w in words)}


def decide_chart(spec: dict, profile: dict, prompt: str) -> Optional[dict]:
    """The agent's decision: which chart type suits these columns and this request, and why."""
    px, py = col_info(profile, spec.get("x")), col_info(profile, spec.get("y"))
    if not px:
        return None
    if px["kind"] == "text" and px.get("free_text"):
        return None  # long free text cannot be charted
    wanted = intents_of(prompt)
    x, y = px["name"], (py["name"] if py else None)
    if py and py["kind"] != "number":
        py, y = None, None
    top_n = None
    chosen, reason = "", ""

    if px["kind"] == "date":
        chosen = "line"
        reason = f"{x} is a date, so a line chart shows how {y or 'the number of records'} changes over time."
    elif px["kind"] == "number":
        if py:
            chosen = "scatter"
            reason = f"{x} and {y} are both numbers, so a scatter plot shows whether they move together."
        elif "spread" in wanted:
            chosen, reason = (
                "box",
                f"You asked about spread, so a box plot shows the range and outliers of {x}.",
            )
        else:
            chosen = "histogram"
            reason = f"{x} is a single number column, so a histogram shows how its values are distributed."
    elif px["kind"] == "time":
        chosen, reason = (
            "bar",
            f"{x} is a time of day, so a bar chart counts records per time.",
        )
    else:
        d = px["distinct"]
        if d > 30:
            top_n = 15
        if py:
            if "spread" in wanted and d <= 12:
                chosen, reason = (
                    "box",
                    f"A box plot compares the spread of {y} across each {x}.",
                )
            elif "share" in wanted and d <= 8:
                chosen, reason = (
                    "pie",
                    f"You asked for a share, and {x} has only {d} groups, so a pie shows each part of the whole.",
                )
            else:
                chosen = "bar"
                reason = f"Comparing the total {y} for each {x}: a bar chart makes the ranking easy to read."
        else:
            if ("share" in wanted or d <= 4) and d <= 8:
                chosen, reason = (
                    "pie",
                    f"{x} has only {d} groups, so a pie shows how the whole is split.",
                )
            else:
                chosen, reason = (
                    "bar",
                    f"Counting records for each {x}: a bar chart compares {d} groups clearly.",
                )
        if top_n:
            reason += f" There are {d} groups, so only the top {top_n} are shown."

    wished = spec.get("type")
    suitable = {
        "line": px["kind"] == "date",
        "pie": px["kind"] == "text" and px["distinct"] <= 8,
        "bar": px["kind"] in ("text", "time"),
        "histogram": px["kind"] == "number" and not py,
        "scatter": px["kind"] == "number" and bool(py),
        "box": px["kind"] == "number"
        or (px["kind"] == "text" and bool(py) and px["distinct"] <= 12),
        "violin": px["kind"] == "number"
        or (px["kind"] == "text" and bool(py) and px["distinct"] <= 12),
    }
    if wished and wished != chosen and suitable.get(wished):
        chosen, reason = wished, f"{wished.capitalize()} chart suits {x}" + (
            f" and {y}." if y else "."
        )
    title = spec.get("title") or (
        f"{y} by {x}"
        if y and chosen != "scatter"
        else (
            f"{y} vs {x}"
            if y
            else (
                f"Distribution of {x}"
                if chosen in ("histogram", "box", "violin")
                else f"Number of records by {x}"
            )
        )
    )
    return {
        "type": chosen,
        "x": x,
        "y": y,
        "title": str(title),
        "reason": reason,
        "top_n": top_n,
    }


def default_specs(profile: dict) -> list[dict]:
    """Sensible charts for any dataset, chosen from the column types."""
    cols = profile["columns"]
    nums = [c["name"] for c in cols if c["kind"] == "number" and not c.get("id_like")]
    dates = [c["name"] for c in cols if c["kind"] == "date"]
    cats = [
        c
        for c in cols
        if c["kind"] == "text" and not c.get("free_text") and 2 <= c["distinct"] <= 30
    ]
    cats.sort(
        key=lambda c: (
            (
                0
                if re.search(r"categor|type|status|class|segment|gender", c["name"])
                else 1
            ),
            c["distinct"],
        )
    )
    cat = cats[0]["name"] if cats else None
    specs: list[dict] = []
    if dates:
        specs.append({"x": dates[0], "y": nums[0] if nums else None})
    if cat and nums:
        specs.append({"x": cat, "y": nums[0]})
    if cat:
        specs.append({"x": cat, "y": None})
    if nums:
        specs.append({"x": nums[0], "y": None})
    if len(nums) >= 2:
        specs.append({"x": nums[0], "y": nums[1]})
    if len(cats) >= 2:
        specs.append({"x": cats[1]["name"], "y": None})
    return specs


def specs_from_mentions(mentioned: list[str], profile: dict) -> list[dict]:
    """Charts built from the columns the user talked about."""
    infos = [col_info(profile, m) for m in mentioned]
    nums = [i["name"] for i in infos if i and i["kind"] == "number"]
    dims = [i["name"] for i in infos if i and i["kind"] in ("text", "date", "time")]
    specs = [{"x": d, "y": nums[0] if nums else None} for d in dims[:2]]
    if len(nums) >= 2:
        specs.append({"x": nums[0], "y": nums[1]})
    elif nums and not dims:
        specs.append({"x": nums[0], "y": None})
    return specs


def chart_data(df: pd.DataFrame, chart: dict, profile: dict) -> list[dict]:
    t, x, y = chart["type"], chart["x"], chart.get("y")
    px = col_info(profile, x)
    if t == "histogram":
        return [{"x": float(v)} for v in df[x].dropna().tolist()[:20000]]
    if t == "scatter":
        sub = df[[x, y]].dropna().head(5000)
        return [
            {"x": float(a), "y": float(b)}
            for a, b in sub.itertuples(index=False, name=None)
        ]
    if t in ("box", "violin"):
        if y:
            sub = df[[x, y]].dropna()
            top = sub[x].astype(str).value_counts().head(12).index
            sub = sub[sub[x].astype(str).isin(top)].head(5000)
            return [
                {"x": str(a), "y": float(b)}
                for a, b in sub.itertuples(index=False, name=None)
            ]
        return [{"x": float(v)} for v in df[x].dropna().tolist()[:5000]]
    key = df[x].fillna("Missing").astype(str)
    if px and px["kind"] == "date" and px["distinct"] > 60:
        key = key.str[:7]  # many days: group by month
    grouped = df.groupby(key)[y].sum() if y else key.value_counts()
    if t == "line":
        grouped = grouped.sort_index().head(400)
    else:
        grouped = grouped.sort_values(ascending=False).head(
            chart.get("top_n") or (8 if t == "pie" else 30)
        )
    return [{"x": str(a), "y": float(b)} for a, b in grouped.items()]


def sse(event_type: str, **fields: Any) -> str:
    """One AG-UI style event, sent as a server-sent event."""
    payload = {"type": event_type, "timestamp": int(time.time() * 1000), **fields}
    return f"data: {json.dumps(payload, default=str)}\n\n"


def say(text: str) -> str:
    """The agent 'speaks': a small AG-UI text message."""
    mid = uuid.uuid4().hex[:8]
    out = [sse("TEXT_MESSAGE_START", messageId=mid, role="assistant")]
    for part in re.split(r"(?<=[.!?])\s+", text.strip()):
        if part:
            out.append(sse("TEXT_MESSAGE_CONTENT", messageId=mid, delta=part + " "))
    out.append(sse("TEXT_MESSAGE_END", messageId=mid))
    return "".join(out)


def dashboard_prompt(prompt: str, profile: dict, hints: list[str]) -> str:
    hint_text = "\n".join(f"- {h}" for h in hints) or "- (none)"
    return f"""You plan charts for a dataset dashboard.
Columns:
{schema_text(profile)}
Notes about the request:
{hint_text}
User request: {prompt}
Choose which columns to chart. Do not choose the chart type; another step decides that.
Return ONLY JSON: {{"title":"short title","charts":[{{"x":"column name","y":"numeric column name or null","title":"chart title"}}]}}
Rules: 1 to 4 charts. Use exact column names from the list. y must be a number column or null.
Never use a long-text column. The user may use different words than the column names; pick the column with the same meaning."""


@app.post("/agui/dashboard")
async def agui_dashboard(req: PromptRequest):
    meta = get_dataset(req.dataset_id)  # 404 before streaming starts
    prompt = req.prompt.strip()
    if not prompt:
        raise HTTPException(status_code=400, detail="Enter a dashboard request.")
    profile, table = meta["profile"], meta["table_name"]

    async def run():
        run_id = uuid.uuid4().hex
        yield sse("RUN_STARTED", threadId=req.dataset_id, runId=run_id)
        try:
            df = load_df(table)

            yield sse("STEP_STARTED", stepName="Reading your data")
            kinds = {}
            for c in profile["columns"]:
                kinds[c["kind"]] = kinds.get(c["kind"], 0) + 1
            kind_text = ", ".join(f"{n} {k}" for k, n in kinds.items())
            yield say(
                f"I found {len(df)} rows and {len(df.columns)} columns ({kind_text})."
            )
            yield sse("STEP_FINISHED", stepName="Reading your data")

            yield sse("STEP_STARTED", stepName="Understanding your words")
            hints = [
                h
                for h in build_hints(prompt, profile, table)
                if h.startswith("The word") or "data value" in h
            ]
            mentioned = columns_mentioned(prompt, profile)
            if hints:
                yield say(" ".join(hints[:4]))
            elif mentioned:
                yield say("You are asking about: " + ", ".join(mentioned) + ".")
            else:
                yield say(
                    "No specific columns were named, so I will pick the most useful ones."
                )
            yield sse("STEP_FINISHED", stepName="Understanding your words")

            yield sse("STEP_STARTED", stepName="Asking the AI which columns to chart")
            title, specs = None, []
            parsed = parse_json(
                await ask_llm(dashboard_prompt(prompt, profile, hints), json_mode=True)
            )
            if parsed and isinstance(parsed.get("charts"), list):
                title = parsed.get("title")
                for ch in parsed["charts"][:4]:
                    if not isinstance(ch, dict):
                        continue
                    xs = (
                        ch.get("x")
                        if col_info(profile, ch.get("x"))
                        else (
                            match_column(str(ch.get("x")), profile)
                            if ch.get("x")
                            else None
                        )
                    )
                    ys = None
                    if ch.get("y"):
                        ys = (
                            ch.get("y")
                            if col_info(profile, ch.get("y"))
                            else match_column(str(ch.get("y")), profile)
                        )
                    if xs:
                        specs.append({"x": xs, "y": ys, "title": ch.get("title")})
                yield say("The AI suggested " + str(len(specs)) + " chart(s).")
            else:
                specs = specs_from_mentions(mentioned, profile)
                yield say(
                    "The AI model did not answer, so I will plan the charts with my own rules."
                )
            yield sse("STEP_FINISHED", stepName="Asking the AI which columns to chart")

            yield sse("STEP_STARTED", stepName="Choosing the best chart type")
            decided, seen = [], set()
            for spec in specs + default_specs(profile):
                chart = decide_chart(spec, profile, prompt)
                if not chart:
                    continue
                sig = (chart["type"], chart["x"], chart["y"])
                if sig in seen:
                    continue
                seen.add(sig)
                decided.append(chart)
                if len(decided) >= (len(specs) if len(specs) >= 2 else 4):
                    break
            wanted = intents_of(prompt)
            decided.sort(key=lambda c: 0 if TYPE_INTENT.get(c["type"]) in wanted else 1)
            if not decided:
                raise ValueError("No column in this dataset can be charted.")
            for i, chart in enumerate(decided[:4], 1):
                yield say(f"Chart {i} is a {chart['type']} chart. {chart['reason']}")
            yield sse("STEP_FINISHED", stepName="Choosing the best chart type")

            yield sse("STEP_STARTED", stepName="Drawing the charts")
            yield sse(
                "CUSTOM",
                name="dashboard_title",
                value=str(title or "Dataset dashboard"),
            )
            for chart in decided[:4]:
                data = chart_data(df, chart, profile)
                yield sse("CUSTOM", name="chart", value={**chart, "data": data})
            yield sse(
                "STATE_SNAPSHOT",
                snapshot={
                    "title": str(title or "Dataset dashboard"),
                    "charts": len(decided[:4]),
                },
            )
            yield sse("STEP_FINISHED", stepName="Drawing the charts")
            yield sse("RUN_FINISHED", threadId=req.dataset_id, runId=run_id)
        except Exception as exc:  # noqa: BLE001
            print("AGENT ERROR:", repr(exc))
            yield sse("RUN_ERROR", message=str(exc))

    return StreamingResponse(
        run(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------------------------------------------------------------------------
# 8. AI analyst
# ---------------------------------------------------------------------------
GENERAL_QUESTION = re.compile(
    r"insight|summar|overview|trend|main|describe|explain|about this|tell me|analy[sz]e|finding|pattern|key",
    re.I,
)


@app.post("/api/analyst")
async def api_analyst(req: AnalystRequest):
    meta = get_dataset(req.dataset_id)
    question = req.prompt.strip()
    if not question:
        raise HTTPException(status_code=400, detail="Enter an analysis question.")
    profile = meta["profile"]
    df = load_df(meta["table_name"])
    facts = auto_insights(df, profile)

    sql_part, used_sql = "", None
    if not GENERAL_QUESTION.search(question):
        try:  # a specific question: get the exact numbers with SQL first
            res = await nl_to_sql(meta, question, max_attempts=2)
            used_sql = res["sql"]
            sql_part = f"\nExact query result ({len(res['df'])} rows, first 15 shown):\n{res['df'].head(15).to_string(index=False)}\n"
        except Exception as exc:  # noqa: BLE001
            print("ANALYST SQL SKIPPED:", repr(exc))

    history = ""
    for turn in req.history[-4:]:
        history += (
            f"Q: {str(turn.get('q', ''))[:200]}\nA: {str(turn.get('a', ''))[:300]}\n"
        )

    prompt = f"""You are a careful data analyst. Use ONLY the facts below. Never invent numbers.
Columns:
{schema_text(profile)}
Facts computed from the data:
{facts}
{sql_part}
Earlier conversation:
{history or '(none)'}
Question: {question}
Answer in short bullet points in plain words. If the facts are not enough, say so."""
    answer = await ask_llm(prompt, temperature=0.2)
    if not answer:
        answer = (
            "The AI model is not reachable, so here are the facts computed from your data:\n"
            + facts
        )
    return {"answer": answer, "sql": used_sql}


# ---------------------------------------------------------------------------
# 9. Routes: upload, dataset, SQL, health, frontend
# ---------------------------------------------------------------------------
@app.post("/api/upload")
async def api_upload(file: UploadFile = File(...)):
    filename = file.filename or "dataset"
    suffix = Path(filename).suffix.lower()
    if suffix not in {".csv", ".xlsx", ".xls"}:
        raise HTTPException(status_code=400, detail="Upload a CSV or Excel file.")
    content = await file.read()
    if not content:
        raise HTTPException(status_code=400, detail="The uploaded file is empty.")
    if len(content) > MAX_UPLOAD_MB * 1024 * 1024:
        raise HTTPException(
            status_code=400, detail=f"The file is larger than {MAX_UPLOAD_MB} MB."
        )
    repaired = 0
    try:
        if suffix == ".csv":
            df, repaired = read_csv_robust(content)
        else:
            df = pd.read_excel(BytesIO(content))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=f"Could not read file: {exc}")
    if df.empty or len(df.columns) == 0:
        raise HTTPException(
            status_code=400, detail="The dataset has no rows or columns."
        )

    df.columns = clean_columns(df.columns)
    df = df.dropna(how="all").reset_index(drop=True)
    df = normalise_dates(df)
    profile = build_profile(df)

    dataset_id = uuid.uuid4().hex[:12]
    table = "data_" + dataset_id
    try:
        with connect() as con:
            df.to_sql(table, con, if_exists="replace", index=False)
            con.execute(
                "INSERT INTO datasets(id, filename, table_name, rows_count, columns_json, profile_json) VALUES(?,?,?,?,?,?)",
                (
                    dataset_id,
                    filename,
                    table,
                    int(len(df)),
                    json.dumps(list(df.columns)),
                    json.dumps(profile),
                ),
            )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"Could not save dataset: {exc}")
    return {
        "success": True,
        "dataset_id": dataset_id,
        "filename": filename,
        "rows": int(len(df)),
        "columns": list(df.columns),
        "kinds": {c["name"]: c["kind"] for c in profile["columns"]},
        "repaired_lines": repaired,
        "preview": records(df.head(5)),
    }


@app.get("/api/dataset/{dataset_id}")
def api_dataset(dataset_id: str):
    meta = get_dataset(dataset_id)
    df = load_df(meta["table_name"])
    return {
        "dataset_id": dataset_id,
        "filename": meta["filename"],
        "rows": len(df),
        "columns": list(df.columns),
        "profile": meta["profile"],
        "preview": records(df.head(10)),
    }


@app.post("/api/sql")
async def api_sql(req: PromptRequest):
    meta = get_dataset(req.dataset_id)
    question = req.prompt.strip()
    if not question:
        raise HTTPException(status_code=400, detail="Enter a question.")
    res = await nl_to_sql(meta, question)
    df = res["df"]
    return {
        "sql": res["sql"],
        "columns": list(df.columns),
        "rows": records(df.head(200)),
        "row_count": int(len(df)),
        "attempts": res["attempts"],
        "notes": res["notes"],
    }


@app.get("/api/health")
async def api_health():
    base = OLLAMA_URL.split("/api/")[0]
    status = {
        "status": "healthy",
        "model": OLLAMA_MODEL,
        "ollama": False,
        "model_installed": False,
    }
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            r = await client.get(base + "/api/tags")
            names = [m.get("name", "") for m in r.json().get("models", [])]
            status["ollama"] = True
            status["model_installed"] = any(
                n == OLLAMA_MODEL or n.startswith(OLLAMA_MODEL + ":") for n in names
            )
    except Exception:  # noqa: BLE001
        pass
    return status


# Serve the web page from the same server (must be the LAST route).
if FRONTEND_DIR.exists():
    app.mount("/", StaticFiles(directory=str(FRONTEND_DIR), html=True), name="frontend")
