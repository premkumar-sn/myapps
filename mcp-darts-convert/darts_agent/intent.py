"""Intent detection: is this a code conversion request, and from/to which language?

POC scope: code conversion (DARTS Code to Code), plus modification requests on code converted
earlier in the same chat session ("now use window functions"), which go to the same DARTS run.
Everything else is politely declined so Genie Code can handle it itself.

Uses a Databricks-hosted LLM when LLM_ENDPOINT is set; falls back to keyword rules
(used in unit tests and if the endpoint is unavailable).
"""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass

from .config import Settings, get_logger

log = get_logger(__name__)

# Map: intent -> DARTS capability.
CAPABILITY_BY_INTENT = {
    "code_conversion": "code_to_code",
    "code_modification": "code_to_code",  # change to code converted earlier in this session
    # later: "spec_to_code", "code_to_spec", "code_to_test", "chat_to_code"
}
SUPPORTED_INTENTS = ("code_conversion", "code_modification")

LANG_ALIASES = {
    "pyspark": ["pyspark", "spark dataframe", "dataframe api", "spark python"],
    "sql": ["sql", "t-sql", "tsql", "ansi sql", "oracle sql", "pl/sql", "snowflake sql", "teradata"],
    "databricks_sql": ["databricks sql", "dbsql", "spark sql"],
    "python": ["python", "pandas"],
    "scala": ["scala"],
}

CONVERSION_VERBS = r"\b(convert|conversion|translate|migrate|port|rewrite|transform)\b"
MODIFICATION_VERBS = (
    r"\b(add|change|modify|update|use|rename|refactor|optimi[sz]e|fix|remove|replace|make|again|instead|"
    r"alias|improve|simplify|include|exclude|drop|switch|apply|tweak|adjust)\b"
)


@dataclass
class Intent:
    intent: str  # "code_conversion" | "code_modification" | "unsupported"
    capability: str | None
    source_language: str | None
    target_language: str | None
    reason: str

    def to_dict(self) -> dict:
        return asdict(self)


SYSTEM_PROMPT = """You route requests for a code-conversion service.
Return ONLY JSON: {"intent": "code_conversion" | "code_modification" | "unsupported",
 "source_language": str|null, "target_language": str|null, "reason": str}
"code_conversion" means the user wants existing code converted from one language/dialect
to another (e.g. SQL to PySpark, T-SQL to Databricks SQL, pandas to PySpark).
"code_modification" means the user wants changes to code that was converted EARLIER IN THIS
CONVERSATION (e.g. "use window functions", "add comments", "rename the columns"). Only possible
when the context says there is an earlier conversion.
Explaining, debugging, writing new code from scratch, or documenting code is "unsupported".
Normalise languages to lowercase short names, e.g. "sql", "pyspark", "databricks_sql", "python"."""


def _match_lang(text: str) -> str | None:
    for lang, aliases in LANG_ALIASES.items():
        if any(re.search(rf"\b{re.escape(a)}\b", text) for a in aliases):
            return lang
    return None


def rule_based_intent(
    request: str, source_language: str | None = None, target_language: str | None = None, has_previous: bool = False
) -> Intent:
    text = request.lower()
    is_conversion = bool(re.search(CONVERSION_VERBS, text)) or bool(re.search(r"\b\w+\s+(to|into)\s+pyspark\b", text))
    # "X to Y" pattern, e.g. "sql to pyspark"
    src, tgt = source_language, target_language
    m = re.search(r"([\w\-/ ]+?)\s+(?:to|into)\s+([\w\-/ ]+)", text)
    if m:
        src = src or _match_lang(m.group(1)[-20:])
        tgt = tgt or _match_lang(m.group(2)[:20])
    if is_conversion:
        return Intent("code_conversion", CAPABILITY_BY_INTENT["code_conversion"], src or "sql", tgt or "pyspark", "rule match")
    if has_previous and re.search(MODIFICATION_VERBS, text):
        return Intent("code_modification", CAPABILITY_BY_INTENT["code_modification"], src or "sql", tgt or "pyspark",
                      "rule match: change to earlier conversion")
    return Intent("unsupported", None, src, tgt, "not a code conversion request")


def _message_text(content) -> str:
    """Text of a chat model reply. Some endpoints (e.g. gpt-oss) return a list of content blocks,
    with reasoning blocks before the answer; keep only the text blocks."""
    if isinstance(content, str):
        return content
    parts = []
    for block in content or []:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict) and block.get("type") in (None, "text", "output_text"):
            parts.append(str(block.get("text", "")))
    return "".join(parts)


def classify_intent(
    request: str,
    source_language: str | None = None,
    target_language: str | None = None,
    settings: Settings | None = None,
    has_previous: bool = False,
) -> Intent:
    s = settings or Settings()
    if not s.llm_endpoint:
        return rule_based_intent(request, source_language, target_language, has_previous)
    try:
        from databricks_langchain import ChatDatabricks

        llm = ChatDatabricks(endpoint=s.llm_endpoint, temperature=0)
        context = ("Context: this conversation HAS an earlier conversion." if has_previous
                   else "Context: there is NO earlier conversion in this conversation.")
        msg = llm.invoke([("system", SYSTEM_PROMPT), ("user", f"{context}\nRequest: {request}")])
        raw = _message_text(msg.content)
        data = json.loads(raw[raw.find("{") : raw.rfind("}") + 1])
        intent = data.get("intent", "unsupported")
        if intent not in SUPPORTED_INTENTS:
            intent = "unsupported"
        if intent == "code_modification" and not has_previous:
            intent = "code_conversion"  # nothing earlier to modify; treat as a new conversion
        return Intent(
            intent=intent,
            capability=CAPABILITY_BY_INTENT.get(intent),
            source_language=source_language or data.get("source_language") or "sql",
            target_language=target_language or data.get("target_language") or "pyspark",
            reason=data.get("reason", "llm"),
        )
    except Exception:
        log.exception("LLM intent classification failed; falling back to rules")
        return rule_based_intent(request, source_language, target_language, has_previous)
