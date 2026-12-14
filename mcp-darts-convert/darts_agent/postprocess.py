"""Task 2: post-processing of the DARTS response (happy path).

In the Unity Catalog Volume (DARTS_VOLUME_PATH), per DARTS run and per turn (tool call) on that run:
  <volume>/<run_id>/session_metadata.json               run_id, chat session id, latest status
  <volume>/<run_id>/<request_id>/status_response.json   the get_status response of this turn
  <volume>/<run_id>/<request_id>/response.zip           the zip DARTS returned (offered for download)
  <volume>/<run_id>/<request_id>/extracted/...          the zip, extracted
  <volume>/<run_id>/<request_id>/final_response.json    the structured response sent to Genie Code

A follow-up on the same run gets its own <request_id> folder, so earlier results are kept.
Nothing is written to workspace folders. Python files are syntax-checked with compile()
(never executed).
"""
from __future__ import annotations

import io
import json
import os
import posixpath
import zipfile
from dataclasses import dataclass, field
from typing import Any

from .config import get_logger

log = get_logger(__name__)

ZIP_NAME = "response.zip"
METADATA_NAME = "session_metadata.json"
STATUS_RESPONSE_NAME = "status_response.json"
FINAL_RESPONSE_NAME = "final_response.json"
EXTRACT_DIR = "extracted"


@dataclass
class ConvertedFile:
    path: str  # path inside the zip
    content: str
    language: str
    syntax_ok: bool
    syntax_error: str | None = None
    file_name: str = ""
    file_type: str = ""
    size_bytes: int = 0
    volume_path: str | None = None


@dataclass
class PostProcessResult:
    files: list[ConvertedFile] = field(default_factory=list)
    artifacts: dict[str, Any] = field(default_factory=dict)

    @property
    def all_syntax_ok(self) -> bool:
        return all(f.syntax_ok for f in self.files)


class VolumeStore:
    """Reads/writes files in a Unity Catalog Volume.

    Uses the local filesystem when the Volume is mounted (notebooks, clusters, tests) and the
    Databricks Files API otherwise (Databricks Apps).
    """

    def __init__(self, root: str, workspace_client: Any = None, local: bool | None = None):
        self.root = root.rstrip("/")
        self._w = workspace_client
        self.local = os.path.isdir(self.root) if local is None else local

    @property
    def w(self):
        if self._w is None:
            from databricks.sdk import WorkspaceClient

            self._w = WorkspaceClient()
        return self._w

    def path(self, *parts: str) -> str:
        return posixpath.join(self.root, *parts)

    def write(self, path: str, data: bytes) -> str:
        if self.local:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(data)
        else:
            self.w.files.upload(path, io.BytesIO(data), overwrite=True)  # creates parent directories
        return path

    def write_json(self, path: str, obj: Any) -> str:
        return self.write(path, json.dumps(obj, indent=4, default=str).encode())

    def read(self, path: str) -> bytes:
        if self.local:
            with open(path, "rb") as f:
                return f.read()
        return self.w.files.download(path).contents.read()


def _safe_member(name: str) -> str | None:
    """Zip entry -> safe relative path, or None for directories / unsafe entries."""
    norm = name.replace("\\", "/")
    if norm.endswith("/") or norm.startswith("/") or (len(norm) > 1 and norm[1] == ":"):
        return None
    parts = [p for p in norm.split("/") if p not in ("", ".")]
    if not parts or ".." in parts:
        return None
    return "/".join(parts)


def unzip_result(zip_bytes: bytes) -> list[ConvertedFile]:
    out: list[ConvertedFile] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        for name in z.namelist():
            rel = _safe_member(name)
            if rel is None:
                if not name.endswith("/"):
                    log.warning(f"skipping unsafe zip entry {name!r}")
                continue
            raw = z.read(name)
            text = raw.decode("utf-8", errors="replace")
            ext = posixpath.splitext(rel)[1].lower()
            lang = "python" if ext == ".py" else "sql" if ext == ".sql" else "text"
            ok, err = True, None
            if lang == "python":
                try:
                    compile(text, rel, "exec")
                except SyntaxError as exc:
                    ok, err = False, f"line {exc.lineno}: {exc.msg}"
            out.append(ConvertedFile(rel, text, lang, ok, err, posixpath.basename(rel), ext, len(raw)))
    return out


def postprocess(zip_bytes: bytes, store: VolumeStore | None = None, folder: str | None = None) -> PostProcessResult:
    """Unzip + syntax check; with a Volume store and folder, save the zip and the extracted files there."""
    if not zipfile.is_zipfile(io.BytesIO(zip_bytes)):
        raise ValueError("DARTS result is not a valid zip file")
    files = unzip_result(zip_bytes)
    if store is None or not folder:
        return PostProcessResult(files=files)

    extract_dir = posixpath.join(folder, EXTRACT_DIR)
    zip_path = store.write(posixpath.join(folder, ZIP_NAME), zip_bytes)
    for f in files:
        f.volume_path = store.write(posixpath.join(extract_dir, f.path), f.content.encode())
    log.info(f"stored result in {folder} ({len(files)} file(s))")
    return PostProcessResult(files=files, artifacts={"zip_file": zip_path, "extraction_directory": extract_dir})
