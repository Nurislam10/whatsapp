"""Read the text of documents received on WhatsApp, with a local cache.

Supported: PDF, Word (.docx), Excel (.xlsx/.xlsm), PowerPoint (.pptx) and
plain text (.txt, .csv, .md, .json, .html, .xml). Everything runs on this
server with free libraries; nothing is sent to any outside service.

Each file is processed once: the extracted text is stored in
whatsapp-bridge/store/documents.db keyed by (chat_jid, message_id), and later
requests are answered from there. Extraction runs in a separate process with
a time and memory limit, so a broken or huge file can't hang the MCP server.

A scanned PDF has no text layer. Its pages can be rendered to pictures
(needs pypdfium2) so the reader can look at them directly.

CLI:
    python3 documents.py --extract FILE   # print the extracted text (no cache)
    python3 documents.py --stats          # how many documents are cached
"""
import io
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import zipfile
from typing import Any, Dict, List, Optional, Tuple

STORE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "whatsapp-bridge", "store")
CACHE_DB_PATH = os.environ.get("WA_DOCUMENTS_DB", os.path.join(STORE_DIR, "documents.db"))

MAX_FILE_BYTES = 100 * 1024 * 1024      # files above this are not opened
MAX_UNZIPPED_BYTES = 600 * 1024 * 1024  # zip-bomb guard for docx/xlsx/pptx
MAX_TEXT_CHARS = 2_000_000              # text kept per document
MAX_PDF_PAGES = 1000
MAX_SHEET_ROWS = 5000                   # rows read per Excel sheet
EXTRACT_TIMEOUT_S = 180
EXTRACT_MEMORY_BYTES = 1536 * 1024 * 1024

TEXT_EXTENSIONS = {".txt", ".csv", ".tsv", ".md", ".json", ".html", ".htm", ".xml", ".log", ".srt", ".vtt"}
OLD_OFFICE = {".doc": "Word 97-2003 (.doc)", ".xls": "Excel 97-2003 (.xls)", ".ppt": "PowerPoint 97-2003 (.ppt)"}
SUPPORTED = {".pdf", ".docx", ".docm", ".xlsx", ".xlsm", ".pptx", ".pptm"} | TEXT_EXTENSIONS

_locks: Dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def _lock_for(key: str) -> threading.Lock:
    with _locks_guard:
        if key not in _locks:
            _locks[key] = threading.Lock()
        return _locks[key]


# ---------------------------------------------------------------- cache

def _db() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(CACHE_DB_PATH), exist_ok=True)
    conn = sqlite3.connect(CACHE_DB_PATH, timeout=10)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS documents (
            chat_jid   TEXT NOT NULL,
            message_id TEXT NOT NULL,
            filename   TEXT,
            kind       TEXT NOT NULL,
            status     TEXT NOT NULL,   -- ok | no_text
            units      INTEGER,         -- pages, slides or sheets
            text       TEXT NOT NULL,
            size_bytes INTEGER,
            created_at TEXT NOT NULL,
            PRIMARY KEY (chat_jid, message_id)
        )"""
    )
    return conn


def get_cached(chat_jid: str, message_id: str) -> Optional[Dict[str, Any]]:
    """Return the stored extraction, or None. Never opens the file."""
    if not os.path.exists(CACHE_DB_PATH):
        return None
    try:
        conn = sqlite3.connect(CACHE_DB_PATH, timeout=5)
        try:
            row = conn.execute(
                "SELECT filename, kind, status, units, text, size_bytes FROM documents "
                "WHERE chat_jid = ? AND message_id = ?",
                (chat_jid, message_id),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None
    if not row:
        return None
    return {"filename": row[0], "kind": row[1], "status": row[2], "units": row[3],
            "text": row[4], "size_bytes": row[5]}


def cached_length(chat_jid: str, message_id: str) -> Optional[int]:
    """Length of the stored text (for list_messages), or None."""
    if not os.path.exists(CACHE_DB_PATH):
        return None
    try:
        conn = sqlite3.connect(CACHE_DB_PATH, timeout=5)
        try:
            row = conn.execute(
                "SELECT length(text), status FROM documents WHERE chat_jid = ? AND message_id = ?",
                (chat_jid, message_id),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None
    if not row:
        return None
    return row[0] if row[1] == "ok" else 0


def _save(chat_jid: str, message_id: str, filename: str, result: Dict[str, Any], size: int) -> None:
    conn = _db()
    try:
        conn.execute(
            "INSERT OR REPLACE INTO documents (chat_jid, message_id, filename, kind, status, units, text, "
            "size_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (chat_jid, message_id, filename, result["kind"], result["status"], result.get("units"),
             result["text"], size, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
        )
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------- extractors
# These run inside the child process started by _extract_isolated().

def _check_zip(path: str) -> None:
    with zipfile.ZipFile(path) as z:
        total = sum(i.file_size for i in z.infolist())
    if total > MAX_UNZIPPED_BYTES:
        raise ValueError("file unpacks to more than 600 MB, not opened")


def _pdf(path: str) -> Tuple[str, int]:
    from pypdf import PdfReader
    reader = PdfReader(path)
    if reader.is_encrypted:
        try:
            reader.decrypt("")
        except Exception:
            raise ValueError("PDF is password-protected")
    parts, n = [], len(reader.pages)
    for i, page in enumerate(reader.pages[:MAX_PDF_PAGES], start=1):
        try:
            t = page.extract_text() or ""
        except Exception:
            t = ""
        parts.append(f"--- page {i} ---\n{t.strip()}")
    if n > MAX_PDF_PAGES:
        parts.append(f"--- only the first {MAX_PDF_PAGES} of {n} pages were read ---")
    return "\n\n".join(parts), n


def _docx_table(table) -> str:
    rows = []
    for row in table.rows:
        cells, last = [], None
        for c in row.cells:
            # merged cells repeat the same object; print them once
            if c._tc is last:
                continue
            last = c._tc
            cells.append(" ".join(c.text.split()))
        rows.append(" | ".join(cells))
    return "\n".join(rows)


def _docx(path: str) -> Tuple[str, int]:
    _check_zip(path)
    import docx
    from docx.table import Table
    from docx.text.paragraph import Paragraph
    d = docx.Document(path)
    parts: List[str] = []
    for block in d.element.body.iterchildren():
        tag = block.tag.rsplit("}", 1)[-1]
        if tag == "p":
            t = Paragraph(block, d).text.strip()
            if t:
                parts.append(t)
        elif tag == "tbl":
            parts.append("[table]\n" + _docx_table(Table(block, d)))
    for s in d.sections:
        for label, hf in (("header", s.header), ("footer", s.footer)):
            try:
                t = "\n".join(p.text for p in hf.paragraphs if p.text.strip())
            except Exception:
                t = ""
            if t and f"[{label}] {t}" not in parts:
                parts.append(f"[{label}] {t}")
    return "\n".join(parts), 0


def _cell(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    if hasattr(v, "isoformat"):
        return v.isoformat(sep=" ") if hasattr(v, "hour") else v.isoformat()
    return " ".join(str(v).split())


def _xlsx(path: str) -> Tuple[str, int]:
    _check_zip(path)
    import openpyxl
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    parts: List[str] = []
    try:
        for ws in wb.worksheets:
            rows, count = [], 0
            for row in ws.iter_rows(values_only=True):
                cells = [_cell(v) for v in row]
                while cells and cells[-1] == "":
                    cells.pop()
                if not cells:
                    continue
                count += 1
                if count > MAX_SHEET_ROWS:
                    rows.append(f"... more rows not shown (only the first {MAX_SHEET_ROWS} were read)")
                    break
                rows.append("\t".join(cells))
            parts.append(f"--- sheet: {ws.title} ({min(count, MAX_SHEET_ROWS)} rows) ---\n" + "\n".join(rows))
        return "\n\n".join(parts), len(wb.worksheets)
    finally:
        wb.close()


def _pptx_shape_text(shape, out: List[str]) -> None:
    if getattr(shape, "shape_type", None) == 6 and hasattr(shape, "shapes"):  # group
        for s in shape.shapes:
            _pptx_shape_text(s, out)
        return
    if getattr(shape, "has_table", False) and shape.has_table:
        rows = []
        for r in shape.table.rows:
            rows.append(" | ".join(" ".join(c.text.split()) for c in r.cells))
        out.append("[table]\n" + "\n".join(rows))
        return
    if getattr(shape, "has_text_frame", False) and shape.has_text_frame:
        t = "\n".join(p.text for p in shape.text_frame.paragraphs if p.text.strip())
        if t.strip():
            out.append(t.strip())


def _pptx(path: str) -> Tuple[str, int]:
    _check_zip(path)
    from pptx import Presentation
    prs = Presentation(path)
    parts: List[str] = []
    for i, slide in enumerate(prs.slides, start=1):
        lines: List[str] = []
        for shape in slide.shapes:
            _pptx_shape_text(shape, lines)
        notes = ""
        if slide.has_notes_slide:
            notes = (slide.notes_slide.notes_text_frame.text or "").strip() if slide.notes_slide.notes_text_frame else ""
        block = f"--- slide {i} ---\n" + ("\n".join(lines) if lines else "(no text on this slide, pictures only)")
        if notes:
            block += f"\n[speaker notes] {notes}"
        parts.append(block)
    return "\n\n".join(parts), len(prs.slides)


def _plain(path: str) -> Tuple[str, int]:
    with open(path, "rb") as f:
        raw = f.read(MAX_TEXT_CHARS * 2)
    for enc in ("utf-8-sig", "cp1251", "latin-1"):
        try:
            return raw.decode(enc), 0
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", "replace"), 0


def extract(path: str) -> Dict[str, Any]:
    """Extract text from one file. Returns {kind, status, units, text}."""
    ext = os.path.splitext(path)[1].lower()
    if ext == ".pdf":
        text, units = _pdf(path)
        kind = "pdf"
        letters = sum(1 for ch in text if ch.isalnum()) - sum(len(str(i)) for i in range(1, units + 1))
        status = "ok" if letters >= max(30, 15 * min(units, 50)) else "no_text"
    elif ext in (".docx", ".docm"):
        text, units = _docx(path)
        kind, status = "docx", "ok"
    elif ext in (".xlsx", ".xlsm"):
        text, units = _xlsx(path)
        kind, status = "xlsx", "ok"
    elif ext in (".pptx", ".pptm"):
        text, units = _pptx(path)
        kind, status = "pptx", "ok"
    elif ext in TEXT_EXTENSIONS:
        text, units = _plain(path)
        kind, status = "text", "ok"
    else:
        raise ValueError(f"unsupported file type {ext or '(none)'}")
    if status == "ok" and not text.strip():
        status = "no_text"
    if len(text) > MAX_TEXT_CHARS:
        text = text[:MAX_TEXT_CHARS] + "\n... (text cut at 2,000,000 characters)"
    return {"kind": kind, "status": status, "units": units, "text": text}


def _limit_child() -> None:
    try:
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (EXTRACT_MEMORY_BYTES, EXTRACT_MEMORY_BYTES))
        resource.setrlimit(resource.RLIMIT_CPU, (EXTRACT_TIMEOUT_S, EXTRACT_TIMEOUT_S + 5))
    except Exception:
        pass


def _extract_isolated(path: str) -> Dict[str, Any]:
    """Run extract() in a child process so a bad file can't hang or crash the server."""
    try:
        proc = subprocess.run(
            [sys.executable, os.path.abspath(__file__), "--extract-json", path],
            capture_output=True, timeout=EXTRACT_TIMEOUT_S, preexec_fn=_limit_child,
        )
    except subprocess.TimeoutExpired:
        return {"error": f"reading the file took longer than {EXTRACT_TIMEOUT_S} s"}
    try:
        return json.loads(proc.stdout.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        err = proc.stderr.decode("utf-8", "replace").strip().splitlines()
        return {"error": ("reader crashed: " + (err[-1] if err else f"exit code {proc.returncode}"))[:300]}


# ---------------------------------------------------------------- public API

def read_file(chat_jid: str, message_id: str, path: str, filename: str) -> Dict[str, Any]:
    """Extract (once) and cache. Returns the cache record or {"error": ...}."""
    cached = get_cached(chat_jid, message_id)
    if cached is not None:
        cached["cached"] = True
        return cached
    with _lock_for(f"{chat_jid}|{message_id}"):
        cached = get_cached(chat_jid, message_id)
        if cached is not None:
            cached["cached"] = True
            return cached
        name = filename or os.path.basename(path)
        ext = os.path.splitext(path)[1].lower() or os.path.splitext(name)[1].lower()
        if ext in OLD_OFFICE:
            return {"error": f"{OLD_OFFICE[ext]} is an old format that can't be read here; "
                             f"ask the sender for .docx/.xlsx/.pptx or PDF"}
        if ext not in SUPPORTED:
            return {"error": f"this file type ({ext or 'unknown'}) can't be read as text"}
        try:
            size = os.path.getsize(path)
        except OSError:
            return {"error": "file not found on the server"}
        if size == 0:
            return {"error": "file is empty or was not downloaded"}
        if size > MAX_FILE_BYTES:
            return {"error": "file is larger than 100 MB, not opened"}
        result = _extract_isolated(path)
        if "error" in result:
            return result  # not cached: may be a missing library or a temporary problem
        _save(chat_jid, message_id, name, result, size)
        result.update({"filename": name, "size_bytes": size, "cached": False})
        return result


def render_pdf_pages(path: str, first_page: int, count: int) -> List[bytes]:
    """Render PDF pages (1-based) to PNG bytes. Needs pypdfium2."""
    import pypdfium2 as pdfium
    pdf = pdfium.PdfDocument(path)
    try:
        out = []
        last = min(len(pdf), first_page - 1 + count)
        for i in range(first_page - 1, last):
            page = pdf[i]
            w, h = page.get_size()
            scale = min(2.0, 1600 / max(w, h, 1))  # long side about 1600 px
            img = page.render(scale=scale).to_pil()
            if img.mode != "RGB":
                img = img.convert("RGB")
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=80)
            out.append(buf.getvalue())
            page.close()
        return out
    finally:
        pdf.close()


def pdf_page_count(path: str) -> int:
    import pypdfium2 as pdfium
    pdf = pdfium.PdfDocument(path)
    try:
        return len(pdf)
    finally:
        pdf.close()


def _stats() -> int:
    if not os.path.exists(CACHE_DB_PATH):
        print("No documents read yet")
        return 0
    conn = sqlite3.connect(CACHE_DB_PATH)
    n, size = conn.execute("SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM documents").fetchone()
    by_kind = conn.execute("SELECT kind, status, COUNT(*) FROM documents GROUP BY 1, 2 ORDER BY 3 DESC").fetchall()
    conn.close()
    print(f"Documents read: {n} ({size / 1024 / 1024:.1f} MB)")
    for kind, status, count in by_kind:
        print(f"  {kind} {status}: {count}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--extract-json":
        try:
            r = extract(sys.argv[2])
        except ImportError as e:
            r = {"error": f"library missing on the server: {e.name or e}"}
        except Exception as e:  # report, don't crash
            r = {"error": f"could not read the file: {type(e).__name__}: {e}"[:300]}
        sys.stdout.write(json.dumps(r, ensure_ascii=False))
        sys.exit(0)
    if len(sys.argv) == 3 and sys.argv[1] == "--extract":
        r = _extract_isolated(sys.argv[2])
        if "error" in r:
            print("Error:", r["error"])
            sys.exit(1)
        print(f"[{r['kind']}, {r['status']}, units={r['units']}, {len(r['text'])} chars]")
        print(r["text"][:5000])
        sys.exit(0)
    if "--stats" in sys.argv:
        sys.exit(_stats())
    print(__doc__)
