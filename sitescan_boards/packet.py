"""Meeting packets: agenda links that are the whole presentation (hundreds of MB).

The BAR-Large "agenda" in the Agenda Center is the meeting packet: a title slide per
application (address, BAR case, TMS, request) followed by the applicant's drawings. The
text parser can't read it (it takes drawing notes for addresses), and it is too big to
hold in memory, so poller.fetch_pdf refuses it. This module downloads it to a temporary
file, extracts text with pdftotext (poppler; pypdf if that is missing), splits it at the
title slides, and keeps from each submittal the lines that state the project: the
building-data block on the cover sheet (keys, units, square feet, parking), stories and
the submittal history.

  read_packet(url, session)       -> list[AgendaItem]
  parse_packet_pages(pages)       pure, used by tests
"""
from __future__ import annotations

import logging
import os
import re
import shutil
import subprocess
import tempfile

from sitescan_boards.parser import AgendaItem

logger = logging.getLogger("sitescan_boards.packet")

MAX_PACKET_BYTES = 1500 * 1024 * 1024
PDFTOTEXT_TIMEOUT = 600
DATA_LIMIT = 2500            # characters of submittal data kept per item

_HEADER_RE = re.compile(
    r"Agenda Item #(?P<num>\d+)[ \t]*\n[ \t]*(?P<addr>[^\n]+?)[ \t]*\n[ \t]*"
    r"(?P<case>[A-Z]{2,4}\d{4}-\d{4,7})[ \t]*\|[ \t]*TMS[ \t]*#[ \t]*(?P<tms>[\d \-,]+?)[ \t]*\n"
    r"(?P<rest>(?:(?!.*Agenda Item #)[^\n]*\n?){0,5})"
)
# A block of project data on a cover sheet, and the lines after it that hold it.
_DATA_HEAD_RE = re.compile(r"^(BUILDING|PROJECT|SITE|ZONING)\s+(DATA|SUMMARY|INFORMATION)\b|^UNIT MIX\b", re.I)
_DATA_LINES_AFTER = 14
# Lines that state the program wherever they are.
_PROGRAM_RE = re.compile(
    r"\b\d[\d,]*\s*(KEYS|GUESTROOMS|ROOMS|UNITS|DWELLING UNITS|CARS|PARKING SPACES|SPACES)\b"
    r"|\bTOTAL\b.*\b(SF|SQ\.?\s*FT|GSF|KEYS|UNITS|CARS|SPACES|ROOMS)\b"
    r"|\bPROPOSED\s+\(?\d+\)?[- ]STOR(Y|IES)\b|\(\d+\)\s*STORY\b"
    r"|\b(GUESTROOMS|DWELLING UNITS|BUILDING HEIGHT|GROSS (FLOOR )?AREA|GSF)\b",
    re.I,
)
_SHEET_RE = re.compile(r"^[A-Z]{1,2}-?\d{1,3}(\.\d+)?$")
_NOISE_RE = re.compile(r"\bCODES?\b|\bNFPA\b|\bICC\b|\bIBC\b|\bIEEC\b|\bSTANDARDS?\b|\(\d{3}\)|\d{3}[.-]\d{4}\b|^&$", re.I)
# Submittal and approval history ("BAR-L PRELIMINARY SUBMITTAL 23 MARCH 2026").
_HISTORY_RE = re.compile(r"\b(SUBMITTAL|MEETING|APPROVAL|REVIEW|DEFERRAL)\b.*\b(19|20)\d{2}\b|^(BZA|TRC|BAR)[-\w ]*\s+\d{2}/\d{2}/\d{4}$", re.I)


def _clean(line: str) -> str:
    return re.sub(r"\s+", " ", line).strip()


def submittal_data(text: str) -> list[str]:
    """The lines of a submittal that state the project, in order, without repeats."""
    lines = [_clean(l) for l in text.splitlines()]
    keep: list[str] = []
    seen: set[str] = set()

    def add(line: str) -> None:
        # Sheet numbers ("A-02"), code lists, phone numbers and title-block words carry no project data.
        if _SHEET_RE.match(line) or _NOISE_RE.search(line) or (" " not in line and not re.search(r"\d", line)):
            return
        if line and line.upper() not in seen and len(line) <= 160:
            seen.add(line.upper())
            keep.append(line)

    for i, line in enumerate(lines):
        if _DATA_HEAD_RE.search(line):
            for follow in lines[i:i + _DATA_LINES_AFTER + 1]:
                add(follow)
        elif _PROGRAM_RE.search(line) or _HISTORY_RE.search(line):
            add(line)
    return keep


def parse_packet_text(text: str) -> list[AgendaItem]:
    """Split packet text (pages joined) at the application title slides."""
    heads = list(_HEADER_RE.finditer(text))
    items: dict[int, AgendaItem] = {}
    for i, m in enumerate(heads):
        num = int(m.group("num"))
        if num in items:       # the title slide repeats; the first one has the details
            continue
        end = next((h.start() for h in heads[i + 1:] if int(h.group("num")) != num), len(text))
        rest = [_clean(l) for l in m.group("rest").splitlines() if _clean(l)]
        request = " ".join(l for l in rest if l.lower().startswith("requesting"))
        meta = rest[0] if rest else ""
        district = re.search(r"Council District (\d+)", meta)
        data = submittal_data(text[m.end():end])
        header = "\n".join([f"Agenda Item #{num}", _clean(m.group("addr")),
                            f"{m.group('case')} | TMS# {_clean(m.group('tms'))}", *rest])
        raw = header
        if data:
            raw += "\nApplicant's submittal (meeting packet):\n" + "\n".join(data)
        items[num] = AgendaItem(
            item_number=num,
            address=_clean(m.group("addr")),
            case_number=m.group("case"),
            tms=_clean(m.group("tms")),
            neighborhood=meta.split("|")[0].strip() or None,
            council_district=int(district.group(1)) if district else None,
            request_text=request,
            raw_text=raw[: len(header) + DATA_LIMIT],
        )
    return [items[k] for k in sorted(items)]


def parse_packet_pages(pages: list[str]) -> list[AgendaItem]:
    return parse_packet_text("\n".join(pages))


def packet_pages(path: str) -> list[str]:
    """Page texts of a PDF on disk: pdftotext when installed (fast on drawing sets), else pypdf."""
    if shutil.which("pdftotext"):
        out = subprocess.run(["pdftotext", "-raw", "-enc", "UTF-8", path, "-"], capture_output=True,
                             timeout=PDFTOTEXT_TIMEOUT, check=False)
        if out.returncode == 0 and out.stdout:
            return out.stdout.decode("utf-8", errors="ignore").split("\f")
        logger.warning("pdftotext failed (%s); falling back to pypdf", out.returncode)
    from pypdf import PdfReader
    return [(p.extract_text() or "") for p in PdfReader(path).pages]


def download(url: str, session, max_bytes: int = MAX_PACKET_BYTES) -> str:
    """Stream a PDF to a temporary file; the caller deletes it."""
    from sitescan_boards import config
    fd, path = tempfile.mkstemp(suffix=".pdf", prefix="packet-")
    size = 0
    try:
        with os.fdopen(fd, "wb") as f, session.get(url, timeout=config.HTTP_TIMEOUT, stream=True) as resp:
            resp.raise_for_status()
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                size += len(chunk)
                if size > max_bytes:
                    raise ValueError(f"{url} exceeds {max_bytes // 1_000_000} MB")
                f.write(chunk)
        with open(path, "rb") as f:
            if not f.read(5).startswith(b"%PDF"):
                raise ValueError(f"Response from {url} is not a PDF")
        return path
    except Exception:
        os.unlink(path)
        raise


def read_packet(url: str, session) -> list[AgendaItem]:
    path = download(url, session)
    try:
        items = parse_packet_pages(packet_pages(path))
    finally:
        os.unlink(path)
    logger.info("Packet %s: %d applications", url, len(items))
    return items
