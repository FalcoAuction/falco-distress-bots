"""Parse Holmes' published foreclosure sale cards, never verified title owners."""
from __future__ import annotations

import re
from datetime import date, datetime

from bs4 import BeautifulSoup

from ._fl_north_sales import _amount, _dedup, _parties, _text

SOURCE_URL = "https://holmesclerk.com/courts/foreclosures-tax-deeds/foreclosures/"
_CASE = re.compile(r"^(\d{2}-\d+\s+CA)\s*[-\u2013\u2014\ufffd]\s*(.+)$", re.I)
_LABELS = {"SALE DATE", "FINAL JUDGMENT AMOUNT", "PARCEL ID", "PROPERTY ADDRESS", "STATUS"}


def parse_holmes(html: str, today: date) -> list[dict]:
    """Keep past/cancelled rows; the caller applies current-sale eligibility."""
    if not isinstance(today, date):
        raise TypeError("today must be a date")
    soup = BeautifulSoup(html, "html.parser")
    article = soup.find("article", id="content")
    if article is None:
        raise ValueError("Missing Holmes content article")
    heading = article.find("h2", id="upcoming-foreclosure-sales")
    if heading is None:
        raise ValueError("Missing Holmes sale-list heading")
    sections = list(heading.find_next_siblings())
    if not sections:
        raise ValueError("Empty Holmes sale-list section")
    update = re.fullmatch(r"UPDATED:\s*(\d{1,2}/\d{1,2}/\d{4})", _text(sections[0].get_text()), re.I)
    if not update:
        raise ValueError("Missing Holmes report update date")
    report_date = datetime.strptime(update[1], "%m/%d/%Y").date().isoformat()
    records = []
    current = None
    fields = {}

    def finish():
        if current is None:
            return
        if not {"SALE DATE", "FINAL JUDGMENT AMOUNT", "PARCEL ID", "PROPERTY ADDRESS"} <= fields.keys():
            raise ValueError("Missing Holmes sale field")
        raw_date = fields["SALE DATE"]
        status = fields.get("STATUS", "SCHEDULED").upper()
        cancel = re.fullmatch(r"(.+?)\s*[-(]\s*(CANCELLED|CANCELED)\)?", raw_date, re.I)
        if cancel:
            raw_date = cancel[1]
            status = "CANCELLED"
        if status not in {"SCHEDULED", "CANCELLED", "CANCELED"}:
            raise ValueError("Unrecognized Holmes sale status")
        # The official December 2026 publication misspells this month twice.
        normalized_date = re.sub(r"^DECEMEBER\b", "DECEMBER", raw_date, flags=re.I)
        sale_date = datetime.strptime(normalized_date, "%B %d, %Y").date().isoformat()
        parcel = fields["PARCEL ID"]
        if not re.fullmatch(r"\d{4}\.\d{2}-\d{3}-\d{3}-\d{3}\.\d{3}", parcel):
            raise ValueError("Unrecognized Holmes parcel ID")
        address = fields["PROPERTY ADDRESS"]
        if not re.match(r"\d+\s+", address) or not re.search(r"\bFL\s+\d{5}(?:-\d{4})?$", address):
            raise ValueError("Unrecognized Holmes explicit property address")
        parties = current[2]
        plaintiff, owners, roles_known = _parties(re.sub(r"\bUKNOWN\b", "UNKNOWN", parties, flags=re.I))
        if not roles_known:
            raise ValueError("Missing Holmes plaintiff/defendant delimiter")
        records.append({
            "case_number": _text(current[1]).upper(), "owners": owners, "plaintiff": plaintiff,
            "sale_date": sale_date, "status": "cancelled" if status != "SCHEDULED" else "scheduled",
            "judgment_amount": _amount(fields["FINAL JUDGMENT AMOUNT"]),
            "property_address": address, "parcel_id": parcel,
            "source_url": SOURCE_URL, "source_county": "Holmes", "kind": "foreclosure_sale",
            "case_type": "Foreclosure sale", "distress_type": "FORECLOSURE", "occupancy": "unknown",
            "parties_raw": parties, "party_roles_verified": True,
            "owner_candidates_only": True, "subject_property_verified": False,
            "source_report_date": report_date, "sale_date_raw": fields["SALE DATE"],
        })

    for section in sections[1:]:
        text = _text(section.get_text(" ", strip=True))
        if not text:
            continue
        if section.name == "h2":
            finish()
            current = _CASE.fullmatch(text)
            fields = {}
            if current is None:
                raise ValueError("Unrecognized Holmes sale heading")
        elif section.name == "ul" and current is not None:
            for item in section.find_all("li", recursive=False):
                label, separator, value = _text(item.get_text(" ", strip=True)).partition(":")
                label, value = label.upper().strip(), value.strip()
                if not separator or label not in _LABELS or label in fields or not value:
                    raise ValueError("Unrecognized or duplicate Holmes sale field")
                fields[label] = value
        elif current is None and re.fullmatch(r"There are no foreclosure sales available at this time\.", text, re.I):
            if len(sections) != 2:
                raise ValueError("Contradictory Holmes empty-list message")
            return []
        else:
            raise ValueError("Unrecognized Holmes sale-list layout")
    finish()
    if not records:
        raise ValueError("No recognizable Holmes sale cards")
    return _dedup(records)
