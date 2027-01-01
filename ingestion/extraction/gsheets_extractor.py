import logging
import os

import gspread
import pandas as pd
from dotenv import load_dotenv

from ingestion.sources import SHEETS

logger = logging.getLogger(__name__)


def get_gspread_client() -> gspread.Client:
    load_dotenv()
    client = gspread.service_account(
        filename=os.path.expanduser(os.environ["GOOGLE_SERVICE_ACCOUNT_KEY_PATH"]),
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
    )
    client.set_timeout(30)
    return client


def clean_headers(header: list[str]) -> list[str]:
    used = set()
    cleaned = []
    for position, raw in enumerate(header, start=1):
        name = raw.strip() or f"unnamed_{position}"
        final = name
        suffix = 2
        while final in used:
            final = f"{name}_{suffix}"
            suffix += 1
        used.add(final)
        if final != raw:
            logger.warning("Header %r renamed to %r", raw, final)
        cleaned.append(final)
    return cleaned


def extract_sheet(sheet_name: str, worksheet_title: str | None = None) -> pd.DataFrame:
    load_dotenv()
    spreadsheet = get_gspread_client().open_by_key(os.environ[SHEETS[sheet_name]])
    worksheet = (
        spreadsheet.worksheet(worksheet_title)
        if worksheet_title
        else spreadsheet.get_worksheet(0)
    )

    values = worksheet.get_all_values()
    if len(values) < 2:
        raise ValueError(f"Sheet {sheet_name!r} is empty")
    columns = clean_headers(values[0])
    if any(len(row) > len(columns) for row in values[1:]):
        raise ValueError(f"Sheet {sheet_name!r} has cells beyond the header")
    rows = [row + [""] * (len(columns) - len(row)) for row in values[1:]]
    return pd.DataFrame(rows, columns=columns)
