import logging
import os

import gspread
import pandas as pd
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

SHEET_ENV_VARS = {
    "support_refunds_disputes": "GSHEET_SUPPORT_REFUNDS_DISPUTES_ID",
    "restaurant_commission_contracts": "GSHEET_RESTAURANT_COMMISSION_CONTRACTS_ID",
    "marketing_campaign_promos": "GSHEET_MARKETING_CAMPAIGN_PROMOS_ID",
    "courier_shifts_incentives": "GSHEET_COURIER_SHIFTS_INCENTIVES_ID",
}


def get_gspread_client() -> gspread.Client:
    load_dotenv()
    client = gspread.service_account(
        filename=os.path.expanduser(os.environ["GOOGLE_SERVICE_ACCOUNT_KEY_PATH"]),
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
    )
    client.set_timeout(30)  # for retries
    return client


def clean_headers(header: list[str]) -> list[str]:
    seen: dict[str, int] = {}
    cleaned = []
    for position, raw in enumerate(header, start=1):
        name = raw.strip() or f"unnamed_{position}"
        seen[name] = seen.get(name, 0) + 1
        final = name if seen[name] == 1 else f"{name}_{seen[name]}"
        if final != raw:
            logger.warning("Header %r renamed to %r", raw, final)
        cleaned.append(final)
    return cleaned


def extract_sheet(sheet_name: str, worksheet_title: str | None = None) -> pd.DataFrame:
    load_dotenv()
    spreadsheet = get_gspread_client().open_by_key(os.environ[SHEET_ENV_VARS[sheet_name]])
    worksheet = (
        spreadsheet.worksheet(worksheet_title) if worksheet_title else spreadsheet.get_worksheet(0)
    )

    values = worksheet.get_all_values()
    if not values:
        raise ValueError(f"Sheet {sheet_name!r} is empty")
    columns = clean_headers(values[0])
    rows = [(row + [""] * len(columns))[: len(columns)] for row in values[1:]]
    return pd.DataFrame(rows, columns=columns)
