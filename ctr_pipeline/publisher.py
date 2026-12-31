from __future__ import annotations

IN_APP_SITE_ID = "85f751fd"
MISSING_PUBLISHER_KEY = "__missing__"


def publisher_key(site_id: str | None, app_id: str | None) -> str:
    if site_id is None or not str(site_id).strip():
        return MISSING_PUBLISHER_KEY
    site = str(site_id).strip()
    if site == IN_APP_SITE_ID:
        if app_id is None or not str(app_id).strip():
            return MISSING_PUBLISHER_KEY
        return f"app:{str(app_id).strip()}"
    return f"site:{site}"
