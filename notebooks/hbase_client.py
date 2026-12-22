import base64
import os
from urllib.parse import quote, urlparse

import pandas as pd
import requests


def _b64(value: str | bytes) -> str:
    raw = value.encode("utf-8") if isinstance(value, str) else value
    return base64.b64encode(raw).decode("ascii")


def _unb64(value: str) -> str:
    return base64.b64decode(value).decode("utf-8")


def _prefix_end_row(prefix: str) -> bytes | None:
    """Return the exclusive upper bound for a lexicographical prefix scan."""
    raw = bytearray(prefix.encode("utf-8"))
    while raw and raw[-1] == 0xFF:
        raw.pop()
    if not raw:
        return None
    raw[-1] += 1
    return bytes(raw)


def _decode_rows(payload: dict, include_family: bool = False) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for row in payload.get("Row", []):
        rk = _unb64(row["key"])
        bucket = out.setdefault(rk, {})
        for cell in row.get("Cell", []):
            col = _unb64(cell["column"])
            name = col if include_family else col.split(":", 1)[-1]
            bucket[name] = _unb64(cell["$"])
    return out


class HBaseClient:
    def __init__(self, base_url: str | None = None, timeout: int = 30):
        # Defaults to the Docker service URL; use http://localhost:8085 from the host.
        url = base_url or os.environ.get("HBASE_REST_URL", "http://hbase:8080")
        self.base_url = url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/json"})

    def version(self) -> str:
        resp = self.session.get(
            f"{self.base_url}/version/cluster",
            headers={"Accept": "text/plain"},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.text.strip()

    def list_tables(self) -> list[str]:
        resp = self.session.get(f"{self.base_url}/", timeout=self.timeout)
        resp.raise_for_status()
        return [t["name"] for t in resp.json().get("table", [])]

    def get_row(
        self,
        table: str,
        row_key: str,
        columns: list[str] | None = None,
        include_family: bool = False,
    ) -> dict[str, str] | None:
        """Single-row lookup (returns None if the key does not exist)."""
        path = f"/{quote(table, safe='')}/{quote(row_key, safe='')}"
        if columns:
            path += "/" + ",".join(quote(c, safe=":") for c in columns)
        resp = self.session.get(f"{self.base_url}{path}", timeout=self.timeout)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        decoded = _decode_rows(resp.json(), include_family=include_family)
        return decoded.get(row_key)

    def scan(
        self,
        table: str,
        start_row: str | bytes | None = None,
        end_row: str | bytes | None = None,
        prefix: str | None = None,
        columns: list[str] | None = None,
        batch_size: int = 5000,
        limit: int | None = None,
        include_family: bool = False,
    ) -> pd.DataFrame:
        """Range or prefix scan using HBase's stateful REST scanner."""
        if prefix is not None:
            start_row = prefix
            end_row = _prefix_end_row(prefix)

        body: dict = {"batch": batch_size, "caching": 500}
        if start_row is not None:
            body["startRow"] = _b64(start_row)
        if end_row is not None:
            body["endRow"] = _b64(end_row)
        if columns:
            body["column"] = [_b64(c) for c in columns]

        create_url = f"{self.base_url}/{quote(table, safe='')}/scanner"
        resp = self.session.put(create_url, json=body, timeout=self.timeout)
        resp.raise_for_status()

        # Rewrite Location host so scans work both inside Docker and via localhost:8085.
        scanner_path = urlparse(resp.headers["Location"]).path
        scanner_url = f"{self.base_url}{scanner_path}"

        rows_by_key: dict[str, dict[str, str]] = {}
        try:
            while True:
                batch_resp = self.session.get(scanner_url, timeout=self.timeout)
                if batch_resp.status_code == 204:
                    break
                batch_resp.raise_for_status()
                for rk, cells in _decode_rows(batch_resp.json(), include_family).items():
                    # Merge because HBase may split a wide row across scanner batches.
                    rows_by_key.setdefault(rk, {}).update(cells)
                if limit is not None and len(rows_by_key) > limit:
                    break
        finally:
            self.session.delete(scanner_url, timeout=self.timeout)

        if not rows_by_key:
            return pd.DataFrame()

        items = list(rows_by_key.items())
        if limit is not None:
            items = items[:limit]
        records = [{"row_key": rk, **cells} for rk, cells in items]
        return pd.DataFrame(records)

    # --- Domain loaders matching build_views.py ---

    def load_daily_view(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        columns: list[str] | None = None,
    ) -> pd.DataFrame:
        """Dates accept 'YYYY-MM-DD' or 'YYYYMMDD' (both ends inclusive)."""
        s = start_date.replace("-", "") if start_date else None
        e = _prefix_end_row(end_date.replace("-", "")) if end_date else None
        df = self.scan("daily_view", start_row=s, end_row=e, columns=columns)
        if df.empty:
            return df
        df["date"] = pd.to_datetime(df["row_key"], format="%Y%m%d")
        string_cols = {"row_key", "date", "source"}
        for col in df.columns:
            if col not in string_cols:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df.set_index("date").sort_index()

    def load_correlations(
        self,
        pair: str,
        asset: str,
        window: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """Prefix scan for a single (pair, asset, window), e.g. ('BTC-USD', 'SPY', '52w')."""
        base_prefix = f"{pair}#{asset}#{window}#"
        if start_date or end_date:
            s = base_prefix + (start_date.replace("-", "") if start_date else "")
            e = (
                _prefix_end_row(base_prefix + end_date.replace("-", ""))
                if end_date
                else _prefix_end_row(base_prefix)
            )
            df = self.scan("correlations", start_row=s, end_row=e)
        else:
            df = self.scan("correlations", prefix=base_prefix)
        if df.empty:
            return df
        df["date"] = pd.to_datetime(df["row_key"].str.rsplit("#", n=1).str[1], format="%Y%m%d")
        string_cols = {"row_key", "date", "frequency"}
        for col in df.columns:
            if col not in string_cols:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df.set_index("date").sort_index()

    def load_hourly_stats(
        self,
        pair: str,
        start_hour: str | None = None,
        end_hour: str | None = None,
    ) -> pd.DataFrame:
        """Hours accept 'YYYYMMDDHH' (both ends inclusive)."""
        base_prefix = f"{pair}#"
        if start_hour or end_hour:
            s = base_prefix + (start_hour or "")
            e = _prefix_end_row(base_prefix + end_hour) if end_hour else _prefix_end_row(base_prefix)
            df = self.scan("hourly_stats", start_row=s, end_row=e)
        else:
            df = self.scan("hourly_stats", prefix=base_prefix)
        if df.empty:
            return df
        df["hour_utc"] = pd.to_datetime(
            df["row_key"].str.rsplit("#", n=1).str[1], format="%Y%m%d%H", utc=True
        )
        for col in df.columns:
            if col not in {"row_key", "hour_utc"}:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df.set_index("hour_utc").sort_index()