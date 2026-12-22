"""Clean tables of four shapes, and ways to spoil them. Everything follows from the random generator given."""

from __future__ import annotations

import csv
import hashlib
import io
import random
import string
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

from metron.contract import load

NOW = datetime(2026, 12, 20, 12, tzinfo=UTC)
BASE62 = string.ascii_letters + string.digits


@dataclass(frozen=True)
class Shape:
    columns: tuple[tuple[str, str, str], ...]  # name, type, extra TOML
    key: tuple[str, ...]
    event_time: str
    optional: str  # a column that may be empty
    texts: tuple[str, ...]

    def toml(self, checks: str = "", more: str = "") -> str:
        columns = "".join(f'[[columns]]\nname = "{n}"\ntype = "{t}"\n{extra}\n' for n, t, extra in self.columns)
        key = ", ".join(f'"{k}"' for k in self.key)
        return (f'id = "demo"\ntitle = "Demo"\nversion = 1\nkey = [{key}]\n[source]\npath = "data.csv"\nformat = "csv"\n'
                f'{columns}[checks]\nevent_time = "{self.event_time}"\n{checks}\n{more}')

    @property
    def names(self) -> list[str]:
        return [name for name, _, _ in self.columns]


SHAPES = {
    "panel": Shape((("country", "text", ""), ("month", "date", ""), ("rate", "number", ""), ("flag", "text", "")),
                   ("country", "month"), "month", "rate", ("flag",)),
    "events": Shape((("id", "integer", ""), ("at", "timestamp", "required = true"), ("amount", "number", ""),
                     ("note", "text", "")), ("id",), "at", "amount", ("note",)),
    "registry": Shape((("code", "text", ""), ("name", "text", "required = true"), ("digest", "text", ""),
                       ("page", "text", ""), ("since", "date", "required = true"), ("size", "integer", "")),
                      ("code",), "since", "size", ("name", "digest", "page")),
    "flags": Shape((("site", "integer", ""), ("day", "date", ""), ("sensor", "text", ""), ("open", "boolean", ""),
                    ("level", "integer", ""), ("remark", "text", "")), ("site", "day", "sensor"), "day", "level",
                   ("remark",)),
}
#: Texts that look like a secret or personal data to a careless rule.
LOOKALIKES = [
    "", "p", "e", "provisional, see note 3", "Unemployment rate (seasonally adjusted), 2015 = 100",
    "https://ec.europa.eu/eurostat/databrowser/view/une_rt_m/default/table?lang=en",
    "https://example.org/files/d/1AbC2dEf3GhI4jKl5MnO6pQr7StU8vWx/view", "doi:10.1016/j.jeconom.2019.04.021",
    "InternationalStandardClassificationOfOccupations2008", "assets/economics/eurostat_unemployment/transform.sql",
    "HouseholdsWithChildrenAged0To17Years_AllRegions_2015", "image@2x.png", "git@github.com:KrasForge/Metron.git",
    "978-3-16-148410-0", "20261220T120000-5310c60f6be1", "UDXKGNPAZHLXLN-UHFFFAOYSA-N", "4711 0815 1234 5678",
    "DE21", "DE00 3704 0044 0532 0130 00", "the password is set by the user", "Zoë, Łódź, 東京", 'a "quoted" word',
    "two\nlines", "#1 of 12", "secret ballot: 1,204 votes", "5.25\" disk", "tokens = 12", "@home", "a@b",
    "GrossDomesticProductAtMarketPrices2015EUR", "EU27_2020_NonFinancialCorporations_S11",
    "NUTS2_Region_DE21_Oberbayern_2026", "COVID19_Cases_per_100k_7day_avg", "PC_ACT_Total_Age15To74_SA_M",
]


def clean(shape: str, rng: random.Random, rows: int, start: int = 0) -> list[dict[str, str]]:
    found = []
    for n in range(start, start + rows):
        day = date(2026, 12, 19) - timedelta(days=n % 900)
        note = rng.choice(LOOKALIKES)
        empty = rng.random() < 0.04
        if shape == "panel":
            found.append({"country": f"C{n % 30:02}", "month": str(date(2020 + n // 360 % 6, 1 + n // 30 % 12, 1)),
                          "rate": "" if empty else f"{rng.gauss(7, 2):.1f}", "flag": rng.choice(["", "p", "b", "e"])})
        elif shape == "events":
            found.append({"id": str(10**15 + n), "at": f"{day}T{n % 24:02}:{n % 60:02}:00Z",
                          "amount": "" if empty else f"{rng.lognormvariate(3, 1.5):.2f}", "note": note})
        elif shape == "registry":
            found.append({"code": str(uuid.UUID(int=rng.getrandbits(128))), "name": f"{note} {n}",
                          "digest": hashlib.sha256(str(n).encode()).hexdigest(), "page": f"https://example.org/{n}",
                          "since": str(day), "size": "" if empty else str(rng.randrange(1, 10**9))})
        else:
            found.append({"site": str(n % 7), "day": str(day - timedelta(days=n // 900 * 900)), "sensor": f"s{n}",
                          "open": rng.choice(["true", "false", ""]), "level": "" if empty else str(rng.randrange(100)),
                          "remark": note})
    return found


def token(rng: random.Random) -> tuple[str, str]:
    """(kind, a made-up secret of a known form). Put together here, so that no scanner finds one in this file."""
    def some(length: int, letters: str = BASE62) -> str:
        return "".join(rng.choices(letters, k=length))

    upper = string.ascii_uppercase + string.digits
    kinds = {
        "aws_key": "AK" + "IA" + some(16, upper), "github_token": "gh" + "p_" + some(36),
        "github_token ": "github" + "_pat_" + some(22) + "_" + some(59), "gitlab_token": "gl" + "pat-" + some(20),
        "slack_token": "xo" + "xb-" + some(12, string.digits) + "-" + some(24), "stripe_key": "sk" + "_live_" + some(24),
        "ai_key": "sk" + "-ant-api03-" + some(90), "ai_key ": "sk" + "-" + some(48),
        "google_key": "AI" + "za" + some(35), "package_token": "np" + "m_" + some(36), "vault_token": "hv" + "s." + some(24),
        "jwt": ".".join(["ey" + "J" + some(20), "ey" + "J" + some(40), some(43)]),
        "password_in_address": "postgres://app:" + some(12) + "@db.example.org/app",
        "assigned_secret": rng.choice(["api_key=", "token: ", "password = "]) + some(20, string.ascii_lowercase),
        "private_key": "-----BEGIN " + "RSA PRIVATE KEY-----",
    }
    kind = rng.choice(list(kinds))
    return kind.strip(), kinds[kind]


def write(home: Path, shape: str, rows: list[dict[str, str]], checks: str = "", more: str = ""):
    home.mkdir(exist_ok=True)
    text = io.StringIO()
    writer = csv.DictWriter(text, SHAPES[shape].names)
    writer.writeheader()
    writer.writerows(rows)
    (home / "data.csv").write_text(text.getvalue(), encoding="utf-8", newline="")
    (home / "asset.toml").write_text(SHAPES[shape].toml(checks, more))
    return load(home)


def everything_written(root: Path) -> str:
    """The content of each file below ``root``, with Parquet read as rows."""
    found = []
    for path in root.rglob("*"):
        if path.suffix == ".parquet":
            found += map(str, duckdb.execute("SELECT * FROM read_parquet(?)", [str(path)]).fetchall())
        elif path.is_file():
            found.append(path.read_text(encoding="utf-8", errors="replace"))
    return "\n".join(found)
