"""Secrets and personal data in texts.

What is found is named by its rule, its column and its row. The value itself goes nowhere: not into a message, not
into a receipt, and the quarantine file holds ``REMOVED`` in its place.

Three kinds, each allowed for an asset or a column with ``may_contain``:

- ``secrets``: tokens with a known form, private keys, passwords in addresses and assignments;
- ``random_text``: a word of 24 characters or more that looks drawn at random (upper case, lower case and digits,
  mixed). Hexadecimal digests and UUIDs are not meant. Random identifiers in base64 are, so such a column needs
  ``may_contain = ["random_text"]``. This is a guess: it misses about one in 80 such words of 32 characters, and
  all without a digit or in one case;
- ``personal_data``: e-mail addresses, IBANs with a correct checksum, card numbers written in groups of four with a
  correct check digit.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Collection

REMOVED = "[removed]"
START, END = "(?:^|[^A-Za-z0-9])", "(?:$|[^A-Za-z0-9])"
#: Valid for Python and for DuckDB (RE2).
SECRETS = {
    "private_key": "-----BEGIN [A-Z ]*PRIVATE KEY",
    "aws_key": f"{START}(?:AKIA|ASIA)[A-Z0-9]{{16}}{END}",
    "github_token": f"{START}(?:gh[pousr]_[A-Za-z0-9]{{30,}}|github_pat_[A-Za-z0-9_]{{40,}})",
    "gitlab_token": f"{START}glpat-[A-Za-z0-9_-]{{20,}}",
    "slack_token": f"{START}xox[abeoprs]-[A-Za-z0-9-]{{10,}}",
    "stripe_key": f"{START}[sr]k_(?:live|test)_[A-Za-z0-9]{{16,}}",
    "ai_key": f"{START}sk-(?:(?:ant|proj|svcacct|admin)-[A-Za-z0-9_-]{{20,}}|[A-Za-z0-9]{{32,}})",
    "google_key": f"{START}AIza[A-Za-z0-9_-]{{35}}",
    "package_token": f"{START}(?:npm_[A-Za-z0-9]{{36}}|pypi-[A-Za-z0-9_-]{{40,}}|hf_[A-Za-z0-9]{{30,}})",
    "vault_token": f"{START}hv[bs]\\.[A-Za-z0-9_-]{{24,}}",
    "jwt": f"{START}eyJ[A-Za-z0-9_-]{{8,}}\\.eyJ[A-Za-z0-9_-]{{8,}}\\.[A-Za-z0-9_-]{{8,}}",
    "password_in_address": "://[^/\\s:@]+:[^/\\s:@]+@",
    "assigned_secret": "(?i:api_?-?key|access_?-?key|access_?-?token|auth_?-?token|client_?-?secret|passw(?:or)?d|"
                       "token)[\"']?\\s?[:=]\\s?[\"']?[A-Za-z0-9+/_.~-]{16,}",
}
WORD = "[A-Za-z0-9+/_=-]{24,}"
EMAIL = "[A-Za-z0-9._%+-]+@(?:[A-Za-z0-9-]+\\.)+[A-Za-z]{2,}"
IBAN = f"{START}[A-Z]{{2}}[0-9]{{2}}(?: ?[A-Z0-9]){{11,30}}"
CARD = f"{START}[3-6][0-9]{{3}}(?:[ -][0-9]{{4}}){{3}}{END}"
#: A text without a match holds nothing of the above. For DuckDB, so that Python sees few texts.
SUSPECT = "|".join([*SECRETS.values(), WORD, EMAIL, IBAN, CARD])

_SECRETS = {name: re.compile(pattern, re.ASCII) for name, pattern in SECRETS.items()}
_WORD, _EMAIL, _IBAN, _CARD = (re.compile(p, re.ASCII) for p in (WORD, EMAIL, IBAN, CARD))
_ADDRESS, _HEX = re.compile(r"[a-z][a-z0-9+.-]*://\S+", re.ASCII), re.compile("[0-9a-fA-F-]+")
_NAME = re.compile("[A-Z]?[a-z]{3,}")
#: ``image@2x.png`` is a file and ``git@github.com`` an account everybody shares.
_NO_EMAIL = re.compile(r"git@.*|.*\.(?:png|jpe?g|gif|svg|webp)", re.IGNORECASE)
IBAN_LENGTH = {
    "AD": 24, "AT": 20, "BE": 16, "BG": 22, "CH": 21, "CY": 28, "CZ": 24, "DE": 22, "DK": 18, "EE": 20, "ES": 24,
    "FI": 18, "FR": 27, "GB": 22, "GI": 23, "GR": 27, "HR": 21, "HU": 28, "IE": 22, "IS": 26, "IT": 27, "LI": 21,
    "LT": 20, "LU": 20, "LV": 21, "MC": 27, "MT": 31, "NL": 18, "NO": 15, "PL": 28, "PT": 25, "RO": 24, "SE": 24,
    "SI": 19, "SK": 24, "SM": 27, "TR": 26, "UA": 29, "VA": 22,
}


def found_in(text: str, allowed: Collection[str] = ()) -> str | None:
    """The rule ``text`` breaks, for example ``secret_github_token``, or none."""
    if "secrets" not in allowed:
        for name, pattern in _SECRETS.items():
            if pattern.search(text):
                return f"secret_{name}"
    if "random_text" not in allowed and any(map(_random, _WORD.findall(_ADDRESS.sub(" ", text)))):
        return "secret_random_text"
    if "personal_data" not in allowed:
        if any(not _NO_EMAIL.fullmatch(m) for m in _EMAIL.findall(text)):
            return "personal_email"
        if any(_iban(m.group()) for m in _IBAN.finditer(text)):
            return "personal_iban"
        if any(_luhn(m.group()) for m in _CARD.finditer(text)):
            return "personal_card_number"
    return None


def scrub(message: str) -> str:
    """``message`` without what looks like a secret or personal data. For errors that quote the data."""
    for pattern in (*_SECRETS.values(), _EMAIL, _IBAN, _CARD):
        message = pattern.sub(REMOVED, message)
    return _WORD.sub(lambda m: REMOVED if _random(m.group()) else m.group(), message)


def _random(word: str) -> bool:
    word = word.strip("=")
    if (len(word) < 24 or _HEX.fullmatch(word) or not re.search("[0-9]", word)
            or len(re.findall("[a-z]", word)) < 3 or len(re.findall("[A-Z]", word)) < 3):
        return False
    # Names are made of words, in CamelCase or with separators. Random text has few of either.
    words, separators = sum(map(len, _NAME.findall(word))), len(re.findall("[^A-Za-z0-9]", word))
    entropy = -sum(n / len(word) * math.log2(n / len(word)) for n in Counter(word).values())
    return words < 0.55 * len(word) and separators <= len(word) / 10 and entropy >= 3.5


def _iban(text: str) -> bool:
    compact = re.sub("[^A-Z0-9]", "", text)
    compact = compact[: IBAN_LENGTH.get(compact[:2], 99)]
    if len(compact) != IBAN_LENGTH.get(compact[:2]):
        return False
    return int("".join(str(int(c, 36)) for c in compact[4:] + compact[:4])) % 97 == 1


def _luhn(text: str) -> bool:
    digits = [int(c) for c in text if c.isdigit()][::-1]
    return (sum(digits[::2]) + sum(sum(divmod(2 * d, 10)) for d in digits[1::2])) % 10 == 0
