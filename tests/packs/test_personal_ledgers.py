"""Bank statements, on generated data only: names, accounts and amounts are invented here."""

import json
import re
import stat
import subprocess
from pathlib import Path

import duckdb
import pytest

from metron import cli
from metron.catalog import Catalog
from metron.contract import ContractError, load
from metron.refinery import Refused, build

PACK = Path(__file__).parents[2] / "assets" / "personal_ledgers"
CAMT = ('"Auftragskonto";"Buchungstag";"Valutadatum";"Buchungstext";"Verwendungszweck";"Glaeubiger ID";'
        '"Mandatsreferenz";"Kundenreferenz (End-to-End)";"Sammlerreferenz";"Lastschrift Ursprungsbetrag";'
        '"Auslagenersatz Ruecklastschrift";"Beguenstigter/Zahlungspflichtiger";"Kontonummer/IBAN";'
        '"BIC (SWIFT-Code)";"Betrag";"Waehrung";"Info"\n')
COLUMNS = "booked_on::VARCHAR, amount_cents, currency, counterparty"


def iban(number):
    """A German IBAN with a correct checksum, of a bank that does not exist."""
    account = f"00000000{number:010}"
    return f"DE{98 - int(account + '131400') % 97:02}{account}"


def line(own, day, amount, purpose="Einkauf", name="Laden", other="", info="Umsatz gebucht"):
    cells = [own, day, day, "KARTENZAHLUNG", purpose, "", "", "", "", "", "", name, other, "", amount, "EUR", info]
    return ";".join(f'"{cell}"' for cell in cells) + "\n"


def transaction(id, day, amount, name="Shop &amp; Co", memo="Order", end="</STMTTRN>", more=""):
    return (f"<STMTTRN>\n<TRNTYPE>DEBIT\n<DTPOSTED>{day}120000.000[+1:CET]\n<TRNAMT>{amount}\n<FITID>{id}\n"
            f"<NAME>{name}\n<MEMO>{memo}\n{more}{end}\n")


def ofx(*rows, account="1234567890"):
    return ("OFXHEADER:100\nDATA:OFXSGML\nVERSION:102\nCHARSET:1252\n\n<OFX>\n<BANKMSGSRSV1><STMTTRNRS><STMTRS>\n"
            f"<CURDEF>EUR\n<BANKACCTFROM>\n<BANKID>00000000\n<ACCTID>{account}\n<ACCTTYPE>CHECKING\n</BANKACCTFROM>\n"
            f"<BANKTRANLIST>\n{''.join(rows)}</BANKTRANLIST></STMTRS></STMTTRNRS></BANKMSGSRSV1>\n</OFX>\n")


def owner(tmp_path, name, kind, text):
    """What the README tells an owner to do."""
    home = tmp_path / name
    subprocess.run([PACK / "new_owner.sh", home, kind], check=True, capture_output=True)
    (home / "ledger" / ("statement.csv" if kind == "csv_camt" else "statement.ofx")).write_text(text, encoding="utf-8")
    return home


def run(home):
    return build(load(home / "ledger"), Catalog(home / "lakehouse"))


def rows(home, columns=COLUMNS):
    return duckdb.execute(f"SELECT {columns} FROM read_parquet(?) ORDER BY booked_on, amount_cents, id",
                          [str(Catalog(home / "lakehouse").path("personal_ledger"))]).fetchall()


def test_csv_and_ofx_give_the_same_table(tmp_path):
    a = owner(tmp_path, "a", "csv_camt", CAMT + line(iban(1), "02.01.26", "-1.234,56", name="Shop & Co")
              + line(iban(1), "03.01.2026", "10,00", name="Shop & Co"))
    b = owner(tmp_path, "b", "ofx", ofx(transaction("t1", "20260102", "-1234.56"), transaction("t2", "20260103", "10,00")))
    assert run(a)["schema"] == run(b)["schema"]
    assert rows(a) == rows(b) == [("2026-01-02", -123456, "EUR", "Shop & Co"), ("2026-01-03", 1000, "EUR", "Shop & Co")]


def test_owners_do_not_see_each_other(tmp_path, capsys):
    homes = [owner(tmp_path, name, "csv_camt", CAMT + line(iban(n), "02.01.26", f"-{n},00", name=f"Shop-of-{name}"))
             for n, name in enumerate(("anna", "bert"), 1)]
    for home in homes:
        assert cli.main(["--assets", str(home), "--root", str(home / "lakehouse"), "build", "--memory", "300MB"]) == 0
        assert stat.S_IMODE(home.stat().st_mode) == 0o700  # nobody else can enter, whatever lies inside
    capsys.readouterr()
    for home, own, other in ((homes[0], "anna", "bert"), (homes[1], "bert", "anna")):
        assert rows(home, "counterparty") == [(f"Shop-of-{own}",)]
        assert Catalog(home / "lakehouse").assets() == ["personal_ledger"]
        everything = b"".join(p.read_bytes() for p in home.rglob("*") if p.is_file())
        assert f"Shop-of-{own}".encode() in everything and f"Shop-of-{other}".encode() not in everything
    # A place that is taken is not touched.
    again = subprocess.run([PACK / "new_owner.sh", homes[0], "ofx"], check=False, capture_output=True)
    assert again.returncode != 0 and load(homes[0] / "ledger").source["format"] == "csv"


def test_the_shared_lakehouse_has_no_ledger():
    assets, wrong = cli.find([PACK.parent])
    assert not wrong and "macro_vintages" in assets
    assert not any(PACK in asset.directory.parents for asset in assets.values())


def test_an_iban_has_one_column_and_the_own_account_is_cut(tmp_path):
    other = iban(77)
    home = owner(tmp_path, "a", "csv_camt", CAMT + line(
        iban(1), "02.01.26", "-5,00", purpose=f"Miete {other} fragen: haus@example.org", other=other))
    run(home)
    assert rows(home, "account, counterparty_account, purpose") == [
        (iban(1)[-4:], other, "Miete [iban] fragen: [e-mail]")]
    assert iban(1).encode() not in Path(Catalog(home / "lakehouse").path("personal_ledger")).read_bytes()


@pytest.mark.parametrize(("cell", "value", "rule"), [
    ("name", iban(5), "counterparty:personal_iban"),
    ("name", "haus@example.org", "counterparty:personal_email"),
    ("purpose", "FR1420041010050500013M02606", "purpose:personal_iban"),
    ("purpose", "ghp_" + "a1B2" * 9, "purpose:secret_github_token"),
    ("other", "ghp_" + "a1B2" * 9, "counterparty_account:secret_github_token"),
])
def test_personal_data_and_secrets_elsewhere_are_refused(tmp_path, cell, value, rule):
    home = owner(tmp_path, "a", "csv_camt", CAMT + line(iban(1), "02.01.26", "-5,00", **{cell: value}))
    with pytest.raises(Refused) as refused:
        run(home)
    assert refused.value.receipt["rules"] == {rule: 1}
    assert value not in json.dumps(refused.value.receipt)


def test_equal_payments_both_count_and_pending_ones_do_not(tmp_path):
    coffee = line(iban(1), "02.01.26", "-3,20")
    home = owner(tmp_path, "a", "csv_camt",
                 CAMT + coffee * 2 + line(iban(1), "03.01.26", "-9,00", info="Umsatz vorgemerkt"))
    receipt = run(home)
    assert rows(home, "amount_cents") == [(-320,), (-320,)]
    assert receipt["source"]["left_out_by_transform"] == 1


def test_a_shorter_statement_and_a_wrong_amount_are_refused(tmp_path):
    first, second = line(iban(1), "02.01.26", "-3,20"), line(iban(1), "03.01.26", "-4,00")
    home = owner(tmp_path, "a", "csv_camt", CAMT + first + second)
    run(home)
    for text, problem in ((CAMT + second, "shrinks"), (CAMT + first + second.replace("-4,00", "-4,005"), "not_integer")):
        (home / "ledger" / "statement.csv").write_text(text, encoding="utf-8")
        with pytest.raises(Refused, match=problem):
            run(home)
    assert len(rows(home)) == 2


def test_ofx_2_and_a_card_in_another_currency(tmp_path):
    sgml = ofx(transaction("t1", "20260102", "-7.00", more="<CURRENCY>\n<CURRATE>1.1\n<CURSYM>USD\n</CURRENCY>\n",
                           name="Caf\u00e9"), transaction("t2", "20260103", "-8.00"))
    _, body = sgml.split("<OFX>")
    xml = '<?xml version="1.0" encoding="UTF-8"?>\n<?OFX OFXHEADER="200" VERSION="211"?>\n<OFX>' + re.sub(
        r"<(\w+)>([^<\n]+)\n", r"<\1>\2</\1>\n", body)
    assert "</TRNAMT>" in xml
    a, b = owner(tmp_path, "a", "ofx", ""), owner(tmp_path, "b", "ofx", xml)
    (a / "ledger" / "statement.ofx").write_bytes(sgml.encode("cp1252"))
    run(a), run(b)
    assert rows(a) == rows(b) == [("2026-01-02", -700, "USD", "Caf\u00e9"), ("2026-01-03", -800, "EUR", "Shop & Co")]
    assert rows(a, "account") == [("7890",)] * 2


def test_broken_ofx_is_not_read_in_silence(tmp_path):
    good, open_end = transaction("t1", "20260102", "-7.00"), transaction("t2", "20260103", "-8.00", end="")
    home = owner(tmp_path, "a", "ofx", ofx(open_end, good))
    with pytest.raises(Refused) as refused:
        run(home)
    receipt = refused.value.receipt
    assert (receipt["rows_in"], receipt["rows"], receipt["rules"]) == (2, 1, {"row:no_end_tag": 1})
    (home / "ledger" / "statement.ofx").write_text(ofx(good)[:-40])
    with pytest.raises(ContractError, match="its end is missing"):
        run(home)
