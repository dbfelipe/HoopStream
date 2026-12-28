"""Matching the names The Odds API uses to the names the NBA uses."""
from __future__ import annotations

import unicodedata

from pyspark.sql import Column
from pyspark.sql import functions as F

# Odds name_key -> NBA name_key, for names that cleaning alone can't match.
PLAYER_ALIASES = {"ron holland": "ronald holland"}  # NBA: Ronald Holland II

# Odds team name -> NBA team name.
TEAM_ALIASES = {"Los Angeles Clippers": "LA Clippers"}


def _accent_map() -> tuple[str, str]:
    """Accented letters and their plain versions, such as č -> c, in matching positions."""
    accented, plain = "đøłı", "doli"
    for code in range(0xC0, 0x250):
        base = unicodedata.normalize("NFD", chr(code).lower())[0]
        if base.isascii() and chr(code) not in accented:
            accented, plain = accented + chr(code), plain + base
    return accented, plain


def name_key(name: Column) -> Column:
    """'R.J. Barrett' and 'RJ Barrett' -> 'rj barrett'. Also drops accents and Jr/Sr/II/III/IV."""
    key = F.translate(F.lower(name), *_accent_map())
    key = F.regexp_replace(key, r"[.,'’]", "")
    key = F.regexp_replace(key, r"[-\s]+", " ")
    return F.regexp_replace(F.trim(key), r" (jr|sr|ii|iii|iv|v)$", "")


def with_aliases(col: Column, aliases: dict[str, str]) -> Column:
    lookup = F.create_map(*[F.lit(x) for pair in aliases.items() for x in pair])
    return F.coalesce(lookup[col], col)
