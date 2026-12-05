"""Firestorm's own names for agents: one of the Goetia's spirits and four random hex digits, `buer-3f9c`.

An agent's id names its line of work (firestorm.agents), `sv-x:task-59`; the console calls the agent
by the daemon name its id gives it, the same one every time.
"""

from __future__ import annotations

import hashlib
import random
import secrets

#: The seventy-two spirits of the Ars Goetia, in the Lesser Key's order. Lowercase, so a name is
#: safe in a URL and a tattle `by`; Glasya-Labolas loses its hyphen, which separates the digits.
DAEMONS = (
    "bael",
    "agares",
    "vassago",
    "samigina",
    "marbas",
    "valefor",
    "amon",
    "barbatos",
    "paimon",
    "buer",
    "gusion",
    "sitri",
    "beleth",
    "leraje",
    "eligos",
    "zepar",
    "botis",
    "bathin",
    "sallos",
    "purson",
    "marax",
    "ipos",
    "aim",
    "naberius",
    "glasyalabolas",
    "bune",
    "ronove",
    "berith",
    "astaroth",
    "forneus",
    "foras",
    "asmoday",
    "gaap",
    "furfur",
    "marchosias",
    "stolas",
    "phenex",
    "halphas",
    "malphas",
    "raum",
    "focalor",
    "vepar",
    "sabnock",
    "shax",
    "vine",
    "bifrons",
    "vual",
    "haagenti",
    "crocell",
    "furcas",
    "balam",
    "alloces",
    "camio",
    "murmur",
    "orobas",
    "gremory",
    "ose",
    "amy",
    "orias",
    "vapula",
    "zagan",
    "volac",
    "andras",
    "haures",
    "andrealphus",
    "cimejes",
    "amdusias",
    "belial",
    "decarabia",
    "seere",
    "dantalion",
    "andromalius",
)


def daemon_for(identity: str) -> str:
    """The name the agent with this identity goes by: the same identity always gets the same name."""
    return generate(random.Random(int.from_bytes(hashlib.sha256(identity.encode()).digest()[:8], "big")))


def generate(rng: random.Random | None = None) -> str:
    """One name: a daemon, a dash, four lowercase hex digits."""
    if rng is None:
        return f"{secrets.choice(DAEMONS)}-{secrets.randbits(16):04x}"
    return f"{rng.choice(DAEMONS)}-{rng.getrandbits(16):04x}"
