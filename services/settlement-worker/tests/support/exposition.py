"""Reading a worker's real /metrics (D-113) as samples: {(name, labels): Decimal}.

Values are parsed from the exposition text with Decimal, so a test compares exactly what Prometheus would scrape.
Labels are a frozenset of (name, value) pairs, so their order in the text doesn't matter.
"""

import re
import urllib.request
from decimal import Decimal

_LINE = re.compile(r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(?P<labels>.*)\})? (?P<value>\S+)$")
_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')

Samples = dict[tuple[str, frozenset], Decimal]


def parse(body: str) -> Samples:
    samples: Samples = {}
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        match = _LINE.match(line)
        assert match, f"not an exposition line: {line!r}"
        labels = frozenset(_LABEL.findall(match["labels"] or ""))
        samples[(match["name"], labels)] = Decimal(match["value"])
    return samples


def body(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as response:
        assert response.status == 200
        return response.read().decode("utf-8")


def scrape(port: int) -> Samples:
    return parse(body(port))


def value(samples: Samples, name: str, **labels: str) -> Decimal:
    """The one sample with exactly these labels; fails if it isn't there."""
    key = (name, frozenset(labels.items()))
    assert key in samples, f"no {name}{labels} in {sorted(k for k in samples if k[0] == name)}"
    return samples[key]


def series(samples: Samples, name: str) -> dict[frozenset, Decimal]:
    """Every sample of one name, by its labels."""
    return {labels: v for (n, labels), v in samples.items() if n == name}


def bucket_bounds(samples: Samples, histogram: str, **labels: str) -> list[str]:
    """The le values of one labelled histogram's buckets, as the text has them, in increasing order."""
    found = [
        dict(key)["le"]
        for key in series(samples, f"{histogram}_bucket")
        if {k: v for k, v in key if k != "le"} == labels
    ]
    return sorted(found, key=lambda le: Decimal("Infinity") if le == "+Inf" else Decimal(le))


def delta(before: Samples, after: Samples, name: str, **labels: str) -> Decimal:
    return value(after, name, **labels) - value(before, name, **labels)
