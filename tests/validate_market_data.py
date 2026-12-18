import sys, json, re
from collections import Counter, defaultdict

SCHEMA = {
    "market_weekly": {"date","open","high","low","close","volume","symbol"},
    "market_daily":  {"date","open","high","low","close","volume","symbol"},
    "fed_rate":      {"date","value"},
}
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
errors, counts, seen = [], Counter(), set()
dates = defaultdict(list)

for line in sys.stdin:
    line = line.strip()
    if "\t" not in line:
        continue                      # skip non-record lines
    key, val = line.split("\t", 1)
    try:
        rec = json.loads(val)
    except ValueError:
        errors.append(f"not JSON: {val[:80]}"); continue
    if key not in SCHEMA:
        errors.append(f"unknown key {key!r}"); continue
    if set(rec) != SCHEMA[key]:
        errors.append(f"{key}: fields {sorted(rec)}"); continue
    if not DATE.match(rec["date"]):
        errors.append(f"{key}: bad date {rec['date']}")
    try:
        if key == "fed_rate":
            float(rec["value"])
        else:
            o, h, l, c = (float(rec[k]) for k in ("open", "high", "low", "close"))
            int(rec["volume"])
            if not (l <= min(o, c) and max(o, c) <= h):
                errors.append(f"{key} {rec['symbol']} {rec['date']}: OHLC inconsistent")
    except ValueError:
        errors.append(f"{key}: non-numeric value in {rec}")
    ident = (key, rec.get("symbol"), rec["date"])
    if ident in seen:
        errors.append(f"duplicate {ident}")
    seen.add(ident)
    counts[(key, rec.get("symbol", "-"))] += 1
    dates[(key, rec.get("symbol", "-"))].append(rec["date"])

for k, n in sorted(counts.items()):
    d = sorted(dates[k])
    print(f"{k}: {n} records, {d[0]} .. {d[-1]}")
print(f"\n{len(errors)} problem(s)")
for e in errors[:20]:
    print(" -", e)