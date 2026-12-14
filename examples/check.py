"""Independent in-memory reference for the bundled four snapshots only."""
import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean

folder = Path(__file__).resolve().parent
snapshots = defaultdict(list)
for row in csv.DictReader((folder / "snapshots.csv").open(encoding="utf8")):
    def book(field):
        return [float(row[field+str(i)]) for i in range(1, 6)]
    bp, bv, ap, av = map(book, ("bidPrice", "bidVolume", "askPrice", "askVolume"))
    b, a = sum(bv), sum(av)
    spread, mid = ap[0]-bp[0], (ap[0]+bp[0])/2
    def imbalance(x, y):
        return (x-y)/(x+y)
    def decay(values):
        return sum(v/i for i,v in enumerate(values,1))
    bid, ask = sum(x*y for x,y in zip(bp,bv)), sum(x*y for x,y in zip(ap,av))
    factors = [spread, spread/mid, mid, imbalance(bv[0],av[0]), imbalance(b,a),
               b, a, b-a, b/a, imbalance(float(row["totalBidVolume"]),float(row["totalAskVolume"])),
               bid/b, ask/a, (bid+ask)/(b+a), ask/a-bid/b, (b-a)/5,
               imbalance(decay(bv),decay(av)), ap[0], mid, b/a, spread/(a+b)]
    snapshots[row["tradeTime"]].append(factors)

expected = list(csv.reader((folder / "0106.csv").open(encoding="utf8")))[1:]
assert len(expected) == len(snapshots) == 2
previous = None
for time, *values in expected:
    result = [mean(col) for col in zip(*snapshots[time])]
    current = result[16:19]
    result[16:19] = [x-y for x,y in zip(current, previous or current)]
    previous = current
    assert len(values) == len(result) == 20
    for i,(x,y) in enumerate(zip(result,values),1):
        assert abs(x-float(y)) < 1e-9, (time,i,x,y)
print("Verified 40 factor values across two timestamps.")
