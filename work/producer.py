#!/usr/bin/env python3
"""UrgenceNet generator: facilities.json, history file (--mode file), Kafka stream (--mode kafka)."""
import argparse, heapq, itertools, json, os, random, time
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
START = datetime(2026, 10, 15, tzinfo=UTC)
CITIES = {  # city: (code, hospital_group, lat, lon)
    "Casablanca": ("CAS", "GHT-Atlantique", 33.5731, -7.5898),
    "Rabat": ("RAB", "GHT-Nord", 34.0209, -6.8416),
    "Marrakech": ("MAR", "GHT-Sud", 31.6295, -7.9811),
    "Tanger": ("TAN", "GHT-Nord", 35.7595, -5.8340),
}
TYPES = [("CHU", "CHU", 1, (600, 1200)), ("HOPITAL_REGIONAL", "Hôpital Régional", 2, (200, 400)),
         ("CLINIQUE", "Clinique", 4, (40, 120)), ("CENTRE_SANTE", "Centre de Santé", 3, (10, 40))]
DEPTS = ["Traumatologie", "Cardiologie", "Pédiatrie", "Neurologie", "Médecine générale", "Gynécologie", "Chirurgie"]
WAIT = {1: (2, 10), 2: (8, 25), 3: (15, 50), 4: (25, 80), 5: (30, 120)}
TYPE_F = {"CHU": 1.3, "HOPITAL_REGIONAL": 1.1, "CLINIQUE": 0.7, "CENTRE_SANTE": 0.9}
P_TRANSFER = {1: .35, 2: .20, 3: .08, 4: .02, 5: .01}
DEST_W = {"CHU": 6, "HOPITAL_REGIONAL": 3, "CLINIQUE": 1, "CENTRE_SANTE": 0.5}


def ensure_facilities(path):
    if not os.path.exists(path):
        rng, out, i = random.Random(7), [], 1
        for city, (code, group, lat, lon) in CITIES.items():
            for ftype, label, count, (lo, hi) in TYPES:
                for k in range(1, count + 1):
                    out.append({"facility_id": f"F-{i:03d}",
                                "name": f"{label} {city}" + (f" {k}" if count > 1 else ""),
                                "city": city, "hospital_group": group, "type": ftype,
                                "beds": rng.randint(lo, hi),
                                "latitude": round(lat + rng.uniform(-.08, .08), 5),
                                "longitude": round(lon + rng.uniform(-.08, .08), 5)})
                    i += 1
        with open(path, "w", encoding="utf-8") as fh:
            for f in out:
                fh.write(json.dumps(f, ensure_ascii=False) + "\n")
    with open(path, encoding="utf-8") as fh:
        return [json.loads(l) for l in fh if l.strip()]


def pick_dest(rng, src, facs):
    if rng.random() < 0.85:   # same hospital group
        pool = [f for f in facs if f["hospital_group"] == src["hospital_group"] and f["facility_id"] != src["facility_id"]]
    else:                     # other group: only towards a CHU
        pool = [f for f in facs if f["type"] == "CHU" and f["hospital_group"] != src["hospital_group"]]
    return rng.choices(pool, [DEST_W[f["type"]] for f in pool])[0]["facility_id"]


def at(t0, secs):
    return (t0 + timedelta(seconds=secs)).replace(microsecond=0)


def ev(fac, vid, pid, dept, status, t, priority=None, wait=None, desk=None, to=None):
    return {"visit_id": vid, "patient_id": pid, "facility_id": fac["facility_id"], "city": fac["city"],
            "status": status, "priority": priority, "wait_minutes": wait, "department": dept,
            "desk_id": desk, "transfer_to": to, "event_time": t}


def make_visit(rng, facs, fac, vid, pid, t0, scale, priority=None, dest=None):
    t0 = t0.replace(microsecond=0)
    pr = priority or rng.choices([1, 2, 3, 4, 5], [5, 15, 30, 30, 20])[0]
    lo, hi = WAIT[pr]
    wait = max(1, int(rng.randint(lo, hi) * TYPE_F[fac["type"]]))
    dept = rng.choice(DEPTS)
    desk = f"T-{CITIES[fac['city']][0]}-{rng.randint(1, 8):02d}"
    t_tri = at(t0, rng.uniform(.2, .6) * wait * 60 * scale)
    t_care = at(t0, wait * 60 * scale)
    t_end = at(t_care, rng.uniform(20, 240) * 60 * scale)
    e = lambda st, t, **kw: ev(fac, vid, pid, dept, st, t, **kw)
    out = [e("ARRIVED", t0), e("TRIAGED", t_tri, priority=pr, desk=desk),
           e("CARE_STARTED", t_care, priority=pr, wait=wait)]
    if dest is None and rng.random() < P_TRANSFER[pr]:
        dest = pick_dest(rng, fac, facs)
    out.append(e("TRANSFERRED", t_end, priority=pr, to=dest) if dest else e("DISCHARGED", t_end, priority=pr))
    return out


def emit_times(events, rng, late_max_s):
    """Return (emit_time, event): ~5% late (1 min..late_max), ~2% duplicated."""
    out = []
    for e in events:
        delay = rng.uniform(60, late_max_s) if rng.random() < 0.05 else 0
        out.append((e["event_time"] + timedelta(seconds=delay), e))
        if rng.random() < 0.02:
            out.append((e["event_time"] + timedelta(seconds=delay + rng.uniform(0, 5)), dict(e)))
    return out


def ser(e):
    d = dict(e)
    d["event_time"] = e["event_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
    return d


def run_file(n, out, facs, rng, late_max_s):
    ctr = itertools.count(1)
    vid = lambda: f"V-{next(ctr):07d}"
    byg = {}
    for f in facs:
        byg.setdefault(f["hospital_group"], []).append(f)
    evs = []
    for k in range(20):   # anomaly: patients with 4 transfers, A->B->A->B
        pid = f"P-{9001 + k:05d}"
        a, b = rng.sample(byg[rng.choice(list(byg))], 2)
        t = START + timedelta(seconds=rng.uniform(0, 25 * 86400))
        for j in range(4):
            s, d = (a, b) if j % 2 == 0 else (b, a)
            evs += make_visit(rng, facs, s, vid(), pid, t, 1, priority=1, dest=d["facility_id"])
            t += timedelta(hours=rng.uniform(6, 20))
    for _ in range(6):    # anomaly: cross-group transfer to a non-CHU
        src = rng.choice(facs)
        dst = rng.choice([f for f in facs if f["type"] != "CHU" and f["hospital_group"] != src["hospital_group"]])
        t0 = START + timedelta(seconds=rng.uniform(0, 30 * 86400))
        evs += make_visit(rng, facs, src, vid(), f"P-{rng.randint(1, 9000):05d}", t0, 1, priority=1, dest=dst["facility_id"])
    weights = [f["beds"] for f in facs]
    while len(evs) < n / 1.02:
        fac = rng.choices(facs, weights)[0]
        t0 = START + timedelta(seconds=rng.uniform(0, 30 * 86400))
        evs += make_visit(rng, facs, fac, vid(), f"P-{rng.randint(1, 9000):05d}", t0, 1)
    items = sorted(emit_times(evs, rng, late_max_s), key=lambda x: x[0])
    with open(out, "w", encoding="utf-8") as fh:
        for _, e in items:
            fh.write(json.dumps(ser(e), ensure_ascii=False) + "\n")
    print(f"{out}: {len(items)} events, {next(ctr) - 1} visits")


def run_kafka(rate, bootstrap, facs, rng, late_max_s):
    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=20,
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
    ctr, seq, heap = itertools.count(1_000_000), itertools.count(), []
    weights = [f["beds"] for f in facs]
    visit_rate = rate / 4.1          # ~4.1 events per visit
    nxt, sent, last = time.time(), 0, time.time()
    try:
        while True:
            now = time.time()
            while nxt <= now:        # new visits; 1 simulated minute = 1 second
                fac = rng.choices(facs, weights)[0]
                evs = make_visit(rng, facs, fac, f"V-{next(ctr):07d}", f"P-{rng.randint(1, 9000):05d}",
                                 datetime.fromtimestamp(nxt, UTC), 1 / 60)
                for emit, e in emit_times(evs, rng, late_max_s):
                    heapq.heappush(heap, (emit.timestamp(), next(seq), e))
                nxt += rng.expovariate(visit_rate)
            while heap and heap[0][0] <= now:
                _, _, e = heapq.heappop(heap)
                prod.send("urgences", key=e["visit_id"], value=ser(e))
                sent += 1
            if now - last >= 10:
                print(f"sent={sent} pending={len(heap)}", flush=True)
                last = now
            time.sleep(0.01)
    except KeyboardInterrupt:
        prod.flush()
        print(f"stopped, sent={sent}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--out", default="/work/urgences_history.jsonl")
    ap.add_argument("--facilities", default="/work/facilities.json")
    ap.add_argument("--late-max-min", type=float, default=15)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    facs = ensure_facilities(a.facilities)
    if a.mode == "file":
        run_file(a.n, a.out, facs, rng, a.late_max_min * 60)
    else:
        run_kafka(a.rate, a.bootstrap, facs, rng, a.late_max_min * 60)
