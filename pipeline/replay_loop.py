import csv, sys, time
from datetime import datetime, timezone

speed = float(sys.argv[1]) if len(sys.argv) > 1 else 60

while True:
    with open("eclog_1day.csv", newline="", encoding="utf-8", errors="replace") as src, \
         open("stream.log", "a", newline="", encoding="utf-8") as out:
        reader = csv.DictReader(src)
        writer = csv.DictWriter(out, fieldnames=reader.fieldnames, lineterminator="\n")
        prev = None
        for row in reader:
            t = int(row["TimeStamp"])
            if prev is not None and t > prev:
                time.sleep((t - prev) / 1e7 / speed)
            prev = t
            row["TimeStamp"] = datetime.now(timezone.utc).isoformat()
            writer.writerow(row)
            out.flush()
