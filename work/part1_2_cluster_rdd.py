import sys, json, time
sys.path.insert(0, "/work")
from common import get_spark

spark = get_spark("UrgenceNet-part2")
sc = spark.sparkContext
print(spark.version, sc.master, sc.appName, sc.defaultParallelism)   # Part 1 check

t0 = time.time()
ev = sc.textFile("/work/urgences_history.jsonl").map(json.loads).cache()
print("events:", ev.count())
care = ev.filter(lambda e: e["status"] == "CARE_STARTED")
by_city = care.map(lambda e: (e["city"], 1)).reduceByKey(lambda a, b: a + b).collect()
avg_wait = (care.map(lambda e: (e["city"], e["wait_minutes"]))
                .aggregateByKey((0, 0), lambda acc, w: (acc[0] + w, acc[1] + 1),
                                lambda a, b: (a[0] + b[0], a[1] + b[1]))
                .mapValues(lambda s: round(s[0] / s[1], 1)).collect())
by_prio = (ev.filter(lambda e: e["status"] == "TRIAGED").map(lambda e: (e["priority"], 1))
             .reduceByKey(lambda a, b: a + b).sortByKey().collect())
top5 = (care.map(lambda e: (e["facility_id"], 1)).reduceByKey(lambda a, b: a + b)
            .takeOrdered(5, key=lambda x: -x[1]))
print("CARE_STARTED per city:", by_city)
print("avg wait per city   :", avg_wait)
print("per priority        :", by_prio)
print("top 5 facilities    :", top5)
print(f"RDD total time: {time.time() - t0:.1f}s")
print(care.map(lambda e: (e["city"], 1)).reduceByKey(lambda a, b: a + b).toDebugString().decode())
spark.stop()
