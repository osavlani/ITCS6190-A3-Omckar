# Assignment #3: Report

**Name:** Omckar Savlani    
**Student ID:** 801497440
**Email:** osavlani@charlotte.edu

---

## Seed and commands

Seed used for `datagen.py`:

The commands you ran, in order:

```bash

python datagen.py 801497440
# seed - 801497440
docker compose -f docker-compose.codespaces.yml up -d

docker cp datagen.py spark-master:/opt/spark/work-dir/shared/
docker exec spark-master python3 /opt/spark/work-dir/shared/datagen.py 801497440 /opt/spark/work-dir/shared/input

head -3 shared-folder/input/trips.csv
awk -F, 'NR>1 && $6 <= $5' shared-folder/input/trips.csv | head -2
grep -m2 -E ',,(card|app|cash)\s*$' shared-folder/input/trips.csv
grep -m2 -E 'N/A|"[0-9]+,[0-9]+"' shared-folder/input/trips.csv
# to check for bad rows and print examples in console. Empty rows are searched, text fares, and dropoff is compared with pickup if pickup > dropoff.

docker cp main.py spark-master:/opt/spark/work-dir/

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py \
  /opt/spark/work-dir/shared/input \
  /opt/spark/work-dir/shared/output 2>/dev/null > run_output.txt

# run command with change to save logs.

docker compose down

```

---

## Part 1: load and clean

How you implemented rule 1 (dropoff after pickup) and rule 2 (fare present and numeric):



Why `fare` is read as a string, and what would have happened with a `DOUBLE` column:

As per my understanding, during data cleaning some fare columns showed N/A so maybe its string so that it accomodates missing fare data stored as text. In case of doubles, the bad rows would be converted to empty and processed without warning hence posing a risk of not being able to identify type, volumne of bad data.

The five counts:


+----------+--------+--------+-------+---------+
|rows_total|bad_time|bad_fare|removed|rows_kept|
+----------+--------+--------+-------+---------+
|100000    |1483    |1521    |3004   |96996    |
+----------+--------+--------+-------+---------+

Two or three bad rows, as they appear in `trips.csv`:

```
T000001,D006,17,13,2026-09-11 07:54:19,2026-09-11 08:23:12,7.12,26.52,card
T000002,D150,5,3,2026-09-04 18:14:36,2026-09-04 18:44:00,7.17,27.01,card
T000032,D017,10,14,2026-09-18 13:05:03,2026-09-18 12:30:51,10.7,35.36,card
```

---

## Part 2a: trips and revenue per zone per day

First ten rows, and one sentence on what they show:

```
=== part2a ===
+----------+-------+---------------+-----+-------+
|day       |zone_id|zone_name      |trips|revenue|
+----------+-------+---------------+-----+-------+
|2026-09-01|1      |Uptown Center  |306  |6365.39|
|2026-09-01|2      |First Ward     |248  |4975.47|
|2026-09-01|3      |Fourth Ward    |250  |4948.04|
|2026-09-01|4      |South End      |248  |4978.65|
|2026-09-01|5      |Dilworth       |168  |3458.62|
|2026-09-01|6      |Plaza Midwood  |146  |2898.18|
|2026-09-01|7      |NoDa           |159  |3097.98|
|2026-09-01|8      |University City|178  |3798.99|
|2026-09-01|9      |Ballantyne     |110  |2088.78|
|2026-09-01|10     |SouthPark      |161  |3211.22|

Uptown is the area in most demand, more trips more revenue, areas like balleynte might show low revenue due to low trips but per trip revenue when calculated would be significantly higher for that area.
```

## Part 2b: each driver's busiest day

First ten rows, and one sentence on what they show:

```
=== part2b ===
+---------+----------+-----+
|driver_id|day       |trips|
+---------+----------+-----+
|D001     |2026-09-15|21   |
|D002     |2026-09-14|20   |
|D003     |2026-09-16|19   |
|D004     |2026-09-04|18   |
|D005     |2026-09-07|21   |
|D006     |2026-09-22|24   |
|D007     |2026-09-20|20   |
|D008     |2026-09-24|20   |
|D009     |2026-09-05|20   |
|D010     |2026-09-30|20   |

On a busy day drivers average ~20 trips a day aka maybe the max trips a driver can humanly possibly do is around the higher bound of that column.
```

## Part 3: activity per borough (Spark SQL)

Your SQL query and its result:

```sql
SELECT z.borough,
       COUNT(*) AS trips,
       ROUND(SUM(t.fare), 2) AS revenue,
       ROUND(AVG(t.distance_km), 2) AS avg_distance_km
FROM trips t
JOIN zones z ON t.pickup_zone = z.zone_id
GROUP BY z.borough
ORDER BY revenue DESC
```

```
|borough|trips|revenue  |avg_distance_km|
|Central|41633|825480.59|5.37           |
|South  |15656|311792.13|5.41           |
|North  |13698|270553.73|5.35           |
|East   |13444|265959.53|5.37           |
|West   |12565|248843.6 |5.36           |
```

I registered the clean trips as the view `trips` and the zones as `zones`, then ran one query. Central has 41633 of the 96996 clean trips and the most revenue. The average distance is about 5.4 km in every borough, so the revenue gap comes from the number of trips, not from longer rides.

---

## The two plans

`explain()` output of part 2a (DataFrame API):

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Sort [day#17 ASC NULLS FIRST, zone_id#9 ASC NULLS FIRST], true, 0
   +- Exchange rangepartitioning(day#17 ASC NULLS FIRST, zone_id#9 ASC NULLS FIRST, 200), ENSURE_REQUIREMENTS, [plan_id=1547]
      +- HashAggregate(keys=[day#17, zone_id#9, zone_name#10], functions=[count(1), sum(fare#16)])
         +- Exchange hashpartitioning(day#17, zone_id#9, zone_name#10, 200), ENSURE_REQUIREMENTS, [plan_id=1544]
            +- HashAggregate(keys=[day#17, zone_id#9, zone_name#10], functions=[partial_count(1), partial_sum(fare#16)])
               +- Project [fare#16, day#17, zone_id#9, zone_name#10]
                  +- BroadcastHashJoin [pickup_zone#2], [zone_id#9], Inner, BuildRight, false, false
                     :- Project [pickup_zone#2, try_cast(fare#7 as double) AS fare#16, cast(pickup_ts#4 as date) AS day#17]
                     :  +- Filter (((((isnotnull(dropoff_ts#5) AND isnotnull(pickup_ts#4)) AND isnotnull(fare#7)) AND (dropoff_ts#5 > pickup_ts#4)) AND isnotnull(try_cast(fare#7 as double))) AND isnotnull(pickup_zone#2))
                     :     +- FileScan csv [pickup_zone#2,pickup_ts#4,dropoff_ts#5,fare#7] Batched: false, DataFilters: [isnotnull(dropoff_ts#5), isnotnull(pickup_ts#4), isnotnull(fare#7), (dropoff_ts#5 > pickup_ts#4)..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/spark/work-dir/shared/input/trips.csv], PartitionFilters: [], PushedFilters: [IsNotNull(dropoff_ts), IsNotNull(pickup_ts), IsNotNull(fare), IsNotNull(pickup_zone)], ReadSchema: struct<pickup_zone:int,pickup_ts:timestamp,dropoff_ts:timestamp,fare:string>
                     +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1539]
                        +- Filter isnotnull(zone_id#9)
                           +- FileScan csv [zone_id#9,zone_name#10] Batched: false, DataFilters: [isnotnull(zone_id#9)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/spark/work-dir/shared/input/zones.csv], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,zone_name:string>
```

`explain()` output of part 3 (Spark SQL):

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Sort [revenue#188 DESC NULLS LAST], true, 0
   +- Exchange rangepartitioning(revenue#188 DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=1597]
      +- HashAggregate(keys=[borough#11], functions=[count(1), sum(fare#16), avg(distance_km#6)])
         +- Exchange hashpartitioning(borough#11, 200), ENSURE_REQUIREMENTS, [plan_id=1594]
            +- HashAggregate(keys=[borough#11], functions=[partial_count(1), partial_sum(fare#16), partial_avg(distance_km#6)])
               +- Project [distance_km#6, fare#16, borough#11]
                  +- BroadcastHashJoin [pickup_zone#2], [zone_id#9], Inner, BuildRight, false, false
                     :- Project [pickup_zone#2, distance_km#6, try_cast(fare#7 as double) AS fare#16]
                     :  +- Filter (((((isnotnull(dropoff_ts#5) AND isnotnull(pickup_ts#4)) AND isnotnull(fare#7)) AND (dropoff_ts#5 > pickup_ts#4)) AND isnotnull(try_cast(fare#7 as double))) AND isnotnull(pickup_zone#2))
                     :     +- FileScan csv [pickup_zone#2,pickup_ts#4,dropoff_ts#5,distance_km#6,fare#7] Batched: false, DataFilters: [isnotnull(dropoff_ts#5), isnotnull(pickup_ts#4), isnotnull(fare#7), (dropoff_ts#5 > pickup_ts#4)..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/spark/work-dir/shared/input/trips.csv], PartitionFilters: [], PushedFilters: [IsNotNull(dropoff_ts), IsNotNull(pickup_ts), IsNotNull(fare), IsNotNull(pickup_zone)], ReadSchema: struct<pickup_zone:int,pickup_ts:timestamp,dropoff_ts:timestamp,distance_km:double,fare:string>
                     +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1589]
                        +- Filter isnotnull(zone_id#9)
                           +- FileScan csv [zone_id#9,borough#11] Batched: false, DataFilters: [isnotnull(zone_id#9)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/spark/work-dir/shared/input/zones.csv], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
```

Your comparison: where the file scans are, which operator is the join and of which kind,
where the exchanges are and why, and what the two plans have in common although they were
written in different languages.

Both plans have two file scans at the bottom, one for `trips.csv` and one for `zones.csv`. Spark only reads the columns it needs: part 2a reads `pickup_zone, pickup_ts, dropoff_ts, fare` and `zone_id, zone_name`, and part 3 also reads `distance_km` and `borough` instead of `zone_name`. Right above the trips scan is a `Filter` and a `Project`, which is my cleaning from part 1 (dropoff after pickup, fare converted with `try_cast` and not null). So both plans start again from the raw CSV and clean it again.

The join is the `BroadcastHashJoin`, an inner join with `BuildRight`. Spark sends the small zones table (25 rows) to every executor and joins it locally with the big trips table, so the trips are not shuffled for the join.

There are three kinds of `Exchange`. The `BroadcastExchange` sends the zones table to the executors. The `Exchange hashpartitioning` sits between the partial and the final `HashAggregate`, because all rows of the same group (day and zone in 2a, borough in part 3) have to end up together before the final count and sum. The `Exchange rangepartitioning` is for the last sort, so the rows come out ordered (by day and zone in 2a, by revenue in part 3).

Both plans are the same pipeline: scan, filter, project, broadcast join, partial aggregate, exchange, final aggregate, exchange, sort. Only the keys, the extra average distance in part 3 and the sort key are different. One was written with the DataFrame API and the other in SQL, but Spark builds the same kind of plan for both, so the language I choose does not change how the query runs.

---

## At scale

With 200 million trips instead of 100,000: what would you keep as it is, and what would you
change first? One paragraph.

I would keep the logic: reading the fare as a string and converting it with `try_cast`, the two cleaning rules, the broadcast join with the small zones table (it stays small even with 200 million trips) and the two-step aggregation, where the partial aggregate makes the data smaller before the shuffle. The first thing I would change is the input. In the plans every part reads the raw CSV text again and runs the cleaning again. Just with more data the cleaning process wil take much more time, so do cleaning externally, save as paraquet and then run the jobs. Maybe see the number of cluster partitions to assign th big job more optimally.

---

## Problems and fixes

What went wrong and how you fixed it, with the actual error messages. If nothing went wrong,
say so.

Only editing the job command to have output logs saved.

