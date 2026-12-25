# Lab notes

## 1. How to run it

From the lab folder:

```bash
docker compose -f kafka/docker-compose.yml up -d
bash kafka/create_topics.sh
python kafka/producer.py   
docker exec -u root -it spark bash
```

Then, inside the container:

```bash
spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 /app/spark/streaming_app.py
```

To start again from zero, run `rm -rf /tmp/checkpoints` in the container first.

## 2. Rejected data

Bad events go to `invalid_topic` with the original text and a reason, for example:

```json
{"raw_value":"{\"device_id\": \"sensor-31\", \"event_time\": \"2025-12-17T12:54:07.063068\", \"temperature\": -999, \"country\": \"France\"}","reason":"temperature_out_of_range"}
```

It was rejected because -999 is not a real temperature. I reject everything below -30.

## 3. Window outputs

All three count events per `device_id`, with a 10-minute watermark.

**Tumbling**: 5 minutes, `append`

```
|{2025-12-17 11:35:00, 2025-12-17 11:40:00}|sensor-5 |2    |
```

**Sliding**: 5 minutes, every 1 minute, `update`

```
|{2025-12-17 11:44:00, 2025-12-17 11:49:00}|sensor-8 |2    |
```

**Session**: 2-minute gap, `append`

```
|{2025-12-17 11:38:07.06702, 2025-12-17 11:40:07.06702}  |sensor-5 |1    |
|{2025-12-17 11:35:07.069182, 2025-12-17 11:37:07.069182}|sensor-5 |1    |
```

`update` shows the counts right away. `append` waits until the window is finished.

Session windows do not work with `update`. I got this error, so I used `append`:

```
Update output mode not supported for session window on streaming DataFrames/DataSets
```

## 4. Comparison

Same two events of sensor-5, at 11:35:07 and 11:38:07:

| Window | Result | Use case |
|---|---|---|
| Tumbling | Same box (11:35-11:40), count 2 | A report every 5 minutes |
| Sliding | Each event is in 5 boxes. Both are together in the ones starting at 11:34 and 11:35 | Moving count for alerts |
| Session | 3 minutes apart, more than the 2-minute gap, so 2 sessions | Activity of a user or device |

An event exactly at 11:40:00 goes in 11:40-11:45, because the start is included and the end is not.

## 5. Watermark and late events (worked example)

The latest valid event is at 13:29:07, so the watermark is 13:29:07 - 10 minutes = **13:19:07**.

- A new event at **11:32:00** is too late: its windows ended before 13:19:07, so it is ignored.
- A new event at **13:28:00** is out of order but not too late: its windows are still open, so it is counted.
