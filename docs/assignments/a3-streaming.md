# A3: Streaming

**Chapter:** 9 · **Data:** live Wikipedia edits (Wikimedia EventStreams), or simulated mobile money payments through Kafka · **Time needed:** about 8 hours · **Choice assignment:** released day 10, due day 13 (choose A3 **or** [A4](a4-geospatial.md))

## Goal

Build a streaming application that survives failures, uses event-time windows and watermarks, and saves its results reliably. Show that you understand what it guarantees and what it does not.

## Tasks

1. **Bringing data in (15%).** Connect the live stream to Spark, either with the file "bridge" from Chapter 9 or with Kafka. Run it for at least 20 minutes and keep all the raw events.
2. **Metrics per minute (25%).** Every minute, for each wiki, report: the number of edits, the share made by bots, the approximate number of different editors (`approx_count_distinct`), and the average size of the change (`length.new` minus `length.old`, where available). Use event time, with a watermark whose length you justify.
3. **Alerts (20%).** Detect "edit bursts": a page edited at least 5 times by at least 3 different users within 10 minutes. Save these alerts separately.
4. **Surviving failures (20%).** Save the raw events as Parquet (or Delta) with a checkpoint. Stop the query in the middle and start it again. Prove that no event was lost or saved twice, for example by checking the event IDs (`meta.id`).
5. **Sketches (10%).** Write reservoir sampling and a Count-Min Sketch in Python and run them on the saved events. Compare the sketch's top 20 pages with the exact counts.
6. **Report (10%).** Explain your choice of output modes, the trade-offs of your watermark, the delay you observed (from `lastProgress`), and what would change for a real mobile money fraud system.

## Alternative: simulated mobile money

Use the Faker generator from [Where to find big data](../resources/data-sources.md) with Kafka (the Docker setup is in `labs/`). Make 10% of the events arrive 1 to 30 minutes late, and show how your watermark deals with them.
