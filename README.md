# Electricity pipeline

Loads smart meter readings into Hadoop and works out how much power each house uses. Built for my Big Data course at Sheridan in fall 2026.

Meter files can go in two ways. `load_consumption.sh` puts them into HDFS in year/month/day folders, or the Kafka producer picks up new files from a folder as they arrive and the consumer saves them to HDFS as Parquet.

The meters are cumulative, so usage for a day or an hour is the highest reading minus the lowest. I answered the same questions (average day per house, busiest hour) with MapReduce first and then with Spark, which took a lot less code. Hive handles April 2015 day by day and lines up each house's last 30 days with the weather in its region.

`security/` has the steps for putting the house info file in an encrypted HDFS zone that only one user can read.

## Running it

You need a Hadoop cluster with Kafka, Hive and Spark. The paths and the `hd-master` hostname are from my setup, so change those first.

```
bash ingest/load_consumption.sh

python3 ingest/producer.py electricity-meter-readings
python3 ingest/consumer_loadtoHDFS.py electricity-meter-readings

spark-submit spark/electricity_analysis.py
```

`hive/electricity.sql` is meant to be run in Beeline a block at a time.

## Data

The readings are a modified version of the HUE dataset (Stephen Makonin, Hourly Usage of Energy for buildings in British Columbia, https://doi.org/10.7910/DVN/N3HGRN). The files are too big to include here.
