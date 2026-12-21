-- ---------------------------------------------------------------------
-- database
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS electricity;
USE electricity;

-- Consumption files sit in yearYYYY/monthMM/dayDD sub-folders, so Hive
-- must be told to read files inside sub-folders.
SET hive.mapred.supports.subdirectories=true;
SET mapreduce.input.fileinputformat.input.dir.recursive=true;

-- ---------------------------------------------------------------------
-- external tables over the files already in HDFS
-- (EXTERNAL = Hive reads the files where they are; dropping the table
--  does not delete the data)
-- ---------------------------------------------------------------------

-- Meter readings (tab separated, 6 fields, no header in our files)
CREATE EXTERNAL TABLE IF NOT EXISTS consumption (
    log_id          BIGINT,
    house_id        INT,
    condate         STRING,   -- YYYY-MM-DD
    contime         STRING,   -- HH:MM:SS
    energy_reading  DOUBLE,   -- cumulative kWh
    flag            INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/hadoopuser/electricity_project/consumption';

-- House information (comma separated, has a header line).
-- Only the first 7 fields are needed; region is the 7th field.
CREATE EXTERNAL TABLE IF NOT EXISTS house_info (
    house          INT,
    first_reading  STRING,
    last_reading   STRING,
    cover          DOUBLE,
    house_type     STRING,
    facing         STRING,
    region         STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hadoopuser/electricity_project/houseinfo'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Hourly weather, one partition per region (YVR, WYJ).
-- Partitioning by region means a new weather station is just one more
-- partition, which scales to many regions.
CREATE EXTERNAL TABLE IF NOT EXISTS weather (
    wdate        STRING,
    whour        INT,
    temperature  DOUBLE,
    humidity     INT,
    pressure     DOUBLE
)
PARTITIONED BY (region STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count'='1');

ALTER TABLE weather ADD IF NOT EXISTS
    PARTITION (region='YVR') LOCATION '/user/hadoopuser/electricity_project/weather/YVR';
ALTER TABLE weather ADD IF NOT EXISTS
    PARTITION (region='WYJ') LOCATION '/user/hadoopuser/electricity_project/weather/WYJ';

-- Quick checks
SELECT * FROM consumption LIMIT 5;
SELECT house, region FROM house_info;
SELECT region, COUNT(*) FROM weather GROUP BY region;

-- ---------------------------------------------------------------------
-- total daily consumption for every day of April 2015
-- Readings are cumulative, so a day's usage = highest reading of the day
-- minus lowest reading of the day.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS april2015_daily;

CREATE TABLE april2015_daily AS
SELECT  house_id,
        condate                                          AS reading_date,
        ROUND(MAX(energy_reading) - MIN(energy_reading), 3) AS daily_kwh
FROM    consumption
WHERE   condate BETWEEN '2015-04-01' AND '2015-04-30'
GROUP BY house_id, condate;

SELECT * FROM april2015_daily ORDER BY house_id, reading_date;
-- Proof there are 30 rows per house
SELECT house_id, COUNT(*) AS days FROM april2015_daily GROUP BY house_id;

-- ---------------------------------------------------------------------
-- each house's most recent 30 days, with the average
-- daily temperature of the house's region
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS recent30_daily_temp;

-- The automatic map join ran out of memory in its local task on our
-- cluster (MapredLocalTask error), so joins run as normal MapReduce joins.
SET hive.auto.convert.join=false;

CREATE TABLE recent30_daily_temp AS
WITH daily AS (                       -- usage per house per day
    SELECT  house_id,
            condate AS reading_date,
            MAX(energy_reading) - MIN(energy_reading) AS daily_kwh
    FROM    consumption
    GROUP BY house_id, condate
),
ranked AS (                           -- 1 = newest day for that house
    SELECT  d.*,
            ROW_NUMBER() OVER (PARTITION BY house_id
                               ORDER BY reading_date DESC) AS day_rank
    FROM    daily d
),
daily_temp AS (                       -- average temperature per region per day
    SELECT  region, wdate, AVG(temperature) AS avg_temp
    FROM    weather
    GROUP BY region, wdate
)
SELECT  r.house_id,
        h.region,
        r.reading_date,
        ROUND(r.daily_kwh, 3)  AS daily_kwh,
        ROUND(t.avg_temp, 1)   AS avg_daily_temp_c
FROM    ranked r
JOIN    house_info h  ON h.house = r.house_id
LEFT JOIN daily_temp t ON t.region = h.region
                      AND t.wdate  = r.reading_date
WHERE   r.day_rank <= 30;

SELECT * FROM recent30_daily_temp ORDER BY house_id, reading_date;
-- Proof there are 30 rows per house
SELECT house_id, region, COUNT(*) AS days
FROM recent30_daily_temp GROUP BY house_id, region;
