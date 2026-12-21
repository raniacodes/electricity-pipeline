#!/bin/bash

#source files
SOURCE="/home/hadoopuser/electricity_project"

#HDFS destination
HDFS_ROOT="/user/hadoopuser/electricity_project/consumption"

echo "loading electricity data"

for FILE in "$SOURCE"/consumption_*_sample.txt
do
    #getting the house id from the filename
    HOUSE=${FILE##*/consumption_}
    HOUSE=${HOUSE%_sample.txt}

    #getting the unique dates from the sample file
    DATES=$(tail -n +2 "$FILE" | cut -f3 | sort -u)

    for DATE in $DATES
    do
        #extracting year, month and day
        YEAR=${DATE:0:4}
        MONTH=${DATE:5:2}
        DAY=${DATE:8:2}

        HDFS_DIR="$HDFS_ROOT/year$YEAR/month$MONTH/day$DAY"
        hdfs dfs -mkdir -p "$HDFS_DIR" || exit 1

        #copying the readings for this date into HDFS
        grep -F $'\t'"$DATE"$'\t' "$FILE" | hdfs dfs -put -f - "$HDFS_DIR/readings_${HOUSE}_${YEAR}_${MONTH}_${DAY}.tsv"

        if [ $? -ne 0 ]; then
            echo "error for house $HOUSE on $DATE"
            exit 1
        fi

        echo "house $HOUSE $DATE uploaded"
    done
done

echo "loading complete"
