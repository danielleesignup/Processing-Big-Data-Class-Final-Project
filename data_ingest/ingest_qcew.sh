#!/bin/bash

#Make alias for file path destinations
HDFS_RAW="/user/dl4458_nyu_edu/data_ingest/raw_qcew"
HDFS_LOOKUP="/user/dl4458_nyu_edu/data_ingest/min_wage_lookup"
LOCAL_BASE="/home/dl4458_nyu_edu/final_project/temp_zip"
TEMP_FILE="/tmp/qcew_upload_temp.csv"

hadoop fs -mkdir -p "$HDFS_RAW"
hadoop fs -mkdir -p "$HDFS_LOOKUP"

echo "Starting Ingestion to HDFS..."

#Aggregate only the statewide since country data is included in statewide already
#Loops through the resulting filenames that ends with statewide.csv
find "$LOCAL_BASE" -type f -name "*Statewide.csv" -print0 | while IFS= read -r -d '' file; do
    echo "Processing: $(basename "$file")"
    cp "$file" "$TEMP_FILE"
    hadoop fs -put -f "$TEMP_FILE" "$HDFS_RAW/$(basename "$file")"
done

find "$LOCAL_BASE" -type f -name "*U.S. Total.csv" -print0 | while IFS= read -r -d '' file; do
    echo "Processing National: $(basename "$file")"
    cp "$file" "$TEMP_FILE"
    hadoop fs -put -f "$TEMP_FILE" "$HDFS_RAW/$(basename "$file")"
done

rm -f "$TEMP_FILE"
hadoop fs -put -f "/home/dl4458_nyu_edu/final_project/min_wage_data.csv" "$HDFS_LOOKUP/"

echo "Ingestion Complete."
