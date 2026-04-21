#!/bin/bash

#Make alias for file path destinations
HDFS_RAW="/user/dl4458_nyu_edu/data_ingest/raw_qcew"
HDFS_LOOKUP="/user/dl4458_nyu_edu/data_ingest/min_wage_lookup"

echo "Putting min_wage_data.csv into hdfs..."

hadoop fs -put -f "/home/dl4458_nyu_edu/final_project/temp_zip/min_wage_data.csv" "$HDFS_LOOKUP/"

echo "Ingestion Complete."
