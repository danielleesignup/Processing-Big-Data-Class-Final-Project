# Minimum Wage Policy and Employment Dynamics (2014–2024)

**Researcher:** dl4458  
**Platform:** NYU HPC Dataproc Cluster  
**Engine:** Apache Spark 3.5.3 (Scala)

## Project Overview
This project looks at how state-level minimum wage increases affected labor market outcomes over the last decade. It uses a Big Data approach to process around 1.5 million quarterly records from the Bureau of Labor Statistics (BLS). This data is joined with a dataset of mandatory wage floors to check if the classic "Disemployment Hypothesis" (Stigler, 1946) holds up against more recent data.

The project is designed to handle specific difficulties in economic policy evaluation, such as the fact that states raise wages at different times and the significant impact of the 2020 pandemic on employment numbers.

## Directory Structure
```plaintext
.
├── README.md               # Documentation
├── temp_zip/               # Local staging: contains raw BLS zip and csv files
├── data_ingest/            # Scripts for moving data into HDFS
├── profiling_code/         # Data quality and schema check scripts
├── etl_code/               # Main cleaning and joining logic
├── ana_code/               # Statistical tests and event study models
└── screenshots/            # Output logs and Spark UI execution photos
```

## File Manifest and Logic

### 1. Data Ingestion (/data_ingest)
**ingest_data.sh**: This Bash script looks through the raw files in the `temp_zip` folder. It picks out the 51 "Statewide" and "National Total" files needed for the project and moves them from the local cluster storage into the HDFS environment.
**min_wage_data_ingest.sh**: This Bash script looks through the min_wage_data.csv in the `temp_zip` folder. It moves it from the local cluster storage into the HDFS environment.
### 2. Data Profiling (/profiling_code)
**ProfileData.scala**: This script runs an initial check on the data. It was used to find the "String Trap," which was a problem where currency symbols in the raw files caused sorting errors (where the computer thought "$10.30" was smaller than "$8.75" because of alphabetical sorting).

### 3. ETL and Cleaning (/etl_code)
**CleanQCEW.scala**: This is the main script for data transformation.
* **Unpivoting**: It uses the stack expression to change the "Wide" wage table into a "Long" format that works for time-series analysis.
* **Normalization**: It removes currency symbols and changes the strings into numeric Double types for math operations.
* **Triple Join**: It combines the QCEW employment data, the Area Mapping files, and the Minimum Wage history into one Parquet file.

### 4. Analytics (/ana_code)
**AnalyzeEcon.scala**: This produces summary statistics that compare "Control Group" states (those at the $7.25 federal minimum) against "Treated" states that raised their wages.
**StiglerTest.scala**: This script finds the elasticity of wage hikes compared to employment growth. It checks if there is a real correlation between the size of a raise and later changes in job numbers.
**EventStudyAnalysis.scala**: This uses a "Relative Time" model. It shifts every state to a "Year 0" based on when they first raised their wage. This allows for tracking trends for up to 9 years. It also identifies the 2020 COVID dip so it doesn't get confused with the effects of the wage policy.

## How to Build and Run

### Step 1: Ingestion
Move the raw data from the local staging area (`temp_zip`) into HDFS:
```bash
cd data_ingest
bash ingest_data.sh
bash min_wage_data_ingest.sh
```

### Step 2: Profiling
Run the diagnostic check to make sure the data is clean:
```bash
spark-shell --master yarn --deploy-mode client -i profiling_code/ProfileData.scala
scala> :load profiling_code/ProfileData.scala
scala> ProfileData.main(Array())
```

### Step 3: ETL (Generating the Master Dataset)
Create the cleaned Parquet files that the analysis scripts need:
```bash
spark-shell --master yarn --deploy-mode client -i etl/CleanQCEW.scala
scala> :load etl_code/CleanQCEW.scala
scala> CleanQCEW.main(Array())
```

### Step 4: Analytics
Run the specific economic tests:

**To run the Economic Summary (Control vs. Treated):**
```bash
spark-shell --master yarn --deploy-mode client -i ana_code/AnalyzeEcon.scala
scala> :load ana_code/AnalyzeEcon.scala
scala> AnalyzeEcon.main(Array())
```

**To run the Stigler Elasticity Test:**
```bash
spark-shell --master yarn --deploy-mode client -i ana_code/StiglerTest.scala
scala> :load ana_code/StiglerTest.scala
scala> StiglerTest.main(Array())
```

**To run the Event Study Timeline:**
```bash
spark-shell --master yarn --deploy-mode client -i ana_code/EventStudyAnalysis.scala
scala> :load ana_code/EventStudyAnalysis.scala
scala> EventStudyAnalysis.main(Array())
```

## Where to Find Results
* **Console Output**: The analytic scripts print the final tables and correlation results directly to the terminal.
* **Master Dataset**: The final cleaned data is saved in Parquet format at `/user/dl4458_nyu_edu/etl_output/cleaned_analysis_data`.
* **Screenshots**: Photos of the tables and the Spark UI execution paths are in the `/screenshots` directory.

## Research Conclusion
The analysis showed an elasticity of -0.0059. This is a very small number, which suggests that minimum wage increases over the last ten years did not have a large impact on total employment levels. The Event Study showed that job growth stayed positive for 4 years after a hike. The drop seen in "Year 5" was actually caused by the 2020 pandemic rather than the wage increases.

### Potential Reasons for Negligible Elasticity
1. **Difficulty Isolating Variables**: In economic research, it is very hard to separate the effect of one policy from everything else happening in a state. Changes in local industry, general inflation, and migration can mask the actual impact of a wage change.
2. **Monopsony Power**: Some employers might have "monopsony power," meaning they were already paying workers less than they were worth. In these cases, a wage floor increase might just bring pay closer to a fair market rate without forcing the company to lay anyone off.
3. **Small Incremental Changes**: Most of the wage increases studied were relatively small and spread out over several years. This likely allowed businesses to adjust slowly through small price increases or better efficiency rather than making sudden cuts to their staff.
