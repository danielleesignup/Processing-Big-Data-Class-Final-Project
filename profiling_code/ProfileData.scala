import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object ProfileData {
  def main(args: Array[String]): Unit = {
    // Initialize Spark Session for Dataproc
    val spark = SparkSession.builder
      .appName("Data_Profiling_Audit")
      .getOrCreate()

    import spark.implicits._

    // --- 1. PROFILE QCEW EMPLOYMENT DATA ---
    // We read all statewide files at once using the wildcard (*)
    val qcew = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("/user/dl4458_nyu_edu/data_ingest/raw_qcew/*.csv")

    println("=== QCEW DATA PROFILE ===")
    println(s"Total Records Processed: ${qcew.count()}")
    
    // Audit for Null Values: Critical for ensuring the 'Stigler Test' has complete data
    qcew.select(
      count(when(col("annual_avg_emplvl").isNull, 1)).alias("null_employment_counts"),
      count(when(col("avg_annual_pay").isNull, 1)).alias("null_pay_records"),
      count(when(col("area_fips").isNull, 1)).alias("null_location_fips")
    ).show()


    // --- 2. PROFILE MIN WAGE LOOKUP DATA ---
    val minWageRaw = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("/user/dl4458_nyu_edu/data_ingest/min_wage_lookup/min_wage_data.csv")

    println("=== RAW MIN WAGE PROFILE (PRE-CLEANING) ===")
    // This highlights the 'String Trap': mean/stddev will be NULL because of '$' symbols
    minWageRaw.describe("2014", "2024").show()


    // --- 3. VALIDATION OF THE NUMERIC TRANSFORMATION ---
    // Here we test the fix: stripping characters and casting to Double
    val minWageCleaned = minWageRaw.select(
      $"State",
      regexp_replace($"2014", "\\$", "").cast("double").as("wage_2014"),
      regexp_replace($"2024", "\\$", "").cast("double").as("wage_2024")
    )

    println("=== CLEANED MIN WAGE PROFILE (POST-CASTING) ===")
    // Now mean and stddev will show actual numbers, and Min/Max will be mathematically correct
    minWageCleaned.describe("wage_2014", "wage_2024").show()

    spark.stop()
  }
}
