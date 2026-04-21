import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object AnalyzeEcon {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("Minimum_Wage_Impact_Analysis")
      .getOrCreate()

    import spark.implicits._

    // 1. Load the cleaned Parquet data
    val df = spark.read.parquet("/user/dl4458_nyu_edu/etl_output/cleaned_analysis_data")

    println("=== 1. AGGREGATE SUMMARY: PRE VS POST INCREASE ===")
    // Comparing average job growth and pay across the two periods
    val aggregateStats = df.groupBy("analysis_period")
      .agg(
        avg("oty_annual_avg_emplvl_chg").alias("avg_job_growth"),
        avg("avg_annual_pay").alias("avg_annual_salary"),
        count("*").alias("observation_count")
      ).orderBy("analysis_period")

    aggregateStats.show()

    println("=== 2. EVENT STUDY: TRENDS BY YEARS SINCE INCREASE ===")
    // Tracking how job growth changes for every year after the policy starts
    val eventStudy = df.filter($"analysis_period" === "POST_INCREASE")
      .groupBy("years_since_first_increase")
      .agg(
        avg("oty_annual_avg_emplvl_chg").alias("avg_job_growth_impact"),
        stddev("oty_annual_avg_emplvl_chg").alias("growth_volatility")
      )
      .orderBy("years_since_first_increase")

    eventStudy.show()

    println("=== 3. CORRELATION ANALYSIS ===")
    // Determining the statistical strength of the relationship
    val wageEmplCorr = df.stat.corr("min_wage", "annual_avg_emplvl")
    val wageSalaryCorr = df.stat.corr("min_wage", "avg_annual_pay")

    println(f"Correlation between Min Wage and Total Employment: $wageEmplCorr%1.4f")
    println(f"Correlation between Min Wage and Avg Annual Salary: $wageSalaryCorr%1.4f")

    println("=== 4. TOP 5 STATES BY WAGE GROWTH vs JOB GROWTH ===")
    // Identifying outlier states for case study analysis
    df.groupBy("State")
      .agg(
        (max("min_wage") - min("min_wage")).alias("total_wage_hike"),
        avg("oty_annual_avg_emplvl_chg").alias("avg_growth")
      )
      .orderBy(desc("total_wage_hike"))
      .show(5)

    spark.stop()
  }
}
