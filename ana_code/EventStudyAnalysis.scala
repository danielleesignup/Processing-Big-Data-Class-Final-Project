import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object EventStudyAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("Event_Study_Trend_Analysis")
      .getOrCreate()

    import spark.implicits._

    // 1. Load the cleaned Parquet data
    val df = spark.read.parquet("/user/dl4458_nyu_edu/etl_output/cleaned_analysis_data")

    println("=== TEST 3: THE EVENT STUDY TREND (POST-HIKE TIMELINE) ===")
    
    // We group by 'years_since_first_increase' to see how the market 
    // behaves 1, 2, 3, and 4 years after the policy change.
    val trend = df.filter($"analysis_period" === "POST_INCREASE")
      .groupBy("years_since_first_increase")
      .agg(
        avg("oty_annual_avg_emplvl_chg").alias("avg_job_growth"),
        count("State").alias("number_of_states_in_year")
      )
      .orderBy("years_since_first_increase")

    trend.show()

    // 2. Identifying the "Exogenous Shock" (COVID-19)
    println("=== ANOMALY DETECTION: YEAR 5 VOLATILITY ===")
    
    val yearFiveCheck = df.filter($"years_since_first_increase" === 5)
      .select("State", "year", "oty_annual_avg_emplvl_chg")
      .orderBy("oty_annual_avg_emplvl_chg")

    println("Bottom 5 states in Relative Year 5 (The 2020 Shock):")
    yearFiveCheck.show(5)

    spark.stop()
  }
}
