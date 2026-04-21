import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object StiglerTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("Stigler_Hypothesis_Test")
      .getOrCreate()

    import spark.implicits._

    // 1. Load the cleaned Parquet data
    val df = spark.read.parquet("/user/dl4458_nyu_edu/etl_output/cleaned_analysis_data")

    println("=== TEST 1: THE WAGE FLOOR EFFECT (STIGLER 1946) ===")
    // Stigler predicts that the minimum wage acts as a binding floor.
    // We check if the 'POST_INCREASE' states actually saw a significant lift 
    // in average pay compared to the 'CONTROL_GROUP' states.
    
    val wageImpact = df.groupBy("analysis_period")
      .agg(
        avg("avg_annual_pay").alias("mean_annual_salary"),
        min("min_wage").alias("wage_floor"),
        max("min_wage").alias("wage_ceiling")
      ).orderBy("analysis_period")

    wageImpact.show()

    println("=== TEST 2: EMPLOYMENT ELASTICITY (THE DIS-EMPLOYMENT HYPOTHESIS) ===")
    // Stigler's core prediction: Higher wages = Lower employment growth.
    // We calculate the correlation between the % change in Min Wage and the % change in Employment.
    
    val stateYearWindow = Window.partitionBy("State").orderBy("year")
    
    val elasticityDF = df.withColumn("prev_min_wage", lag("min_wage", 1).over(stateYearWindow))
      .withColumn("wage_increase_pct", ($"min_wage" - $"prev_min_wage") / $"prev_min_wage")
      .filter($"wage_increase_pct" > 0) // Only look at years where a hike actually happened

    val correlation = elasticityDF.stat.corr("wage_increase_pct", "oty_annual_avg_emplvl_chg")
    
    println(f"Empirical Elasticity (Wage Hike %% vs. Employment Change): $correlation%1.4f")
    println("Interpretation: A negative value supports Stigler; a positive value suggests labor absorption.")

    println("=== TEST 3: COMPARATIVE ANALYSIS (STAGGERED DiD SUMMARY) ===")
    // Comparing the absolute job growth difference between Control and Treated states.
    
    df.groupBy("analysis_period")
      .agg(
        avg("oty_annual_avg_emplvl_chg").alias("avg_job_growth_delta"),
        stddev("oty_annual_avg_emplvl_chg").alias("growth_variance")
      ).show()

    spark.stop()
  }
}
