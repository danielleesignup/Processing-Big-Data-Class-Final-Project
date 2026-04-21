import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object CleanQCEW {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("QCEW_Final_ETL")
      .getOrCreate()

    import spark.implicits._

    // --- 1. LOAD AND FILTER QCEW DATA ---
    val qcewRaw = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("/user/dl4458_nyu_edu/data_ingest/raw_qcew/*.csv")
      .select(
        col("area_fips"),
        col("year").cast("int"),
        col("annual_avg_emplvl").cast("long"),
        col("oty_annual_avg_emplvl_chg").cast("long"), 
        col("avg_annual_pay").cast("long"),
        col("own_code"),
        col("industry_code")
      )
      .filter("own_code = '0' AND industry_code = '10'") //own code 0 means total all ownership (private + public) and 10 means all industries
      .filter("area_fips LIKE '%000'") //State-level data always ends with 000 so it filters

    // --- 2. LOAD AND UNPIVOT MIN WAGE DATA ---
    // Mapping state names to the 5-digit FIPS used in QCEW
    val stateToFips = typedLit(Map(
      "Alabama" -> "01000", "Alaska" -> "02000", "Arizona" -> "04000", "Arkansas" -> "05000",
      "California" -> "06000", "Colorado" -> "08000", "Connecticut" -> "09000", "Delaware" -> "10000",
      "Florida" -> "12000", "Georgia" -> "13000", "Hawaii" -> "15000", "Idaho" -> "16000",
      "Illinois" -> "17000", "Indiana" -> "18000", "Iowa" -> "19000", "Kansas" -> "20000",
      "Kentucky" -> "21000", "Louisiana" -> "22000", "Maine" -> "23000", "Maryland" -> "24000",
      "Massachusetts" -> "25000", "Michigan" -> "26000", "Minnesota" -> "27000", "Mississippi" -> "28000",
      "Missouri" -> "29000", "Montana" -> "30000", "Nebraska" -> "31000", "Nevada" -> "32000",
      "New Hampshire" -> "33000", "New Jersey" -> "34000", "New Mexico" -> "35000", "New York" -> "36000",
      "North Carolina" -> "37000", "North Dakota" -> "38000", "Ohio" -> "39000", "Oklahoma" -> "40000",
      "Oregon" -> "41000", "Pennsylvania" -> "42000", "Rhode Island" -> "44000", "South Carolina" -> "45000",
      "South Dakota" -> "46000", "Tennessee" -> "47000", "Texas" -> "48000", "Utah" -> "49000",
      "Vermont" -> "50000", "Virginia" -> "51000", "Washington" -> "53000", "West Virginia" -> "54000",
      "Wisconsin" -> "55000", "Wyoming" -> "56000"
    ))

    val minWageRaw = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("/user/dl4458_nyu_edu/data_ingest/min_wage_lookup/min_wage_data.csv")

    // Make the columns 2014-2024 into a "long" format
    // Additional explanation: Uses sql expression to first collapse the 11 columns
    // then converts the CSV (50 rows x 11 columns) into Wide table (550 rows x 2 columns)with some data cleaning
    val minWage = minWageRaw.select($"State", expr(
        s"stack(11, " +
        "'2014', `2014`, '2015', `2015`, '2016', `2016`, '2017', `2017`, " +
        "'2018', `2018`, '2019', `2019`, '2020', `2020`, '2021', `2021`, " +
        "'2022', `2022`, '2023', `2023`, '2024', `2024`)"
      ).as(Seq("year", "min_wage")))
      .withColumn("year", $"year".cast("int"))
      .withColumn("min_wage", regexp_replace($"min_wage", "\\$", "").cast("double"))
      .withColumn("area_fips", stateToFips($"State"))
    // --- 3. DYNAMIC EVENT TIMING LOGIC ---
    val stateWindow = Window.partitionBy("area_fips").orderBy("year")

    // marks first year since 2014 where state min wage hike happened
    val eventYears = minWage
      .withColumn("min_wage_2014", first("min_wage").over(stateWindow))
      .filter($"min_wage" > $"min_wage_2014")
      .groupBy("area_fips")
      .agg(min("year").alias("first_increase_year"))

    // --- 4. THE TRIPLE JOIN ---
    val areaTitles = spark.read.option("header", "true")
      .csv("/user/dl4458_nyu_edu/data_ingest/mappings/area_titles.csv")

    val joinedData = qcewRaw
      .join(areaTitles, Seq("area_fips"), "inner")
      .join(minWage, Seq("area_fips", "year"), "inner")
      .join(eventYears, Seq("area_fips"), "left")

    // --- 5. CREATE ANALYSIS FLAGS ---
    val finalTable = joinedData.withColumn("analysis_period", 
      when($"first_increase_year".isNull, "CONTROL_GROUP")
        .when($"year" < $"first_increase_year", "PRE_INCREASE")
        .otherwise("POST_INCREASE")
    ).withColumn("years_since_first_increase", 
      when($"first_increase_year".isNotNull, $"year" - $"first_increase_year")
      .otherwise(null)
    )

    // --- 6. SAVE OUTPUT ---
    finalTable.write.mode("overwrite")
      .parquet("/user/dl4458_nyu_edu/etl_output/cleaned_analysis_data")

    println("ETL COMPLETE. Preview of Treated States:")
    finalTable.filter($"first_increase_year".isNotNull)
      .select("State", "year", "min_wage", "analysis_period")
      .orderBy("State", "year")
      .show(50)

    spark.stop()
  }
}
