import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ DateType,TimestampType, StringType, IntegerType,StructField, StructType}

object airlinesFlights {

  def main(args: Array[String]): Unit = {
    val sparkconf =new SparkConf()
    sparkconf.set("spark.app,name","Spark-Program")
    sparkconf.set("spark.master","local[*]")

    val spark = new SparkSession.Builder()
      .config(sparkconf)
      .getOrCreate()

    val schema = StructType(List(
      StructField("flight_id", StringType, nullable = true),
      StructField("airline", StringType, nullable = true), // parse later
      StructField("origin_code", StringType, nullable = true),
      StructField("origin_city", StringType, nullable = true),
      StructField("destination_code", StringType, nullable = true),
      StructField("destination_city", StringType, nullable = true),
      StructField("flight_date", DateType, nullable = true),
      StructField("scheduled_departure", TimestampType, nullable = true),
      StructField("actual_departure", TimestampType, nullable = true),
      StructField("scheduled_arrival", TimestampType, nullable = true),
      StructField("actual_arrival", TimestampType, nullable = true),
      StructField("arrival_delay_mins", IntegerType, nullable = true),
      StructField("delay_reason", StringType, nullable = true),
      StructField("status", StringType, nullable = true),
      StructField("passenger_count", IntegerType, nullable = true),
      StructField("compensation_usd", IntegerType, nullable = true),
    ))

    val dfRaw = spark.read
      .format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .option("path", "/Users/lakshmirajendran/Downloads/airline_flights_5000.csv")
      .schema(schema)
      .load()

//    Calculate total delay per flight.

    // Compute compensation per flight record
    val dfWithCompensation = dfRaw.withColumn(
      "passenger_compensation_usd",
      (col("arrival_delay_mins") / 15 * 10 * col("passenger_count")).cast("double")

      // 1 unit = 15 mins “delay units” 30 / 15 = 2 units.
      //$10 compensation per passenger.
    )

    //  Aggregate totals
    val totalDelay = dfWithCompensation
      .groupBy("origin_code", "destination_code", "flight_date", "destination_city", "delay_reason")
      .agg(
        sum("arrival_delay_mins").alias("total_arrival_delay_mins"),
        round(sum("passenger_compensation_usd")).alias("total_passenger_compensation_usd")
      )

    // Categorize delay reasons
    val dfDelayReasons = totalDelay.withColumn(
      "delay_category",
      when(col("delay_reason").isin("Weather", "Fog", "Storm"), "Weather")
        .when(col("delay_reason").isin("Technical", "Maintenance"), "Technical")
        .when(col("delay_reason").isin("Crew", "Pilot", "Staff"), "Crew")
        .otherwise("Other")
    )

    //  Show result
//    dfDelayReasons.show(false)
    dfDelayReasons
      .write
      .mode("overwrite") // or "append"
      .format("orc")
      .partitionBy("flight_date", "origin_code")
      .save("/Users/lakshmirajendran/Downloads/Airlines/")

//    Categorize delays into weather-related, technical, crew based on delay_reason.
//    Compute passenger compensation based on delay time (custom formula).
//    Partitioned output by flight_date and airport_code in ORC format.

  }

}
