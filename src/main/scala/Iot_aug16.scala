import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DateType,StructType, StructField, StringType, DoubleType,IntegerType }

object Iot_aug16 {

     def main(args: Array[String]): Unit = {

  val sparkconf = new SparkConf()
  sparkconf.set("spark.app.name","Spark-Iot")
  sparkconf.set("spark.master","local[*]")

  val spark = new SparkSession.Builder()
    .config(sparkconf)
    .getOrCreate()

  import spark.implicits._

  val schema = StructType(List(
    StructField("device_id",StringType,nullable =true)  ,
    StructField("household_id",StringType, nullable = true),
    StructField("date",DateType,nullable = true),
    StructField("hour",IntegerType, nullable = true),
    StructField("consumption_kwh", DoubleType, nullable = true),
    StructField("tariff_plan", StringType , nullable = true),
    StructField("cost_usd", DoubleType, nullable =true ),
    StructField("_corrupt_record", StringType, nullable = true)

  ))

  val dfRaw = spark.read
    .format("CSV")
    .option("header", true)
    .option("mode","PERMISSIVE")
    .schema(schema)
    .option("path", "/Users/lakshmirajendran/Downloads/iot_energy_consumption.csv")
    .load()

  //

  val df1 = dfRaw.withColumn( "device_id", trim(col("device_id")))
    .withColumn("household_id", trim(col("household_id")))
    .withColumn("date",trim(col("date")))
    .withColumn("hour",trim(col("date")))
    .withColumn("consumption_kwh",trim(col("consumption_kwh")))
    .withColumn("tariff_plan",trim(col("tariff_plan")))
    .withColumn("cost_usd",trim(col("cost_usd")))

       // Hourly aggregation

       val hourly_agg = df1.groupBy("household_id","date","hour")
         .agg(
           round(sum(col("consumption_kwh")),2).alias("Total_Hourly_consumption"),
           sum(col("cost_usd")).alias("Total_Hourly_cost")

         )

//       Daily aggregation

       val daily_agg = df1.groupBy("household_id","date")
         .agg(
           round(sum(col("consumption_kwh")),2).alias("Total_Daily_consumption"),
           sum(col("cost_usd")).alias("Total_Daily_const")
         )

//       Compute average daily consumption per household

       val avg_daily_consumption = daily_agg
         .groupBy("household_id")
         .agg(
           round(avg("Total_Daily_consumption"),2).alias("Avg_Daily_Consumption")
         )

//       Join daily consumption with household average

        val dailyWithAvg = daily_agg.join(avg_daily_consumption,Seq("household_id"), "left")
          .withColumn("deviation",round((col("Total_Daily_consumption") - col("Avg_Daily_Consumption"))/col("Avg_Daily_Consumption"),2))

       dailyWithAvg

// Detect anomalies (>50% deviation)

       val anomalies =dailyWithAvg.filter(abs(col("deviation")) > 0.5)



//Aggregate daily consumption per household
       val dailyAgg = df1
         .groupBy("household_id", "date", "tariff_plan")  // include tariff_plan for join
         .agg(sum("consumption_kwh").alias("total_daily_consumption"))



       // Join with tariff reference table
       val dailyWithTariff = dailyAgg
//To drop null
//       val df2 = df1.na.drop()

       // Aggregate hourly and daily consumption per household.


//       val agg_daily_usage = df1.groupBy("date","household_id")
//         .agg(
//           sum(col("consumption_kwh")).alias("total_hourly_consumption"),
//           sum(col("cost_usd")).alias("total_hourly_cost")
//         )
//
//       val agg_hourly_usage = df1.groupBy("date","household_id","hour")
//         .agg(
//           sum(col("consumption_kwh")).alias("total_daily_consumption"),
//           sum(col("cost_usd")).alias("total_daily_cost")
//         )
//

//       	Detect anomalies where daily consumption deviates > 50% from the household's average.
//
//       val avgDaily = df1
//         .groupBy("household_id")
//         .agg(round(avg(col("consumption_kwh"))).alias("avg"))
//
//       val dailyConsumption = df1
//         .groupBy("date","household_id")
//         .agg(sum(col("consumption_kwh")).alias("DailyConsumtion"))
//
//
//       val joinDF = df1.join(avgDaily, df1("household_id" )=== avgDaily("household_id"), "left" )
//
//       val finalDF = joinDF.select(col("*"),cost_usd)
//       finalDF.show()
//


//
//       val find_dup = df1.groupBy("household_id").count().filter("count == 1").count()
//
//       println(s"the no of Count is $find_dup")

//       df1.select(df1.columns.map(c => count(col(s"$c").isNull.cast("int")).alias(c)): _*).show()

//       val dfStringCols = df.select(
//         df.columns.map(c => col(s"`$c`").cast("string").alias(c)): _*
//       )


   //  println(s"the count of the $df1")

}
}
