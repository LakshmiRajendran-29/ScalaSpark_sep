import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, when}

object classjun6 {

  def main(args: Array[String]): Unit = {

    val sparkconf = new SparkConf()
      sparkconf.set("saprk.app.name","Spark-Program")
      sparkconf.set("spark.master","local[*]")

      val spark=SparkSession.builder()
        .config(sparkconf)
        .getOrCreate()

    val df=spark.read.format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
      .load()

    val df1 = df.select(
      col("Name"),
      col("Age"),
      col("salary"),
        when (col("salary")>5000,"Rich").otherwise("Poor").alias("Social Status"))

    df.createTempView("SocialStatus")

    val df3 = spark.sql(
      """
        select
        Name,
        Age,
        salary,
        CASE
            WHEN salary > 5000 THEN " RICH"
            ELSE "POOR"
            END As Social_Status
            from SocialStatus
        """)

      df3.show(40,false)

  }
}
