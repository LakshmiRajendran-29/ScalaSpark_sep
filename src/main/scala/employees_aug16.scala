import org.apache.spark
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

object employees_aug16 {

  def main(args: Array[String]): Unit = {
    val config = new SparkConf()
    config.set("spark.app,name", "Spark-Program")
    config.set("spark.master", "local[*]")

    val spark = new SparkSession.Builder()
      .config(config)
      .getOrCreate()

    // Define schema with _corrupt_record
    val schema = StructType(Seq(
      StructField("id", IntegerType, true),
      StructField("name", StringType, true),
      StructField("_corrupt_record", StringType, true) // 👈 special field
    ))

    // Read JSON with PERMISSIVE mode
    val df = spark.read
      .schema(schema)
      .option("mode", "PERMISSIVE")
      .csv("/Users/lakshmirajendran/Downloads/agu16.csv")

    df.show(false)
  }
}
