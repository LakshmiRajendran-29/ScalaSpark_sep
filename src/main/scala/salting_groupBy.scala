import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object salting_groupBy {

  def main(arg:Array[String]):Unit = {

    val sparkconf =  new SparkConf()
    sparkconf.set("spark.app.name","SaltingGroupBY")
    sparkconf.set("spark.sql.shuffle.partitions","100")
    sparkconf.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

    import spark.implicits._

    // Skewed dataset
    val df = List(
                          ("USA", 100),
                          ("USA", 200),
                          ("USA", 300),
                          ("INDIA", 150),
                          ("INDIA", 250),
                          ("FRANCE", 400)
    ).toDF("Country","Amount")

//  val df1 = df.groupBy("Country").agg(sum(col("Amount")).alias("Total_Amount"))

    // Step A: Apply salting (random number 0–9)
    val salted = df.withColumn("salt", floor(rand() * 10))

    // Step B: Partial aggregation by (country, salt)
    val partialAgg = salted.groupBy("country", "salt")
      .agg(sum("amount").as("partial_sum"))

    // Step C: Remove salt & aggregate again
    val finalAgg = partialAgg.groupBy("country")
      .agg(sum("partial_sum").as("total_sum"))

    finalAgg.show(false)



    val numPartitions = partialAgg.rdd.getNumPartitions
    println(s"No of Partitions = $numPartitions")

    val PartitionsSizes: Array[Int] = partialAgg.rdd.glom().map(_.length).collect()
    println(s"Partition Sizes = ${PartitionsSizes.mkString(", ")}")


//    val partitions_Size:  Array[Int] = df1.rdd.glom().map(_.length).collect()
//    println(partitions_Size.mkString(", "))

  }
}
