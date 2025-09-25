import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object joinstype {

  def main(args:Array[String]): Unit ={

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","joins")
    sparkconf.set("spark.master","local[4]")

     val spark = new SparkSession.Builder()
       .config(sparkconf)
       .getOrCreate()

    import spark.implicits._

    val transactions = List((1, 100), (2, 200), (3, 300)).toDF("trans_id", "amount")

    val customers = List((1, "Alice"), (2, "Bob")).toDF("cust_id", "name")

    val join_condition = transactions("trans_id") === customers("cust_id")

    val join_tye = "left"

//    val myjoin = transactions join(customers,Seq("cust_id"), "left")
    val myjoin1 = transactions join(customers,join_condition, join_tye)
      myjoin1.select( col("trans_id"),col("amount"),col("name"))


//    val df = Seq(
//      (1, "100"),
//      (2, "200"),
//      (3, "300")
//    ).toDF("id", "amount_str")
//
//    val df2 = df.withColumn("amount_str", col("amount_str").cast("date")).printSchema()

  }

}
