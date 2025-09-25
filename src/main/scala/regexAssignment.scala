import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object regexAssignment {
  def main(args: Array[String]): Unit = {
    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name", "regex")
    sparkconf.set("spark.master", "local[*]")

    val spark = new SparkSession.Builder()
      .config(sparkconf)
      .getOrCreate()
    import spark.implicits._



//    • Use regex_extract to extract the street number, street name, and apartment number from
//      full_address.




//    • Convert the state column to uppercase.
//    • Filter out addresses where city starts with "New" and zipcode ends with "00".
//    • Group by state and calculate:
//      o The total count of distinct cities in each state.
//    o The minimum and maximum street numbers for each state.
//    • Drop duplicate addresses based on full_address.


  }
}