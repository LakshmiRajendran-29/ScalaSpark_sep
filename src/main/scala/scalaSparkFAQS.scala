import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object scalaSparkFAQS {

  def main(arg:Array[String]): Unit ={

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","FAQS")
    sparkconf.set("spark.master","local[*]")
//    sparkconf.set("spark.sql.shuffle.partitions","10")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()


    import spark.implicits._

//    val data = List(
//      ("Karthik", "karthik@gmail.com", "2023-12-12", "Data Engineer", 85000),
//      ("Veer", "veer@yahoo.com", "2022-11-01", "Business Analyst", 65000),
//      ("Veena", "veena@company.org", "2024-06-15", "Data Scientist", 105000),
//      ("Vinay", "vinay@gmail.com", "2025-01-11", "Intern", 25000),
//      ("Vijay", "vijay@hotmail.com", "2020-05-22", "Senior Manager", 34000)).
//      toDF("name", "email", "join_date", "designation", "salary")
//
//    val data_df1 = data.withColumn("join_date",to_date(col("join_date"),"yyyy-MM-dd"))
//    data_df1.show()

//Sample data

//    Question

//
//   Fill missing values with a default value
//    in ScalaSpark Handling Null Values
//val df_filled = missing_data.na.fill(Map("salary" -> 0))


//    # Question 7: How do you apply a custom function to a DataFrame column using UDF? #

//    # Define UDF to convert department to uppercase

val df_data =  List(("John", 22, "manager"),
                 ("Doe", 25,"hr"),
                ("Jane", 32,"Engineer"),
               ("Mary", 30, "Analyst")
         ).toDF("Name","Age","Designation")

    def convertUpperCase(column: String): String = if (column != null) column.toUpperCase else null

    val convertUpperCaseUDF = udf(convertUpperCase _)

    val df_transformed = df_data
      .withColumn("Name_upper", convertUpperCaseUDF(col("Name")))
      .withColumn("Gender_upper", convertUpperCaseUDF(col("Designation")))
      .na.fill(Map("Age" -> 0))

    df_transformed.show(false)
  }

}
