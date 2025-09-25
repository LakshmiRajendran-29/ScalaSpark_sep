import org.apache.hadoop.hdfs.server.datanode.DiskBalancerWorkStatus
import org.apache.spark.{SPARK_BRANCH, SparkConf}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, _}

object ClassParticalJune7 {
  def main(args: Array[String]): Unit = {

    val sparkconf = new SparkConf()
    sparkconf.set("saprk.app.name","Spark-Program")
    sparkconf.set("spark.master","local[*]")

    val spark=SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

  import spark.implicits._


//    val df=spark.read.format("csv")
//      .option("header",true)
//      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
//      .load()

//   Question 1: is_adult which is true if the age is greater than or equal
//to 18
//    val Employees = List((1,"Asha",13),(2,"Balu",23),(3,"Chitra",34),(4,"Devi",45))
//
//    val DatatoDF = spark.createDataFrame(Employees)
//
//    val addCol = DatatoDF.toDF("ID","Name","Age")
//
//      addCol.select(col("Name"),col("ID"),col("Age"),when (col("Age")>=18,"Adult").otherwise("Young").alias("Age_Status"))
//
//    addCol.createOrReplaceTempView("Age_Criteria")
//
//    spark.sql(
//      """
//        SELECT Name,ID,Age,
//        CASE
//        when Age>=18 THEN "Adult"
//        ELSE "Young"
//        END AS Age_Status
//        FROM Age_Criteria
//        """)
//
////Question 2
//val grades = List((1, 85), (2, 42), (3, 73)).toDF("Stu_ID","Score")
//
//    grades.select(
//      col("Stu_ID"),
//        col("Score"),
//        when (col("Score")>50,"Pass").otherwise("FAIL").alias("MarkStatus"))
//
//grades.createOrReplaceTempView("Grade")
//
//    spark.sql(
//      """
//         select Stu_ID,
//         Score,
//         CASE
//         WHEN Score> 50 THEN "Pass"
//         ELSE "Fail"
//         END As MarkStatus
//        FROM Grade
//        """)
//
//    //Question 3
//
//    val transactions = List(
//      (1, 1000),
//      (2, 200),
//      (3, 5000)
//    )
//
//    val DatatoDataFrames = spark.createDataFrame(transactions)
//    val addColu = DatatoDataFrames.toDF("transaction_id","amount")
//
//    addColu.select(
//      col("transaction_id"),
//      col("amount").alias("Amount"),
//      when (col("amount") > 1000,"High BALANCE").
//      when (col("amount") >= 500 && col("amount")  <= 1000,"Medium BALANCE").otherwise("LOW").alias("AccountBalance")
//
//
//    )
//
//    //Question: How would you add a new column price_range with values"Cheap" if price is less than 50,
//    //"Moderate" if price is between 50 and 100, and"Expensive" otherwise?
//
//    val products = List(
//      (1, 30.5),
//      (2, 150.75),
//      (3, 75.25)
//    ).toDF("product_id","price")
//
//   products.select(col("product_ID"),col("price"),when(col("price")<50,"Cheap")
//     .when(col("price")>=50 && col("price") <=100 ,"Moderate")
//     .otherwise("Expensive").alias("Price_Range"))
//
//
//    //Question: How would you add a new column is_holiday which is true if the date is"2024-12-25" or
//    //"2025-01-01", and false otherwise?
//
//    val events = List(
//      (1,"2024-07-27"),
//      (2,"2024-12-25"),
//      (3,"2025-01-01")
//    )
//
//    val dtodf = spark.createDataFrame(events)
//    val addcol= dtodf.toDF("event_id","date")
//
//    addcol.select(col("event_id"),col("date"),
//      when(col("date") === "2024-12-25" || col("date") === "2025-01-01","True").otherwise("False").alias("is_holiday"))
//
//
//    //Question: How would you add a new column stock_level with values"Low" if quantity is less than
//    //10,"Medium" if quantity is between 10 and 20, and"High" otherwise?
//
//    val inventory = List(
//      (1, 5),
//      (2, 15),
//      (3, 25)
//    ).toDF("item_id","quantity")
//
//    inventory.select(col("item_id"),col("quantity"),when(col("quantity")<10,"Low")
//      .when(col("quantity").between(10,20),"Medium" ).otherwise("High").alias("Stock_Level")).show()
//
////Question: How would you add a new column email_provider with
//    //values"
//    //Gmail"
//    //if email contains
//    //"gmail","Yahoo" if email contains"yahoo", and"Other" otherwise?
//
//    val customers = List(
//      (1,"john@gmail.com"),
//      (2,"jane@yahoo.com"),
//      (3,"doe@hotmail.com")
//    ).toDF("customer_id","email")
//
//    customers.select(col("customer_id"), col("email"), when (col("email").contains("gmail"),"Gmail")
//      .when (col("email").contains("yahoo"),"Yahoo").when (col("email").contains("hotmail"),"HotMail").otherwise("NotListed")
//      .alias("email_Provider"))

    //Question: How would you add a new column season with values"Summer" if order_date is in June,
    //July, or A

//    val orders = List(
//      (1,"2024-07-01"),
//      (2,"2024-12-01"),
//      (3,"2024-05-01")
//    ).toDF("order_id","order_date")
//
//    orders.select(col("order_id"),col("order_date"),when(month(to_date(col("order_date"))) isin(6,7,8),"Summer").
//      when(month(to_date(col("order_date"))) isin(9,10,11),"Autumn").
//      when(month(to_date(col("order_date"))) isin(12,1,2),"Winter").otherwise("Spring").alias("Seasons")).show()
//
//
//

//Question: How would you add a new column discount with values 0 if amount is less than 200, 10 if
//amount is between 200 and 1000, and 20 if amount is greater than 1000?
//    val sales = List(
//      (1, 100),
//      (2, 1500),
//      (3, 300)
//    ).toDF("sale_id","amount")
//
//    sales.select(col("sale_id"),col("amount"),when (col("amount") < 200, "0% ")
//      .when (col("amount") between(200,1000), "10% ").when (col("amount") > 1000, "20% ")
//      .otherwise("NA").alias("Discounts")).show()

//    //Question: How would you add a new column is_morning which is true if login_time is before 12:00,
//    //and false otherwise?
//
//    val logins = List(
//      (1,"09:00"),
//      (2,"18:30"),
//      (3,"14:00")
//    ).toDF("login_id","login_time")
//
//    logins.select(col("login_id"),col("login_time"),when(col("login_time") > "12:00", "True").otherwise("False").alias("is_morning")).show()
//
////    Question: How would you add a new column category with values"Young &amp; Low Salary" if age is less
//    //than 30 and salary is less than 35000,"Middle Aged &amp; Medium Salary" if age is between 30 and 40
//    //and salary is between 35000 and 45000, and"Old &amp; High Salary" otherwise?
//
//    val employees = List(
//      (1, 25, 30000),
//      (2, 45, 50000),
//      (3, 35, 40000)
//    ).toDF("employee_id","age","salary")
//
//    employees.select(col("employee_id"),col("age"),col("salary"),when(col("age")< 30 && col("salary") < 35000, "Young &amp; Low Salary").
//      when(col("age"). between (30,40) && col("salary"). between(35000,45000), "Middle Aged &amp; Medium Salary").
//      otherwise("Old &amp; High Salary").alias("category")).show(20,false)
//

    //Question: How would you add two new columns, feedback with values"Bad" if rating is less than 3,
    //"Good" if rating is 3 or 4, and"Excellent" if rating is 5, and is_positive with values true if rating is
    //greater than or equal to 3, and false otherwise?
//
//    val reviews = List(
//      (1, 1),
//      (2, 4),
//      (3, 5)
//    ).toDF("review_id","rating")
//
//    reviews.select(col("review_id"),col("rating"),
//      when(col("review_id")<3,"Bad").when(col("review_id").between(3,4),"Good").
//      when(col("review_id") === 5 ,"Excellent").otherwise("NA").alias("FeedBack"),
//      when(col("rating") >= 3, true).otherwise(false).alias("is_Positive")).show()

////Question: How would you add a new column content_category with values"Animal Related" if
//    //content contains"fox","Placeholder Text" if content contains"Lorem", and"Tech Related" if
//    //content contains"Spark"?
//
//    val documents = List(
//      (1,"The quick brown fox"),
//      (2,"Lorem ipsum dolor sit amet"),
//      (3,"Spark is a unified analytics engine")
//    ).toDF("doc_id","content")
//
//    documents.select(col("doc_id"),col("content"),
//      when(col("content").contains("fox"),"Animal Related").
//        when(col("content").contains("Lorem"),"Placeholder Text").
//        when(col("content").contains("Spark"),"Tech Related").otherwise("NA").alias("content_category")).show()

//Question: How would you add a new column task_duration which is"Short" if the difference
    //between end_date and start_date is less than 7 days,"Medium" if it is between 7 and 14 days, and
    //"Long" otherwise?

//    val tasks = List(
//      (1,"2024-07-01","2024-07-10"),
//      (2,"2024-08-01","2024-08-16"),
//      (3,"2024-09-01","2024-09-05")
//    ).toDF("task_id","start_date","end_date")
//
//      tasks.select(col("task_id"),col("start_date"),col("end_date"),
//        when(datediff(to_date(col("end_date")),to_date(col("start_date"))) < 7, "Short").
//          when(datediff(to_date(col("end_date")),to_date(col("start_date"))).between(7,14),"Medium").otherwise("Long").alias("task_duration")).show()

////Question: How would you add a new column order_type with values"Small &amp; Cheap" if quantity is
//    //less than 10 and total_price is less than 200,"Bulk &amp; Discounted"
//    // if quantity is greater than or equal
//    //to 10 and total_price is less than 200, and"Premium Order" otherwise?
//
//    val orders = List(
//      (1, 5, 100),
//      (2, 10, 150),
//      (3, 20, 300)
//    ).toDF("order_id","quantity","total_price")
//
//    orders.select(col("order_id"),col("quantity"),col("total_price"),when(col("quantity") < 10 && col("total_price") < 200, "Small &amp; Cheap")
//    .when(col("quantity") >= 10 && col("total_price") >= 200, "Bulk &amp; Discounted").otherwise("Premium Order").alias("order_type")).show()

////Question: How would you add two new columns, is_hot with values true if temperature is greater
//    //than 30, and false otherwise, and is_humid
//
//    val weather = Seq(
//      (1, 25, 60),
//      (2, 35, 40),
//      (3, 15, 80)
//    ).toDF("day_id","temperature","humidity")
//
//    weather.select(col("day_id"),col("temperature"),col("humidity"),
//      when(col("temperature")>30,"True").otherwise("False").alias("is_hot")).show()

//Question: How would you add two new columns, math_grade with values"A" if math_score is
//greater than 80,"B" if it is between 60 and 80, and"C" otherwise, and english_grade with values"A"
//if english_score is greater than 80,"B" if it is between 60 and 80, and"C" otherwise?
//
//    val scores = List(
//      (1, 85, 92),
//      (2, 58, 76),
//      (3, 72, 64)
//    ).toDF("student_id","math_score","english_score")
//  scores.select(
//    col("student_id"),col("math_score"),
//    when(col("math_score") > 80,"A").when(col("math_score").between(60,80),"B").otherwise("C").alias("math_grade"),
//    col("english_score"),
//    when(col("english_score")> 80,"A").when(col("english_score").between(60,80),"B").otherwise("C").alias("english_grade")
//  )


//    //Question: How would you add a new column email_domain with values"Gmail" if email_address
//    //contains"gmail","Yahoo" if it contains"yahoo", and"Hotmail" otherwise?
//
//    val emails = List(
//      (1,"user@gmail.com"),
//      (2,"admin@yahoo.com"),
//      (3,"info@hotmail.com")
//    ).toDF("email_id","email_address")
//
//
//    emails.select(col("email_id"), col("email_address"), when (col("email_address").contains("gmail"),"Gmail")
//          .when (col("email_address").contains("yahoo"),"Yahoo").when (col("email_address").contains("hotmail"),"HotMail").otherwise("NotListed")
//          .alias("email_domain")).show()

    //Question: How would you add a new column quarter with values"Q1" if payment_date is in January,
    //February, or March,"Q2" if in April, May,or June,"Q3" if in July, August, or September, and"Q4"

//    val payments = List(
//      (1,"2024-07-15"),
//      (2,"2024-12-25"),
//      (3,"2024-11-01")
//    ).toDF("payment_id","payment_date")
//
//    payments.select(
//      col("payment_id"),
//      col("payment_date"),
//      when(month(col("payment_date")).isin(1,2,3),"Q1").when(month(col("payment_date")).isin(4,5,6),"Q2")
//        .when(month(col("payment_date")).isin(7,8,9),"Q3").otherwise("Q4").alias("quarter")
//
//    )


    val df = List(("Hello", "World")).toDF("col1", "col2")

//    df.select(concat(col("col1"), lit(" "), col("col2")).as("greeting")).show()

    df.select(concat(col("col1"),lit(" "),col("col2")).alias("Greeting")).show()


  }
}
