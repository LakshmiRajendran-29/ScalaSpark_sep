import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object DataTime {

  def main(args: Array[String]): Unit = {

    val sparkconf =new SparkConf()
    sparkconf.set("spark.app.name","Spark-DateTime")
    sparkconf.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

import spark.implicits._




    //    val df = List(("2023-10-07", "15:30:00"),("2025-06-11", "12:00:10")).toDF("date_str", "time_str")
//
//    df.show()
//
//    val df2 = df.select(to_date(col("date_str")),to_timestamp(col("time_str")))
////DATE FUNCTIONS
//    val df3 = List(("2023-10-07", "2023-10-10","Lakshmi")).toDF("date1", "date2","Name")

//    val cvDate = df3.withColumn("Date1",to_date(col("date1"),"yyyy-MM-dd"))
//      .withColumn("Date2",to_date(col("date2"),"yyyy-MM-dd"))
//      .withColumn("DateDifference",datediff(col("Date2"),col("Date1")))
//      .withColumn("Month",month(col("Date1")))
//      .withColumn("Year",year(col("Date1")))
//    cvDate.show()
//    cvDate.printSchema()

//    df3.createOrReplaceTempView("AnyName_Cv")
//
//    val res  = spark.sql(

//"""
//    SELECT
//      date1,
//      date2,
//      Name,
//      TO_DATE(date1, 'yyyy-MM-dd') AS Date1,
//      TO_DATE(date2, 'yyyy-MM-dd') AS Date2,
//      DATEDIFF(TO_DATE(date2, 'yyyy-MM-dd'), TO_DATE(date1, 'yyyy-MM-dd')) AS DateDiffee,
//      MONTH(TO_DATE(date1, 'yyyy-MM-dd')) AS Month,
//      YEAR(TO_DATE(date1, 'yyyy-MM-dd')) AS Year
//    FROM AnyName_Cv
     """
        SELECT
              date1,
              date2,
              Name,
              TO_DATE(date1, 'yyyy-MM-dd') AS Date1,
              TO_DATE(date2, 'yyyy-MM-dd') AS Date2,
              DATEDIFF(TO_DATE(date2,'yyyy-MM-dd'),TO_DATE(date1,'yyyy-MM-dd') ) AS DateDiffee,
              MONTH(TO_DATE(date1,'yyyy-MM-dd')) AS MONTH,
              YEAR(TO_DATE(date1,'yyyy-MM-dd')) AS YEAR
             FROM AnyName_Cv
       """

//    )
//      res.show()

//================
/*
      val student = List ((1, "Alice", 92, "Math"),
        (2, "Bob" ,85 ,"Math"),
        (3 ,"Carol", 77, "Science"),
        (4,"Dave", 65 ,"Science"),
        (5,"Eve", 50 ,"Math"),
        (6 ,"Frank", 82 ,"Science"))
    val dtoDf = spark.createDataFrame(student)
    val stu = dtoDf.toDF("student_id", "name", "score", "subject")

    stu.createOrReplaceTempView("Any_Name_Stud")
    spark.sql(
      """

         SELECT student_id,
         name,
         score,
         subject,
         CASE
          WHEN score> 90 THEN "A Grade"
          WHEN score BETWEEN 80 AND 90 THEN "B Grade"
          WHEN score BETWEEN 70 AND 80 THEN "C Grade"
          WHEN score BETWEEN 60 AND 70 THEN "D Grade"
          ELSE " F Grade"
          END AS GradeSys
      FROM Any_Name_Stud
        """
    ).show()

    stu.select(
      col("student_id"),
      col("name"),
      col("score"),
      col("subject"),
      (
      when(col("score")>90,lit("A Grade")).
        when(col("score").between(80,90),lit("B Grade")).
        when(col("score").between(70,80),lit("C Grade")).
        when(col("score").between(60,70),lit("D Grade")).
        otherwise("F Grade")
        ).alias("Student_Grades")
        ).show()
*/
//=====
/*
    val employees = List(
      (1, "John", 28, 60000),
      (2, "Jane", 32, 75000),
      (3, "Mike", 45, 120000),
      (4, "Alice", 55, 90000),
      (5, "Steve", 62, 110000),
      (6, "Claire", 40, 40000)
    )

    val dtodf = spark.createDataFrame(employees)
    val Emp = dtodf.toDF("ID","Name","Age","Salary")

    Emp.createOrReplaceTempView("AnyName_Emp1")

    spark.sql(
      """
         SELECT ID,
         Name,
         Age,
         Salary,
         CASE
          WHEN Age < 30 THEN "YOUNG"
          WHEN Age BETWEEN 30 AND 50 THEN "MIDDlE"
          WHEN Age > 50 THEN "SENIOR"
          ELSE "NA"
          END AS Age_Group,
         CASE
          WHEN Salary > 100000 THEN "High"
          WHEN Salary BETWEEN 50000 AND 100000 THEN "Medium"
          ELSE "LOW"
          END As Salary_Category
      FROM AnyName_Emp1
        """).show()

    Emp.filter(lower(col("Name")).startsWith("j")).filter(col("Name").endsWith("e"))
      .select(
      col("ID"),
      col("Name"),
      col("Age"),
      col("Salary"),
      (
        when(col("Age") < 30, lit("Young")).
        when(col("Age").between(30,50), lit("Mid")).
        when(col("Age") > 50, lit("Senior")).
        otherwise("NA")
      ).alias("age_group"),
      (
        when(col("Salary") > 100000, lit("High")).
          when(col("Salary").between(50000,100000), lit("Medium")).
          when(col("Salary") < 50000, lit("Low")).
          otherwise("NA")
        ).alias("salary_range")

        ).show()
*/
// ====
/*
    val emp = List(
    (1 ,1 ,2500, "2024-01-05"),
    (2, 2, 1500 ,"2024-01-15"),
    (3 ,3, 500, "2024-02-20"),
    (4 ,4, 2200, "2024-03-01"),
    (5, 5, 900, "2024-01-25"),
    (6 ,6, 3000, "2024-03-12")).toDF("purchase_id", "customer_id", "purchase_amount","purchase_date")

    val emp_Date = emp.withColumn("purchase_date",to_date(col("purchase_date"),"yyyy-MM-dd"))

    emp.createOrReplaceTempView("AnyName_Emp2")

    spark.sql(
      """

         SELECT
         purchase_id,
         customer_id,
         purchase_amount,
         purchase_date,
         CASE
          WHEN purchase_amount > 2000 THEN "Large"
          WHEN purchase_amount BETWEEN 1000 AND 2000 THEN "Middle"
          ELSE "Small"
          END AS Purchase_His
         FROM AnyName_Emp2

        """).show()

    emp_Date.filter(month(col("purchase_date")) === 1 && year(col("purchase_date")) === 2024)
      .select(
      col("purchase_id"),
      col("customer_id"),
      col("purchase_amount"),
      col("purchase_date"),
      when(col("purchase_amount") > 2000, lit("Large")).
        when(col("purchase_amount") .between(1000,2000), lit("Middle")).
        when(col("purchase_amount") < 1000, lit("Small")).
        otherwise("Na").alias("purchase_history")

    ).show(false)
 */
// ======
/*

    val employees = List(
      (1, "John", "2020-01-01", "active"),
      (2, "Jane", "2020-06-01", "inactive"),
      (3, "jMiken", "2020-03-01", "active"),
      (4, "Alice", "2020-09-01", "inactive"),
      (5, "jSteven", "2020-02-01", "active")
    ).toDF("ID","Name","DOJ","Current_Status")

    val emp_date = employees.withColumn("DOJ",to_date(col("DOJ"),"yyyy-MM-dd"))

    emp_date.filter(lower(col("Name")).startsWith("j"))
      .filter(lower(col("Name")).endsWith("n"))
      .select(
        col("ID"),
        col("Name"),
        col("DOJ"),
        col("Current_Status"),
        when((col("DOJ") > "2020-06-01") && (col("Current_Status") === "active"),lit("New")).
          otherwise("Existing").alias("Emp_Category")
      ).show()
    */
//Spark automatically casts string literals like "2020-06-01" to DateType when comparing against a DateType column.
/*
    employees.createOrReplaceTempView("AnyName_emp3")

    spark.sql(
      """
         SELECT ID,
         Name,
         DOJ,
         Current_Status,
         CASE
          WHEN TO_DATE(DOJ,'yyyy-MM-dd') > "2020-06-01" AND Current_Status == "active" THEN "New"
          ELSE "Existing"
          END AS Emp_Category
        FROM AnyName_emp3

        """
    ).show()
*/



    // ==================
/*
    val data = List(
    (1, "Order-001", "2022-01-01", 100.0),
    (2, "Order-002", "2022-06-01", 200.0),
    (3, "Order-003", "2022-03-01", 50.0),
    (4, "Order-004", "2022-09-01", 150.0),
    (5, "Order-005", "2022-02-01", 250.0)
    ).toDF("Order_ID","Order_No","Order_Date","Price")

    data.createOrReplaceTempView("AnyName_data")

    spark.sql(
      """
        SELECT Order_ID,
         Order_No,
         Order_Date,
         Price,
         CASE
           WHEN Price > 150 AND MONTH(Order_Date) IN (1,2,3,4,5,6) THEN "HighValue"
           ELSE 'LowValue'
           END AS Order_Category
        FROM  AnyName_data

        """).show()

    val OrderData = data.withColumn("Order_Date",to_date(col("Order_Date"),"yyyy-MM-dd"))

    OrderData
      .filter(col("Order_No").startsWith("Order-00")).filter(col("Order_No").endsWith("1"))
      .select(
      col("Order_ID"),
      col("Order_No"),
      col("Order_Date"),
      col("Price"),
      when(col("Price") > 150 && month(col("Order_Date")).isin(1,2,3,4,5,6),"High Value").
      otherwise("Low").alias("Order_Category")
    ).show()


 */
    //=================

/*
val customers = List(
  (1, "John Doe", "2025-01-01", "premium"),
  (2, "Jane Smith", "2025-06-01", "basic"),
  (3, "Mike Brown", "2024-01-01", "premium"),
  (4, "Alice Johnson", "2025-05-01", "basic"),
  (5, "Steve Davis", "2025-02-01", "premium")).toDF("Cust_ID","Cust_Name","Date","Category")

    customers.createOrReplaceTempView("AnyName_Cust")

    spark.sql(
      """
         SELECT Cust_ID,
         Cust_Name,
         Date,
         Category,
         CASE
          WHEN Category == "premium" AND DATEDIFF(TO_DATE(Date,'yyyy-MM-dd'),CURRENT_DATE()) < 6 THEN "LOYAL"
          ELSE "NEW"
          END AS Cust_Cat
          FROM AnyName_Cust
        """
    ).show()
/*
    val customers1 = customers.withColumn("Date",to_date(col("Date"),"yyyy-MM-dd")).
      withColumn("Difference", round(months_between(current_date(),col("Date"))))

//    customers1.show()

    customers1.select(
      col("Cust_ID"),
      col("Cust_Name"),
      col("Date"),
      col("Category"),
      when(col("Category") === "premium" && col("Difference") > 6, "Loyal").
        otherwise("New").alias("Cust_Category")
    ).show()

*/

 */
  }

}
