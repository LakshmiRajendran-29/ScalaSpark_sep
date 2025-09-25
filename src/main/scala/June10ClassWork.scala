import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object June10ClassWork {
  def main(args: Array[String]): Unit = {

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","Class-work")
    sparkconf.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()


    import spark.implicits._

//    1.Student Grade Classification
//    Problem:
//      You have a DataFrame students with the following columns: student_id, name, score, and subject.
//
//    Create a new column grade based on the score:
//      o 'A' if score >= 90
//    o 'B' if 80 <= score < 90
//    o 'C' if 70 <= score < 80
//    o 'D' if 60 <= score < 70
//    o 'F' if score < 60

//    employee_id name age salary
//      1 John 28 60000
//    2 Jane 32 75000
  //    3 Mike 45 120000
//    4 Alice 55 90000
//    5 Steve 62 110000
//    6 Claire 40 40000
//
//    val Student_Grade = List((1 ,"Alice" ,92 ,"Math"),
//      (2, "Bob", 85, "Math"),
//        (3, "Carol", 77, "Science"),
//        ( 4, "Dave", 65, "Science"),
//        (5, "Eve", 50, "Math"),
//        (6 ,"Frank", 82, "Science")).toDF("student_id", "name", "score", "subject")
//
//      List( (1,"John",28,60000),(2,"Jane",32,75000),(3,"Mike",45,120000),(4,"Alice",55,90000),
//      (5,"Steve",62,110000),(6,"Claire",40,40000)).toDF("employee_ID","Name","Age","Salary")
//
//    Student_Grade.select(col("student_id"),col("name"),col("score"),col("subject"),
//      when(col("score")>90,"A Grade").when(col("score").between(80,90),"B Grade").when(col("score").between(70,80),"C Grade")
//        .when(col("score").between(60,70),"D Grade").otherwise("F").alias("Mark_Grade")
//    )



//    You have a DataFrame employees with columns: employee_id, name, age, and salary.
//     Create a new column age_group based on age:
//      o 'Young' if age < 30
//    o 'Mid' if 30 <= age <= 50
//    o 'Senior' if age > 50
//     Create a new column salary_range based on salary:
//      o 'High' if salary > 100000
//    o 'Medium' if 50000 <= salary <= 100000
//    o 'Low' if salary < 50000
//     Filter employees whose name starts with 'J'.
//     Filter employees whose name ends with 'e'.

//    val employee = List( (1,"John",28,60000),(2,"Jane",32,75000),(3,"Mike",45,120000),(4,"Alice",55,90000),
//          (5,"Steve",62,110000),(6,"Claire",40,40000)).toDF("employee_ID","Name","Age","Salary")
//
//    val res = employee.filter(col("Name").endsWith("e")).filter(lower(col("Name")).startsWith("j")).select(
//      col("employee_ID"),col("Name"),col("Age"),col("Salary"),
//         when(col("Age") < 30,"Young").when(col("Age").between(30,50),"Mid").otherwise("Senior").alias("Age_Group"),
//      when(col("Salary") > 100000,"High").when(col("Salary").between(50000,100000),"Medium").otherwise("Low").alias("Salary_Range"))
//
//    res.show()



//    val categorizedDF = employee.filter(lower(col("Name")).startsWith("j")).select(
//        col("employee_ID"),
//        col("Name"),
//        col("Age"),
//        col("Salary"),
//        when(col("Age") < 30, "Young")
//          .when(col("Age").between(30, 50), "Mid")
//          .otherwise("Senior")
//          .alias("Age_Group"),
//        when(col("Salary") > 100000, "High")
//          .when(col("Salary").between(50000, 100000), "Medium")
//          .otherwise("Low")
//          .alias("Salary_Range")
//      )


//     val purchase = List((1, 1 ,2500, "2024-01-05"),
//    (2, 2, 1500, "2024-01-15"),
//    (3, 3 ,500, "2024-02-20"),
//    (4, 4, 2200, "2024-03-01"),
//    (5, 5, 900, "2024-01-25"),
//    (6, 6, 3000, "2024-03-12")).toDF("purchase_id", "customer_id", "purchase_amount", "purchase_date")
//
//
//    val dftoDate = purchase.withColumn("purchase_date", to_date(col("purchase_date"), "yyyy-MM-dd"))
//
//    val result = dftoDate
    //    .withColumn("purchase_category", when(col("purchase_amount") > 2000, "Large")
//        .when(col("purchase_amount").between(1000, 2000), "Medium").otherwise("Small"))
//        .filter(month(col("purchase_date")) === 1 && year(col("purchase_date")) === 2024)
//    result.show()


    val employees = List(
      (1, "John", "2020-01-01", "active"),
      (2, "Jane", "2020-06-01", "inactive"),
      (3, "Mike", "2020-03-01", "active"),
      (4, "Alice", "2020-09-01", "inactive"),
      (5, "Steve", "2020-02-01", "active")
    ).toDF("ID","Name","DOJ","Current_Status")

    employees
      .withColumn("Doj1",to_date(col("DOJ"),"yyyy-MM-dd"))



//
//    // Spark DataFrame Creation
//    val StoDf = spark.createDataFrame(employees)
//    //adding Schema
//    val addCol = StoDf.toDF("ID","Name","DOJ","Current_Status")
////
//    val JoinDate = addCol.filter(lower(col("Name")).startsWith("j")).
//      filter(lower(col("Name")).endsWith("n")).
//      withColumn("DOJ1", to_date(col("DOJ"), "yyyy-MM-dd")).
//      withColumn("Employee_Status",
//      when(col("DOJ1") <= lit("2020-06-01"),"New").otherwise("Existing")).
//      select(col("Name"),col("DOJ1"),col("Current_Status"),col("Employee_Status"))
//
//      JoinDate.show()

  }

}
