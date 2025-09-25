import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Groupby_Join {
  def main(args: Array[String]): Unit = {

  val sparkconf =new SparkConf()
  sparkconf.set("spark.app.name","Spark-DateTime")
  sparkconf.set("spark.master","local[*]")

  val spark = SparkSession.builder()
    .config(sparkconf)
    .getOrCreate()

    import spark.implicits._


    val emp_date = List(
      (1, "2024-06-01"),
      (1, "2024-06-02"),
      (1, "2024-06-04"),
      (1, "2024-06-05"),
      (1, "2024-06-06"),

      (2, "2024-06-01"),
      (2, "2024-06-02"),
      (2, "2024-06-03"),
      (2, "2024-06-04"),
      (2, "2024-06-05"),

      (3, "2024-06-02"),
      (3, "2024-06-03"),
      (3, "2024-06-04"),
      (3, "2024-06-06"),
      (3, "2024-06-07"),

      (4, "2024-06-01"),
      (4, "2024-06-02"),
      (4, "2024-06-04"),
      (4, "2025-06-05"),
      (4, "2025-06-06"),

      (5, "2025-06-03"),
      (5, "2025-06-04"),
      (5, "2025-06-05"),
      (5, "2025-06-07"),
      (5, "2025-06-08")

    ).toDF("emp_id", "login_date")


//    Get login streak (number of continuous login days) using LAG.

    val pre_login_window = Window.partitionBy(col("emp_id")).orderBy(col("login_date"))
//    val pre_login = emp_date.withColumn("Pre_Login",lag(col("login_date"),1,0).over(pre_login_window))
//      .withColumn("is_new_streak",when(datediff(col("login_date"),col("Pre_Login")) === 1, 0).otherwise(1))
//      .withColumn("streak_group",sum(col("is_new_streak")).over(pre_login_window))
//      pre_login.show()

    val streak_df = emp_date
      .withColumn("prev_date", lag("login_date", 1).over(pre_login_window))
      .withColumn("is_new_streak", when(datediff(col("login_date"), col("prev_date")) === 1, 0).otherwise(1))
      .withColumn("streak_group", sum("is_new_streak").over(pre_login_window))

    emp_date.createOrReplaceTempView("emp_date_sql")

            spark.sql(
              """
                 SELECT *,
       CASE
           WHEN DATEDIFF(login_date, Prev_Login) = 1 THEN 0
           ELSE 1
       END AS is_new_streak,
       SUM(
           CASE
               WHEN DATEDIFF(login_date, Prev_Login) = 1 THEN 0
               ELSE 1
           END
       ) OVER (PARTITION BY emp_id ORDER BY login_date) AS streak_group
FROM (
    SELECT emp_id, login_date,
           LAG(login_date) OVER(PARTITION BY emp_id ORDER BY login_date) AS Prev_Login
    FROM emp_date_sql
) t


               """).show()


    //   val recent_login = emp_date.filter(col("login_date") >= date_sub(current_date(),30))
//
//   val  res = recent_login.groupBy(col("emp_id")).agg(count("*").alias("NoofLogins"))
//     .filter(col("NoofLogins") >= 2)
//
//    emp_date.createOrReplaceTempView("emp_date_sql")
//
//        spark.sql(
//          """
//             SELECT emp_id ,
//             DATE_SUB(current_date(), 30) as Last_30Days,
//             count(*) as NoofLogin
//             FROM emp_date_sql
//             WHERE login_date >= DATE_SUB(current_date(), 30)
//             GROUP BY emp_id
//             HAVING Count(*) >= 2
//           """).show()



    //Find the first and last login date per employee.

//    val First_latest_login =  emp_date.groupBy(col("emp_id"))
//      .agg(max(col("login_date")).alias("Latest_Login"),min(col("login_date")).alias("First_Login"))
//
//    emp_date.createOrReplaceTempView("emp_date_sql")
//
//    spark.sql(
//      """
//         SELECT emp_id ,
//         MAX(login_date) AS Latest_Login,
//         MIN(login_date) AS First_login
//         FROM emp_date_sql
//         GROUP BY emp_id
//
//       """).show()



//    val first_login =  emp_date.groupBy(col("emp_id")).agg(min(col("login_date")).alias("First_Login"))

    //



//
////      Q1. Get each employee’s latest login date, and how many days it has been since then.
//   val latest_login =  emp_date.groupBy(col("emp_id")).agg(max(col("login_date")).alias("Latest_Login"))
//
//    val days_count = latest_login.withColumn("Date_Diff",datediff(current_date(),col("Latest_Login")))
//
////    days_count.show()
//
//emp_date.createOrReplaceTempView("emp_date_sql")
//
//spark.sql(
//  """
//     SELECT emp_id ,
//     MAX(login_date) AS Latest_Login,
//     DATEDIFF(current_date(),MAX(login_date)) AS Days
//     FROM emp_date_sql
//     GROUP BY emp_id
//
//   """).show()
//

//
//      Q2. Get salary difference between two salary dates using LAG for each employee.
//
//    Q3. Find the first and last login date per employee.
//
//      Q4. Get employee-wise average salary and number of salary records.
//
//    Q5. Get employees with more than 2 logins in the last 30 days.
//
//    Q6. Get department-wise max and min salary.
//
//      Q7. Get number of salary hikes per employee.
//
//      Q8. Get login streak (number of continuous login days) using LAG.
//
//      Q9. Find current salary of each employee using latest salary_date.
//
//      Q10. Get employees who got same salary consecutively 2 times.
//
//    Q11. Find department-wise number of active employees (logged in last 15 days).
//
//    Q12. Get employee salary percentage change between two salary dates.
//
//      Q13. Count number of days between each login per employee.
//
//      Q14. Find employees whose average salary is greater than department average.
//
//    Q15. Get salary rank of each employee within their department.
    val loginsData = Seq(
      (1, "Karthik", 101, "2024-06-01"),
      (1, "Karthik", 101, "2024-06-05"),
      (1, "Karthik", 101, "2024-06-15"),
      (2, "Prathik", 101, "2024-05-25"),
      (2, "Prathik", 101, "2024-06-10"),
      (3, "Veer", 102, "2024-06-01"),
      (3, "Veer", 102, "2024-06-02"),
      (3, "Veer", 102, "2024-06-04"),
      (4, "Veena", 103, "2024-05-20"),
      (4, "Veena", 103, "2024-06-10")
    ).toDF("emp_id", "emp_name", "dept_id", "login_date")

//   Find the Latest Login Date per Employee
//
//    val df = loginsData.groupBy(col("emp_id")).agg(max(col("login_date")).alias("Latest_login"))
//
//      val df2 = df.withColumn("days_since_last_login",datediff(current_date(),col("Latest_login")))

//    First and Last Login per Employee (Chronologically)

//    val no_login = loginsData.groupBy(col("emp_id")).agg(max(col("login_date")).alias("Last_login_Date"),
//      min(col("login_date")).alias("First_Login_date")).show()


    //    val weatherData = Seq(
//      ("City1", "2022-01-01", 10.0),
//      ("City1", "2022-01-02", 8.5),
//      ("City1", "2022-01-03", 12.3),
//      ("City2", "2022-01-01", 15.2),
//      ("City2", "2022-01-02", 14.1),
//      ("City2", "2022-01-03", 16.8)
//    ).toDF("City", "Date", "Temperature")
//
//    weatherData.groupBy(col("City")).agg(max(col("Temperature")),min(col("Temperature")),avg(col("Temperature"))).show()

//    val ratingsData = Seq(
//      ("User1", "Movie1", 4.5),
//      ("User2", "Movie1", 3.5),
//      ("User3", "Movie2", 2.5),
//      ("User4", "Movie2", 3.0),
//      ("User1", "Movie3", 5.0),
//      ("User2", "Movie3", 4.0)
//    ).toDF("User", "Movie", "Rating")
//
//    val res = ratingsData.groupBy(col("Movie")).agg(avg(col("Rating")).alias("Avg_Movie_Rating"),count(col("Rating")).alias("No_of_Ratings"))
//
//      res.show()
//
////    1.	Calculate the
//    a.	 total sales per customer for different order types and
//      b.	apply WHEN to categorize customers based on sales amount (High/Medium/Low).
//      c.	Handle nulls for missing sales and
//    d.	join with customer info.

    val customers = List(
      (1, "karthik", Some("2023-01-15")),
      (2, "Mohan", Some("2023-02-10")),
      (3, "Vinay", None),
      (1, "karthik", Some("2023-01-16")),
      (2, "Mohan", Some("2023-02-14")),
      (3, "Vinay", Some("2023-02-14")),
      (4,"Veer",Some("2025-02-01"))

    ).toDF("C_ID","Name","Order_date")

////    val todate = customers.withColumn("Order_date",to_date(col("Order_date"),"yyyy-MM-dd"))
//
//    val orders = List(
//      (1, "electronics", Some(300.50), "2023-01-20"),
//      (1, "clothing", None, "2023-01-25"),
//      (2, "groceries", Some(120.00), "2023-02-15"),
//      (3, "clothing", Some(50.00), "2023-02-20")
//    ).toDF("O_ID","Prod_Name","Amount","Delivery_Date")
//
//    val condition = customers("C_ID") === orders("O_ID")
//    val joinType = "left"
//
//    val joined_table = customers.join(orders,condition,joinType).drop(orders("O_ID"))
//    //    a.	 total sales per customer for different order types and
//
//    joined_table.groupBy(col("C_ID"),col("Prod_Name")).agg(sum(col("Amount"))).show()
//
//    //    val condition = customers("Cus_id")=== orders1("Cus_id")
//    //    val joined = customers.join(orders1,condition, "right")
//    //    joined.show(false)








    // Basic Program for Join Example

"""
  val customers = List(
    (1, "karthik", Some("2023-01-15")),
    (2, "Mohan", Some("2023-02-10")),
    (3, "Vinay", None),
    (4, "Veer", None)


  ).toDF("Cus_id","Cus_Name","Order_date")

  val orders1 = List(
    (1, "electronics", Some(300.50), "2023-01-20"),
    (1, "clothing", None, "2023-01-25"),
    (2, "groceries", Some(120.00), "2023-02-15"),
    (3, "clothing", Some(50.00), "2023-02-20")
  ).toDF("Cus_id","productName","Amount","Delivery_Date")

  //    val customers = customers.

    val condition = customers("Cus_id")=== orders1("Cus_id")
  val joined = customers.join(orders1,condition, "right")
  joined.show(false)

"""

//  Q1  If salary is less than previous month we will mark it as "DOWN",
    //    if salary has increased then "UP" ID,NAME,SALARY,DATE

//    val emp = List ((1,"John",1000,"01/01/2016"),
//                    (1,"John",2000,"02/01/2016"),
//                    (1,"John",1000,"03/01/2016"),
//                    (1,"John",2000,"04/01/2016"),
//                    (1,"John",3000,"05/01/2016"),
//                    (1,"John",1000,"06/01/2016")).toDF("ID","NAME","SALARY","DATE")
//
//    val empDate = emp.withColumn("DATE",to_date(col("DATE"),"MM/dd/yyyy"))

//      empDate.show()
//      empDate.printSchema()

    // create lead and Lag

//   val emp_window = Window.orderBy(col("DATE"))
//   val emp_df = empDate.withColumn("Next_Month_salary",lead(col("SALARY"),1,0).over(emp_window)).
//     withColumn("Previous_Month_salary",lag(col("SALARY"),1,0).over(emp_window))
//     emp_df.cache()
//
//    val result_emp  = emp_df.withColumn("Status",
//                                              when(col("salary") < col("Previous_Month_salary"), lit("DOWN")).
//                                              otherwise("UP"))
//    result_emp.show()

//  Q2  Calculate the lead and lag of the salary column for each employee ordered by id,
    //    but only for the employees who have a salary greater than 1500.

//val empl = List((1,"Karthik",1000),
//                (2,"Karthik",2000),
//                (3,"Veer",3000),
//                (4,"Karthik",4000),
//                (5,"Veer",5000)).toDF("ID","Name","Salary")
//
//    val empl_filter = empl.filter(col("Salary") > 1500)
//
//    val empl_window = Window.orderBy(col("ID"))
////=====
//    val res_empl = empl_filter.withColumn("Previous_salary",lag(col("Salary"),1,0).over(empl_window)).
//      withColumn("Next_salary",lead(col("Salary"),1,0).over(empl_window)).
//      withColumn("Status",when(col("Previous_salary") < col("Next_Salary"),"inOrder").otherwise("Unordered"))
//
//    res_empl
////=======
//    //Q4: calculate the percentage change in salary from the previous row to the current row,
//    //    order by ID
//   val previous_Salary = empl.
//     withColumn("Previous_Salary", lag(col("Salary"),1,0).over(empl_window)).
//     withColumn("Percentage_Diff",round((col("Salary") - col("Previous_Salary"))/col("Previous_Salary") * 100,2)).
//     withColumn("Percentage_Diff", coalesce(col("Percentage_Diff").cast("string"), lit("0.00")))
//
//    previous_Salary
////=====//Q5: Calculate the Rolling Total/Sum of Salary for the current Row and the Previous two rows Order by Id
//
//    val empl_window_rolling = Window.orderBy(col("ID")).rowsBetween(-2,0)
//
//    val rolling_empl = empl.withColumn("Rolling_Total_Salary",sum(col("Salary"))
//      .over(empl_window_rolling)).alias("Total_salary")
////    rolling_empl.show()
//
////Running Total
//    val empl_window_running = Window.orderBy(col("ID")).rowsBetween(0,2)
//
//    val rolling_empl_r = empl.withColumn("Rolling_Total_Salary",sum(col("Salary"))
//      .over(empl_window_running)).alias("Total_run_salary")
////    rolling_empl_r.show()
//// =========
//
//    //Q6:  Calculate the Difference between the current Salary and the Min salary within the last three rows, order by ID.
//     val min_rolling_window = Window.orderBy("ID").rowsBetween(-2,0)
//
//      val min_salary = empl.withColumn("Min_Salary_Last_3",min(col("Salary")).over(min_rolling_window ))
//        .withColumn("Diff_From_Min",col("Salary") - col("Min_Salary_Last_3"))
//
////      min_salary.show()
//
//    val sal_window = Window.orderBy(col("id")).rowsBetween(0,4)
//
//    val sum_of_salary = empl.withColumn("sumof_Salary", sum(col("Salary")).over(sal_window))
////    sum_of_salary.show()
//
//    val sum_agg = empl.groupBy(col("id")).agg(avg(col("Salary")).alias("Total"))
//
//    //Q7: Cal Lead and :Lag of Salary within each group of Employees (group by Name) order by ID
//
//    val empl_wind1 = Window.partitionBy(col("Name")).orderBy(col("id"))
//
//    val empl_res3 = empl.withColumn("Next_Salary",lead(col("Salary"),1,0).over(empl_wind1))
//      .withColumn("Previous_Salary",lag(col("Salary"),1,0).over(empl_wind1))
////    empl_res3.show()
//
//
//    //Q8: calculate cumulative count of Employee, order by ID and rest Count when the Name changes.
//
//      val emp_cwindow = Window.partitionBy("Name").orderBy(col("ID"))
//
//      val cum_count = empl.withColumn("Cul_Count",count(col("Salary")).over(emp_cwindow))
////    cum_count.show()
//
////    val cur_min = empl.withColumn("Diffence",(col("Salary")))
//
//    //Q10 : Calculate the Running Total of the Salary for each employee order by ID
//    val empl_running = empl.withColumn("Running",lag(col("Salary"),1,0).over(Window.orderBy(col("ID"))))
//
//    //Q11:Find Maxi Salary for each Employee's Group (Partition by Name) and Display over it for each Row
//
////    val empl_max = empl.withColumn("Max_sal",max(col("Salary")).over(Window.orderBy(col("Name")))).show()
//
////    val empl_max = empl.groupBy(col("Name")).agg(max(col("Salary"))).alias("max_Sal").show()
//
//    //Q12: Cal diff between cur salary and the Avg Salary for Each Emp's Group (Partitioned by Name) order by ID
//
//    val window_s = Window.orderBy(col("Salary").desc)
//
//    val empl_salary_rank = empl.withColumn("Rank_salary", rank().over(window_s))
//
////    Calcul the lead and Lag of the Salary Column, ordered by id, but only the Employee Whose Salary is
//    // Increasing
//    val wins_sal =Window.orderBy(col("ID"))
//    val inc_salary =empl.withColumn("Previous_Sal",lag(col("Salary"),1,0).over(wins_sal))
//      .withColumn("Next_Sal",lead(col("Salary"),1,0).over(wins_sal))
//        .withColumn( "Emp_sal_incre", when(col("Next_Sal") > col("Previous_Sal"),"Increasing")
//      .otherwise("Decreasing")).filter(col("Emp_sal_incre") === "Increasing")
//
//    //Q13: cal the Rank of each employee based on their Salary, ordered by Salary in Desc Order
//
//    //Q4: calculate the percentage change in salary from the previous row to the current row,
////    order by ID
////Q5: Calculate the Rolling Total/Sum of Salary for the current Row and the Previous two rows Order by Id
////Q6:  Calculate the Difference between the current Salary and the Min salary within the last three rows, order by ID.
////Q7: Cal Lead and :Lag of Salary within each group of Employees (group by Name) order by ID
//    //Q8: calculate cumulative count of Employee, order by ID and rest Count when the Name changes.
//    //Q10 : Calculate the Running Total of the Salary for each employee order by ID
//    //Q11:Find Maxi Salary for each Employee's Group (Partition by Name) and Display over it for each Row
//    //Q12: Cal diff between cur salary and the Avg Salary for Each Emp's Group (Partitioned by Name) order by ID
//    //Q13: cal the Rank of each employee based on their Salary, ordered by Salary in Desc Order
//    //Q14: Calcul the lead and Lag of the Salary Column, ordered by id, but only the Employee Whose Salary is
//    // Increasing (each emp's salary is greater than the previous's Employee's Salary)
//    //Q15:
//    //Q16:
    //Q17:

//    val loginsData = Seq(
//      (1, "Karthik", 101, "2024.06.01"),
////      (1, "Karthik", 101,"2024-06-05"),
////      (1, "Karthik", 101, "2024-06-15"),
////      (2, "Prathik", 101, "2024-05-25"),
////      (2, "Prathik", 101, "2024-06-10"),
////      (3, "Veer", 102, "2024-06-01"),
////      (3, "Veer", 102, "2024-06-02"),
////      (3, "Veer", 102, "2024-06-04"),
////      (4, "Veena", 103, "2024-05-20"),
//      (4, "Veena", 103, "2024.06.01")
//    ).toDF("emp_id", "emp_name", "dept_id", "date")

//    loginsData.show()
//    loginsData.printSchema()
//
//    loginsData .groupBy("emp_id").agg(max(col("date")).as("latest_login"))
//      .withColumn("days_since_the", datediff(current_date(),to_date(col("latest_login"),"yyyy.MM.dd"))).show()


//    val customers = List(
//      (1, "karthik", "2023-01-15"),
//      (2, "Mohan", "2023-02-10"),
//      (3, "Vinay", null),
//      (1, "karthik", "2023-01-16"),
//      (2, "Mohan", "2023-02-14"),
//      (3, "Vinay", null),
//      (4,"Veer","2025-02-01")
//
//    ).toDF("C_ID","Name","Order_date")
//
//    val todate = customers.withColumn("Order_date",to_date(col("Order_date"),"yyyy-MM-dd"))
//
//    val orders = List(
//      (1, "electronics", 300.50, "2023-01-20"),
//      (1, "clothing", null, "2023-01-25"),
//      (2, "groceries", 120.00, "2023-02-15"),
//      (3, "clothing", 50.00, "2023-02-20")
//    ).toDF("O_ID","Prod_Name","Amount","Delivery_Date")
//
//    val condition = customers("C_ID") === orders("O_ID")
//
//    val joined_table = customers.join(orders,condition,"left")
//
//    joined_table.show(false)
//
////    val condition = customers("Cus_id")=== orders1("Cus_id")
////    val joined = customers.join(orders1,condition, "right")
////    joined.show(false)


  }
}