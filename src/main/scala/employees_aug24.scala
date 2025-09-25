//import org.apache.spark.sql.SparkSession
//import org.apache.spark.sql.functions.{avg, col, count, when, round, max,min,sum}
//
//object employees_aug24 {
//
//  def main(args: Array[String]): Unit = {
//
//    val spark = SparkSession.builder()
//      .appName("Question14")
//      .master("local[*]")
//      .getOrCreate()
//
//    import spark.implicits._
//
//    val emp_table = List((1, "Rahul", "Sharma", "IT", "Delhi", 60000),
//      (2, "Priya", "Reddy", "HR", "Hyderabad", 45000),
//      (3, "Arjun", "Patel", "Finance", "Mumbai", 55000),
//      (4, "Sneha", "Kumar", "IT", "Pune", 65000),
//      (5, "Vikram", "Singh", "Finance", "Chennai", 52000),
//      (6, "Kavya", "Menon", "HR", "Kochi", 48000),
//      (7, "Manoj", "Verma", "IT", "Noida", 70000),
//      (8, "Anita", "Iyer", "Finance", "Nagpur", 60000),
//      (9, "Ravi", "Nair", "HR", "Bangalore", 47000),
//      (10, "Divya", "Joshi", "IT", "Lucknow", 58000),
//      (11, "Sameer", "Khan", "IT", "Delhi", 62000),
//      (12, "Meera", "Kapoor", "Finance", "Hyderabad", 56000),
//      (13, "Rohit", "Shukla", "HR", "Mumbai", 49000),
//      (14, "Anjali", "Desai", "IT", "Pune", 64000),
//      (15, "Aditya", "Gupta", "Finance", "Chennai", 53000),
//      (16, "Neha", "Bhatt", "HR", "Kochi", 46000),
//      (17, "Harsh", "Malhotra", "IT", "Noida", 71000),
//      (18, "Pooja", "Shah", "Finance", "Nagpur", 59000),
//      (19, "Vishal", "Mehta", "HR", "Bangalore", 50000),
//      (20, "Shruti", "Chopra", "IT", "Lucknow", 60000)).toDF("id", "f_name", "l_name", "department", "city", "salary")
//
//    //  -- 1. Find the total number of employees in each department.
//
//    val df = emp_table.groupBy(col("department")).agg(count(col("id")))
//
//    // -- 2. Find the average salary for each department.
//
//    val df1 = emp_table.groupBy("department").agg(round(avg(col("salary")), 0).alias("Avg_salary"))
//
//    // -- 3. Find the maximum salary in each department.
//
//    val df3 = emp_table.groupBy("department").agg(max(col("salary")).alias("Max_salary"))
//
//    //    -- 4. Find the minimum salary in each department.
//
//    val df4 = emp_table.groupBy("department").agg(min(col("salary")).alias("min_salary"))
//
//    //    -- 5. Find the sum of salaries in each department.
//
//    val df5 = emp_table.groupBy("department").agg(sum(col("salary")).alias("total_salary"))
//
//    //      -- 6. Find the number of employees in each city.
//
//    val df6 = emp_table.groupBy("city").agg(count(col("id")))
//
//    //      -- 7. Find the average salary in each city.
//
//    val df7 = emp_table.groupBy("city").agg(avg(col("salary")))
//
//    //    -- 8. Find departments with an average salary greater than 60,000.
//
//    val df8 = emp_table.groupBy("department").agg(avg("salary").alias("avg_sal")).filter(col("avg_sal") >= 60000)
//    //    -- 9. Find cities that have more than 2 employees.
//    val df9 = emp_table.groupBy("city").agg(count("id").alias("No_of_Emp")).filter(col("No_of_Emp") > 1)
//
//    //    -- 10. Find the highest paid employee in each department.
//
//    val df10 = emp_table.groupBy("department").agg(max(col("salary")).alias("max_salary"))
//    //      -- 11. Find the lowest paid employee in each department.
//    val df11 = emp_table.groupBy("department").agg(min(col("salary")).alias("min-salary"))
//    //      -- 12. Find the total number of employees in each department and city combination.
//    //      -- Same query using (Sub query)
//    val df12 = emp_table.groupBy("department", "city").agg(count(col("id")).alias("no_of_emp"))
//
//    val df13 = emp_table.
//    //    -- 13. Find the total salary in each department and city combination.
//    //      -- 14. Find departments with exactly 3 employees.
//    //    -- 15. Find departments with more than 5 employees.
//    //    -- 16. Find departments where the highest salary is above 65,000.
//    //    -- 17. Find departments where the lowest salary is above 50,000.
//    //    -- 18. Find the 2nd highest salary in each department.
//    //      -- 19. Find the 2nd lowest salary in each department.
//    //      -- 20. Find the difference between max and min salary in each department.
//    //    -- 21. Find the percentage contribution of each department's salary to the total salary.
//    //    -- 22. Find departments where more than 50% of employees are from one city.
//    //    -- 23. Find the employee count per city where department is IT.
//    //      -- 24. Find the department and city combination with the highest total salary.
//    //    -- 25. Find the department and city combination with the most employees.
//    //      -- 26. Find the city with the highest average salary.
//    //    -- 27. Find the department with the highest average salary.
//    //    -- 28. Find the average salary per department, sorted by highest average first.
//    //      -- 29. Find the average salary per city, sorted by highest average first.
//    //      -- 30. Find department(s) that have employees in at least 3 different cities.
//
//  }
//}
//}
