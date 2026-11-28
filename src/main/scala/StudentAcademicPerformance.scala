import org.apache.spark.{SparkConf, SparkContext}

/**
  * Student Academic Performance Analysis using Apache Spark RDDs.
  *
  * Build with sbt and run with spark-submit. The application uses a local
  * master when no master has been supplied by spark-submit, so it is also
  * convenient to run from an IDE.
  */
object StudentAcademicPerformance {

  final case class Student(
      studentId: String,
      name: String,
      department: String,
      semester: Int,
      marks: Double
  ) extends Serializable

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("Student Academic Performance Analysis")
    if (!conf.contains("spark.master")) conf.setMaster("local[*]")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      val students = Seq(
        Student("S001", "Aarav Shah", "Computer Science", 1, 88.0),
        Student("S002", "Diya Patel", "Computer Science", 2, 74.0),
        Student("S003", "Kabir Rao", "Mathematics", 1, 91.0),
        Student("S004", "Meera Nair", "Physics", 3, 79.0),
        Student("S005", "Arjun Das", "Mathematics", 2, 68.0),
        Student("S006", "Isha Mehta", "Physics", 1, 95.0),
        Student("S007", "Vivaan Iyer", "Computer Science", 3, 82.0),
        Student("S008", "Anaya Sen", "Chemistry", 2, 76.0),
        Student("S009", "Reyansh Gill", "Chemistry", 1, 72.0),
        Student("S010", "Sara Khan", "Mathematics", 3, 87.0),
        Student("S011", "Advik Bose", "Physics", 2, 63.0),
        Student("S012", "Myra Reddy", "Computer Science", 1, 90.0)
      )

      // Parallelize the input collection to create the source RDD.
      val studentRDD = sc.parallelize(students, numSlices = 4)

      // Transformations are lazy: these RDDs describe work but do not run it yet.
      val passingRDD = studentRDD.filter(_.marks > 75.0)
      val departmentCountRDD = studentRDD
        .map(student => (student.department, 1))
        .reduceByKey(_ + _)
      val departmentMarksRDD = studentRDD
        .map(student => (student.department, (student.marks, 1)))
        .reduceByKey { case ((sumA, countA), (sumB, countB)) =>
          (sumA + sumB, countA + countB)
        }
        .mapValues { case (sum, count) => sum / count }
      println("=== Transformation lineage (before actions) ===")
      println(passingRDD.toDebugString)
      println("The RDDs above are lazy descriptions. The following actions trigger execution.\n")

      // Actions: foreach, collect, count, and take cause Spark to execute jobs.
      println("=== All student records ===")
      studentRDD.collect().sortBy(_.studentId).foreach(println)

      println("\n=== Students scoring more than 75 ===")
      passingRDD.collect().sortBy(_.studentId).foreach(println)

      println("\n=== Student count by department ===")
      departmentCountRDD.collect().sortBy(_._1).foreach { case (department, count) =>
        println(f"$department%-20s $count%d")
      }

      println("\n=== Average marks by department ===")
      departmentMarksRDD.collect().sortBy(_._1).foreach { case (department, average) =>
        println(f"$department%-20s $average%.2f")
      }

      println("\n=== Student with the highest marks ===")
      studentRDD
        .takeOrdered(1)(Ordering.by[Student, Double](_.marks).reverse)
        .foreach(println)

      // count() is an action; it evaluates the filter even though no records are collected.
      println(s"\nNumber of students scoring more than 75: ${passingRDD.count()}")

      println("\n=== Department count lineage ===")
      println(departmentCountRDD.toDebugString)
      println("Inspect the Spark UI (default local URL: http://localhost:4040) while the application is running for the job/stage DAG.")
    } finally {
      sc.stop()
    }
  }
}
