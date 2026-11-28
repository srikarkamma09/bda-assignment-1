import org.apache.spark.{SparkConf, SparkContext}
import scala.io.Source

case class Student(id: String, name: String, department: String, semester: String, marks: Option[Double])

object StudentPerformance {
  def main(args: Array[String]): Unit = {
    val file = Source.fromFile("data/Semester Results.csv", "UTF-8")
    val rows = try file.getLines().drop(1).map(_.split(",", -1)).toVector finally file.close()
    val maximum = """.*\((\d+)\)""".r
    val score = """(\d+(?:\.\d+)?)""".r

    val students = rows.groupBy(r => (r(1), r(3), r(4), r(5))).map {
      case ((id, name, department, semester), results) =>
        val (earned, possible) = results.flatMap { row =>
          (row(6).trim, row(7).trim) match {
            case (maximum(max), score(mark)) => Some((mark.toDouble, max.toInt))
            case _ => None
          }
        }.unzip
        val marks = if (possible.isEmpty) None else Some(100 * earned.sum / possible.sum)
        Student(id, name, department, semester, marks)
    }.toVector.sortBy(_.id)

    val conf = new SparkConf().setAppName("Student Performance").setIfMissing("spark.master", "local[2]")
    val sc = new SparkContext(conf)
    try {
      sc.setLogLevel("ERROR")
      val rdd = sc.parallelize(students, 2)
      val above75 = rdd.filter(_.marks.exists(_ > 75))
      val checked = sc.longAccumulator("Students counted")
      val departments = rdd.map { student =>
        checked.add(1)
        (student.department, 1)
      }.reduceByKey(_ + _)

      println("All students")
      rdd.collect().foreach(println)
      println("\nStudents with more than 75 marks")
      above75.collect().foreach(println)

      println("\nDepartment count RDD lineage")
      println(departments.toDebugString)
      println(s"Students counted before collect: ${checked.value}")
      val counts = departments.collect()
      println(s"Students counted after collect: ${checked.value}")
      counts.sorted.foreach { case (department, count) => println(s"$department: $count") }

      println(f"Average marks: ${rdd.flatMap(_.marks).mean()}%.2f")
      println(s"Highest marks: ${rdd.max()(Ordering.by[Student, Option[Double]](_.marks))}")
    } finally sc.stop()
  }
}
