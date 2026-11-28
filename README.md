# Assignment 1: Student Academic Performance Analysis Using Apache Spark RDDs

**Student name:** Rajsav  
**Roll number:** DL.AI.U4AID24129

## Overview

This assignment uses Spark RDDs to look at a small set of student marks. Each record has a student ID, name, department, semester, and marks. The program prints the student records, lists students scoring above 75, counts students by department, calculates department averages, and finds the highest mark.

The sample records are included in the Scala file, so there is no separate dataset to submit.

## Requirements

- Java 8 or later
- Scala 2.12
- Apache Spark 3.5.x
- sbt 1.10.x

## Build and run

From this directory:

```bash
sbt package
spark-submit --class StudentAcademicPerformance --master local[*] target/scala-2.12/student-academic-performance-rdds_2.12-1.0.0.jar
```

To run on a cluster, omit `--master local[*]` and use the cluster's configured Spark master and deployment settings.

## RDD operations used

| Task | RDD operation used |
| --- | --- |
| Display all records | `collect` |
| Marks above 75 | `filter`, then `collect` and `count` |
| Student count by department | `map` and `reduceByKey` |
| Average marks by department | `map`, `reduceByKey`, and `mapValues` |
| Highest marks | `takeOrdered` with marks sorted from highest to lowest |

## Transformations, actions, and lazy evaluation

Operations such as `filter`, `map`, `mapValues`, and `reduceByKey` are transformations. They describe how to make a new RDD, but Spark waits to do the work until an action needs a result. In this program, `collect`, `count`, and `takeOrdered` are actions. The program prints an RDD's lineage with `toDebugString`; the Jobs and Stages pages in Spark's web UI show the execution DAG while it runs.

## DAG and cluster execution

The department count follows this sequence:

```text
Parallelized student collection
            |
     map(department, 1)
            |
  reduceByKey(sum counts)  <-- shuffle boundary between stages
            |
     collect() action
```

The source data is split into four partitions. Spark can run a task for each partition, and the `map` step can happen independently on each one. In `reduceByKey`, Spark brings records with the same department key together across partitions; this is the shuffle boundary shown above. The driver schedules the work and displays the result. On a cluster, executors process partitions on worker machines. A local run uses the same RDD operations on one computer.

## Submission checklist

- Submit this assignment separately from Assignments 2 and 3.
- The source code is in the `src/main/scala` folder. The ZIP is ready if your submission form asks for a source-code file.
- There is no external dataset to upload for this assignment.
