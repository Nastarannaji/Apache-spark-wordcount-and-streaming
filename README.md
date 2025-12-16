# apache-spark-wordcount-and-streaming
Spark Workshop Project

This project demonstrates batch and streaming data processing using Apache Spark, HDFS, and Spark Structured Streaming.
It includes a classic WordCount example and a real-time windowed aggregation using socket-based streaming.

🔹 Exercise 1: WordCount with Spark
Overview

In this exercise, we implemented a Spark application to count word occurrences from a text file stored in HDFS.

Step 1: Input File Creation

A text file named words.txt was created, where each line contains a single word.
Repeated words were intentionally included to demonstrate Spark’s counting functionality.


Step 2: Uploading File to HDFS

The file was copied into the namenode Docker container and uploaded to HDFS using:

    hdfs dfs -put words.txt /tmp/words.txt

Step 3: Running the Spark WordCount Job

A Spark application (wordcount.py) was executed, which:

Reads the input file from HDFS

Counts word frequencies using Spark transformations

Prints the results to the console

Sample Output
```
mohammad: 6
amir: 4
hasan: 3
```

🔹 Exercise 2: Spark Structured Streaming (Socket Source)
Overview

This exercise demonstrates real-time stream processing using Spark Structured Streaming with window-based aggregation.

Step 1: Data Generation

A Python socket producer (producer_socket.py) was created to generate JSON records with the following schema:
```
{
  "event_timestamp": "2023-10-10 12:00:00",
  "number": 10
}

```
event_timestamp is set to the current system time at the moment of sending

Data is continuously sent to Spark via a socket

Step 2: Streaming Aggregation

A Spark Structured Streaming application (stream_avg.py) was executed, which:

Reads streaming data from a socket

Applies a 1-minute tumbling window

Computes the average of the number field

Outputs results every minute to the console

Output Schema

window_start

window_end

avg(number)

Sample Output
```
window_start: 2023-10-10 12:00:00
window_end: 2023-10-10 12:01:00
avg(number): 15.5
```

🔹 Technical Analysis
Exercise 1: WordCount
Number of Tasks per Job

The number of Spark Tasks equals the number of RDD partitions

If the input file is read as a single partition → 1 Task per Job

Increasing partitions increases the number of Tasks accordingly

Example:
4 partitions → 4 Tasks per Job

Deploy Mode

Executed in Local Mode using:

    local[*]


In a production environment, this could run in client or cluster deploy mode

Partitioning Behavior

Input partitions are determined by:

HDFS block size

spark.default.parallelism

Larger files or higher parallelism result in more partitions

Exercise 2: Structured Streaming
Number of Tasks per Micro-Batch

Each micro-batch is treated as a separate Spark Job

Number of Tasks depends on the number of partitions in the streaming DataFrame

Socket source creates 1 partition by default

Deploy Mode

Executed in Local Mode (local[*])

Can be deployed in client or cluster mode on a Spark cluster

Partitioning in Micro-Batches

Socket streaming source creates a single partition per micro-batch

Partition count can be increased using:

    df.repartition(n)

🔹 Key Learnings

Implemented batch processing using Spark RDDs

Integrated Spark with HDFS for distributed storage

Built real-time streaming pipelines with Structured Streaming

Applied window-based aggregations on event-time data

Gained practical understanding of Spark Jobs, Tasks, and Partitions

🔹 Technologies Used

Apache Spark

Spark Structured Streaming

HDFS

Python (PySpark)

Docker

Socket Programming

🔹 Conclusion

This project provides hands-on experience with Apache Spark’s batch and streaming capabilities.
It demonstrates core distributed processing concepts and serves as a strong foundation for scalable data engineering workflows.


Analyzed Spark execution model including Jobs, Tasks, and Partitions

Worked with Dockerized Hadoop and Spark environments
