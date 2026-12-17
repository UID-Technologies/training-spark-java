# Advanced Apache Spark with Java

Hands-on lab manual for banking and financial services. The language is Java. The environment is Apache Spark 4.3.0, Java 17, Maven, and Docker.

Lab 00 builds the cluster. Every later lab uses that same `spark-java-training` folder. Session 1 labs build on each other. Sessions 2 and 3 are separate Java classes: you can start any lab in those sessions without completing the others in the same session.

## Labs

### Session 1

Do these in order. Hands-on time is 145 minutes.

| Lab | Manual | Duration | What you complete |
| --- | --- | --- | --- |
| 00 | [Setup: Spark standalone cluster with Docker](labs/00-setup-apache-spark-standalone-cluster.md) | 30 min | Two workers, a Maven build, and a first Java Spark job |
| 01 | [Java thread pools, ExecutorService, and parallel streams](labs/01-java-thread-pools-executorservice-and-parallel-streams.md) | 35 min | Fixed pools, a cached pool, and ForkJoinPool |
| 02 | [Concurrent Spark jobs, FIFO and FAIR scheduling](labs/02-concurrent-spark-jobs-fifo-and-fair-scheduling.md) | 40 min | Three reports submitted together under FIFO, then FAIR |
| 03 | [Spark memory, JVM profiling, and memory-leak debugging](labs/03-spark-memory-management-jvm-profiling-and-memory-leak-debugging.md) | 40 min | Cache retention, driver retention, and remediation |

### Session 2

These three labs share the Lab 00 cluster and the Maven project. They do not share Java classes or datasets. Hands-on time is 130 minutes.

Teach Lab 05 before Lab 04 when the audience is new to Structured Streaming. The lab numbers follow the topic order: stateful operations, then the streaming introduction, then UDFs.

| Lab | Manual | Duration | What you complete |
| --- | --- | --- | --- |
| 04 | [Stateful vs. stateless operations](labs/04-stateful-vs-stateless-operations.md) | 45 min | A rate-source stream, append mode, and a customer aggregation with a shared checkpoint |
| 05 | [Introduction to Structured Streaming](labs/05-introduction-to-structured-streaming.md) | 45 min | A JSON file stream, micro-batches, and a checkpoint |
| 06 | [User-defined functions](labs/06-user-defined-functions.md) | 40 min | Java UDFs from DataFrame code and SQL, compared with built-in expressions |

### Session 3

These three labs share the Lab 00 cluster and the Maven project. They do not share Java classes. Hands-on time is 155 minutes. Teach them in order: partitions and cache, then broadcast joins, then skew.

| Lab | Manual | Duration | What you complete |
| --- | --- | --- | --- |
| 07 | [Partitioning, repartition, coalesce, and caching](labs/07-spark-partitioning-and-caching.md) | 55 min | Partition counts, shuffle versus coalesce, and a reused cached report |
| 08 | [Broadcast joins](labs/08-spark-broadcast-joins.md) | 45 min | A sort-merge join and a broadcast hash join with the same regional totals |
| 09 | [Data skew and salting](labs/09-spark-data-skew-and-salting.md) | 55 min | A hot customer key, salted join, and unchanged customer totals |

Supporting material, including errors, commands, cleanup, the end-of-session questions, and the answer key:

[Troubleshooting, commands, and assessment](labs/appendix-troubleshooting-commands-and-assessment.md)

## How to use a lab

1. Stay in the `spark-java-training` folder created in Lab 00. On Windows that is the `spark-java-training` directory under your user profile.
2. Do the numbered steps in order. Paste each command as a single line in PowerShell.
3. Check the expected output before moving to the next step.
4. Mark the checklist at the end of the lab.
5. If a command fails, open the troubleshooting appendix and repeat the failed step. Do not change the Spark or Java version to get past an error.

Session 1 hands-on work is 145 minutes. Session 2 is 130 minutes. Session 3 is 155 minutes. Each sits inside its own 4-hour session. The remaining time is for explanation, a short break, and discussion.

## Software used by every lab

Lab 00 has the full workstation setup. These are the versions the labs are written for.

| Software | Version |
| --- | --- |
| Apache Spark | 4.3.0, image `spark:4.3.0-scala2.13-java17-ubuntu` |
| Java | 17, supplied by the Spark and Maven images |
| Apache Maven | 3.9.11, image `maven:3.9.11-eclipse-temurin-17` |
| Scala binary compatibility | 2.13 |
| Docker Compose | V2 |
| Operating system | Windows 10 or 11 with WSL 2 |

Use a machine with at least 4 logical cores, 8 GB RAM, and 20 GB free disk. 16 GB RAM is the comfortable size for two workers. Python is not required.

## Session 1 delivery schedule

| Activity | Duration |
| --- | --- |
| Lab 00 – Docker, Spark, and Maven setup | 30 min |
| Thread pools and parallel streams, explanation | 35 min |
| Lab 01 – Java parallel processing | 35 min |
| Concurrent Spark jobs and scheduling, explanation | 20 min |
| Lab 02 – Concurrent Spark jobs | 40 min |
| Break | 10 min |
| Spark memory and JVM profiling, explanation | 20 min |
| Lab 03 – Memory troubleshooting | 40 min |
| Assessment and discussion | 10 min |
| **Total** | **240 min** |

## Session 2 delivery schedule

Recommended teaching order is Lab 05, then Lab 04, then Lab 06.

| Activity | Duration |
| --- | --- |
| Recap of the cluster and the previous session | 10 min |
| Structured Streaming fundamentals | 20 min |
| Lab 05 – Introduction to Structured Streaming | 45 min |
| Stateful and stateless explanation | 25 min |
| Lab 04 – Stateful and stateless operations | 45 min |
| Break | 10 min |
| UDF concepts and performance | 25 min |
| Lab 06 – Java UDF implementation | 40 min |
| Assessment and production practices | 20 min |
| **Total** | **240 min** |

## Session 3 delivery schedule

Teach Lab 07, then Lab 08, then Lab 09.

| Activity | Duration |
| --- | --- |
| Recap of the cluster and shuffle | 10 min |
| Partitions, tasks, and caching | 20 min |
| Lab 07 – Partitioning and caching | 55 min |
| Broadcast joins | 15 min |
| Lab 08 – Broadcast joins | 45 min |
| Break | 10 min |
| Skew and salting | 15 min |
| Lab 09 – Data skew and salting | 55 min |
| Compare the three techniques | 15 min |
| **Total** | **240 min** |

Pre-download the Docker images and run a Maven build once before a session so the first `docker compose pull` does not consume the lab time.

## Checked for this edition

These points were checked against the published Spark 4.3.0 documentation and the Docker Hub library images, and against the source in the labs:

- `spark:4.3.0-scala2.13-java17-ubuntu` and `maven:3.9.11-eclipse-temurin-17` are published image tags.
- Spark 4.3.0 still uses FIFO by default and FAIR when `spark.scheduler.mode=FAIR`, with pools in `spark.scheduler.allocation.file`.
- `pom.xml` and `fairscheduler.xml` are well-formed.
- The Lab 01 programs compile with `javac --release 17`.
- The Lab 02 and Lab 03 classes assemble into balanced programs with a `main` method.
- Lab 00 expects sum `5050` for the integers 1 through 100.
- Lab 01 expects 6 `REVIEW` and 6 `APPROVED` results.
- Lab 03 expects both aggregations to print `1254975000`.
- Lab 04's rate generator matches the published pattern: records 0–4 total C101 25000, C102 35000, C103 15000. Records 0–9 total C101 60000, C102 50000, C103 40000.
- Lab 05's seven accepted payments total 117000, and the 1% fees total 1170.
- Lab 06's one-million-row classification counts are HIGH 399980, LOW 200020, and MEDIUM 400000.
- Spark 4.3.0 still documents `Trigger.ProcessingTime("5 seconds")`, `StreamingQueryProgress.prettyJson()`, and a shared checkpoint path for streaming state.
- Labs 07 and 08 both expect regional amount 500,500,000. Lab 09 expects customer 0 to own 800,000 rows and amount 400,800,000, with 50,000 hot rows on each of 16 salts.

Docker Desktop was not running on the authoring machine, so the cluster, `spark-submit`, and the Spark UI steps have not been executed end to end. Run Lab 00 once before the session, and run Lab 04's shared-volume step before the stateful query.
