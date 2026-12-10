# Advanced Apache Spark with Java

Session 1 hands-on lab manual. Programming language is Java. The business domain is banking and financial services. The environment is Apache Spark 4.3.0, Java 17, Maven, and Docker.

Follow the labs in order. Each lab is a separate manual with the scenario, the files to create, and every command. Lab 00 builds the cluster. Labs 01, 02, and 03 reuse that same project folder.

## Labs

| Lab | Manual | Duration | What you complete |
| --- | --- | --- | --- |
| 00 | [Setup: Spark standalone cluster with Docker](labs/00-setup-apache-spark-standalone-cluster.md) | 30 min | Two workers, a Maven build, and a first Java Spark job |
| 01 | [Java thread pools, ExecutorService, and parallel streams](labs/01-java-thread-pools-executorservice-and-parallel-streams.md) | 35 min | Fixed pools, a cached pool, and ForkJoinPool |
| 02 | [Concurrent Spark jobs, FIFO and FAIR scheduling](labs/02-concurrent-spark-jobs-fifo-and-fair-scheduling.md) | 40 min | Three reports submitted together under FIFO, then FAIR |
| 03 | [Spark memory, JVM profiling, and memory-leak debugging](labs/03-spark-memory-management-jvm-profiling-and-memory-leak-debugging.md) | 40 min | Cache retention, driver retention, and remediation |

Supporting material, including errors, commands, cleanup, the end-of-session questions, and the answer key:

[Troubleshooting, commands, and assessment](labs/appendix-troubleshooting-commands-and-assessment.md)

## How to use a lab

1. Stay in the `spark-java-training` folder created in Lab 00. On Windows that is the `spark-java-training` directory under your user profile.
2. Do the numbered steps in order. Paste each command as a single line in PowerShell.
3. Check the expected output before moving to the next step.
4. Mark the checklist at the end of the lab.
5. If a command fails, open the troubleshooting appendix and repeat the failed step. Do not change the Spark or Java version to get past an error.

The remaining session time is for explanation, a short break, and the assessment. Hands-on work is 145 minutes. The full session is 4 hours.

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

## Four-hour delivery schedule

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

Pre-download the Docker images and run a Maven build once before the session so the first `docker compose pull` does not consume the lab time.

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

Docker Desktop was not running on the authoring machine, so the cluster, `spark-submit`, and the Spark UI steps have not been executed end to end. Run Lab 00 once before the session.
