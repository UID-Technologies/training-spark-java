# Lab 00 – Apache Spark Standalone Cluster Setup Using Docker

| | |
| --- | --- |
| Duration | 30 minutes, plus the first image download |
| Level | Intermediate |
| Domain | Banking and financial services |
| Prerequisite | Windows 10 or 11, with virtualization available |
| You will build | A two-worker Spark standalone cluster and a first Java application |

## **Description**

A banking team needs one Spark environment that every developer can start the same way. In this lab you create that environment with Docker Compose, compile a Java application with Maven inside Docker, and submit it to the cluster. Later labs reuse this project folder and this cluster.

You do not install Spark, Java, or Maven on Windows. The containers provide them. An IDE is useful for editing files. Java language support in the IDE is optional.

## **Learning outcomes**

- Start a Spark master and two workers and confirm them in the Master UI.
- Build a Java JAR with the Maven container.
- Submit the JAR with `spark-submit` so the driver runs in `spark-client` and the tasks run on the workers.
- Read the application UI at http://localhost:4040 while the application is running.

## **Files this lab creates**

Work in a new folder named `spark-java-training` under your Windows user directory. This lab creates:

- `compose.yaml`
- `pom.xml`
- `src/main/java/com/training/spark/SparkVerification.java`
- the `conf`, `data`, and `diagnostics` directories

Later labs add the other Java files. Do not create those files yet.

## **Setup required on the workstation**

Complete Steps 1 through 4 before you create the project. Those steps confirm virtualization, WSL 2, Docker Desktop, and an editor. If Docker Desktop is already running and `docker info` reports `linux`, start at Step 3 to confirm the commands, then continue at Step 5.

## **Software and version requirements**

We will use Apache Spark 4.3.0, with Java 17 and Scala 2.13-compatible Spark libraries. Spark 4.3.0 supports Java 17, 21 and 25. Java 17 is selected to maintain compatibility with common enterprise Java environments.

| Software                   | Version / Configuration             |
| -------------------------- | ----------------------------------- |
| Apache Spark               | 4.3.0                               |
| Java JDK                   | 17 LTS                              |
| Apache Maven               | 3.9.x                               |
| Scala binary compatibility | 2.13                                |
| Docker Desktop             | Current supported release           |
| Docker Compose             | V2                                  |
| IDE                        | Visual Studio Code or IntelliJ IDEA |
| Operating system           | Windows 10/11 with WSL 2            |
| Spark deployment           | Standalone cluster                  |
| Spark Master               | 1                                   |
| Spark Workers              | 2                                   |
| Application language       | Java                                |
| Application packaging      | JAR                                 |
| Python                     | Not required                        |

### **Hardware requirements**

| Resource        | Minimum         | Recommended     |
| --------------- | --------------- | --------------- |
| CPU             | 4 logical cores | 8 logical cores |
| RAM             | 8 GB            | 16 GB or more   |
| Free disk space | 20 GB           | 30 GB           |
| Virtualization  | Enabled         | Enabled         |
| Internet        | Required        | Broadband       |

The full two-worker environment is recommended for machines with 16 GB RAM. An 8 GB machine may need reduced resources.

## **1. Business scenario**

A banking organization is developing a distributed transaction processing platform using Apache Spark and Java.

Before developing applications, the engineering team needs a consistent Spark environment that supports multiple worker nodes, distributed execution, concurrent job submission and performance monitoring.

You are responsible for provisioning the development environment.

## **2. Architecture**

Two Spark workers provide separate executor JVMs, allowing learners to observe distributed tasks, JVM memory and scheduling.

### **Services we will create**

| Container      | Responsibility                                       |
| -------------- | ---------------------------------------------------- |
| spark-master   | Coordinates cluster resources                        |
| spark-worker-1 | Runs distributed Spark executor tasks                |
| spark-worker-2 | Runs distributed Spark executor tasks                |
| spark-client   | Submits Java applications and hosts the driver       |
| maven          | Compiles and packages the Java application on demand |

### **Monitoring URLs**

| Interface            | URL                                                                   |
| -------------------- | --------------------------------------------------------------------- |
| Spark Master UI      | [http://localhost:8080](http://localhost:8080) |
| Spark Worker 1 UI    | [http://localhost:8081](http://localhost:8081) |
| Spark Worker 2 UI    | [http://localhost:8082](http://localhost:8082) |
| Spark Application UI | [http://localhost:4040](http://localhost:4040) |

The master and worker interfaces are available while the respective services are running. The application UI becomes available only when a Spark application is running.

## **Step 1 – Verify virtualization and WSL 2**

### **1.1 Check virtualization**

On Windows:

1. Press **Ctrl + Shift + Esc** to open Task Manager.
2. Select the **Performance** tab.
3. Select **CPU**.
4. Locate the **Virtualization** property.
5. Confirm that it displays **Enabled**.

If virtualization is disabled, contact your administrator or enable it through the machine's BIOS/UEFI configuration.

### **1.2 Verify WSL**

1. Open the Windows Start menu.
2. Search for PowerShell.
3. Right-click PowerShell and select **Run as administrator**.
4. Execute:

```
wsl --status
```

If WSL is not installed, execute:

```
wsl --install
```

Restart Windows if prompted.

Update WSL:

```
wsl --update
```

Set WSL 2 as the default:

```
wsl --set-default-version 2
```

**Explanation:** Docker Desktop uses WSL 2 to run the Linux containers required for our Spark environment.

## **Step 2 – Install Docker Desktop**

If Docker Desktop is already running, proceed to Step 3.

1. Open [Docker Desktop installation for Windows](https://docs.docker.com/desktop/setup/install/windows-install/).
2. Download the Windows installer appropriate for your processor architecture.
3. Run the downloaded installer.
4. Select the WSL 2 backend if prompted.
5. Complete the installation.
6. Restart the machine if required.
7. Launch Docker Desktop.
8. Accept the applicable licensing terms, subject to your organization's policy.

### **Configure Docker Desktop**

1. Click the **Settings** gear icon.
2. Open **General**.
3. Verify that **Use the WSL 2 based engine** is enabled.
4. Click **Apply & restart** if you modified the settings.

The exact installer and menu labels can vary slightly by Docker Desktop release.

## **Step 3 – Verify Docker and Docker Compose**

Open a new PowerShell terminal.

Execute:

```
docker --version
```

```
docker compose version
```

```
docker info --format '{{.OSType}}'
```

Expected output for the last command:

```
linux
```

Run a test container:

```
docker run --rm hello-world
```

Expected result:

```
Hello from Docker!
```

If all commands execute successfully, Docker is ready.

## **Step 4 – Install and configure Visual Studio Code**

If you already have VS Code or IntelliJ IDEA, you can use your existing IDE.

For learners using VS Code:

1. Open [https://code.visualstudio.com/](https://code.visualstudio.com/).
2. Download the Windows installer.
3. Execute the installer.
4. Enable **Add to PATH** during installation, if available.
5. Complete the installation.
6. Launch Visual Studio Code.
7. Select **Extensions** from the left navigation or press **Ctrl + Shift + X**.
8. Install the following extensions.

| Extension               | Publisher | Purpose           |
| ----------------------- | --------- | ----------------- |
| Extension Pack for Java | Microsoft | Java development  |
| Container Tools         | Microsoft | Docker management |
| YAML                    | Red Hat   | YAML editing      |

We will use containerized Maven and Java for compilation and execution. A local Java or Maven installation is therefore not mandatory, although IDE Java language features may require a locally configured JDK.

## **Step 5 – Create the Java project structure**

Open PowerShell and execute:

```
cd $HOME

mkdir spark-java-training

cd spark-java-training

New-Item -ItemType Directory -Force -Path "src/main/java/com/training/spark"

New-Item -ItemType Directory -Force -Path "conf"

New-Item -ItemType Directory -Force -Path "data"

New-Item -ItemType Directory -Force -Path "diagnostics"
```

Open the project in VS Code:

```
code .
```

If the `code` command is unavailable:

1. Open Visual Studio Code.
2. Select **File → Open Folder**.
3. Browse to `spark-java-training` in your Windows user directory.
4. Click **Select Folder**.
5. Trust the workspace if prompted.

The final project structure will be:

```
spark-java-training/
│
├── compose.yaml
├── pom.xml
│
├── conf/
│   └── fairscheduler.xml
│
├── data/
├── diagnostics/
│
├── src/
│   └── main/
│       └── java/
│           └── com/
│               └── training/
│                   └── spark/
│                       ├── SparkVerification.java
│                       ├── ThreadPoolLab.java
│                       ├── ParallelStreamLab.java
│                       ├── ConcurrentSparkJobsLab.java
│                       └── MemoryDebuggingLab.java
│
└── target/
    └── spark-java-training.jar
```

The `target` directory is created by Maven in Step 14. In this lab, create the directories now and create only `SparkVerification.java` when you reach Step 13. `fairscheduler.xml` and the other Java classes belong to later labs.

## **Step 6 – Create the Docker Compose file**

In VS Code:

1. Select the **Explorer** icon.
2. Right-click the root project folder.
3. Select **New File**.
4. Enter `compose.yaml`.
5. Paste the following complete configuration.
6. Press **Ctrl + S** to save.

```
services:

  spark-master:
    image: spark:4.3.0-scala2.13-java17-ubuntu
    container_name: spark-master
    hostname: spark-master

    entrypoint: ["/opt/spark/bin/spark-class"]

    command:
      - org.apache.spark.deploy.master.Master
      - --host
      - spark-master
      - --port
      - "7077"
      - --webui-port
      - "8080"

    environment:
      SPARK_DAEMON_MEMORY: 512m

    ports:
      - "127.0.0.1:8080:8080"

    networks:
      - spark-network

  spark-worker-1:
    image: spark:4.3.0-scala2.13-java17-ubuntu
    container_name: spark-worker-1
    hostname: spark-worker-1

    entrypoint: ["/opt/spark/bin/spark-class"]

    command:
      - org.apache.spark.deploy.worker.Worker
      - --host
      - spark-worker-1
      - --cores
      - "2"
      - --memory
      - "2g"
      - --webui-port
      - "8081"
      - spark://spark-master:7077

    environment:
      SPARK_DAEMON_MEMORY: 512m

    ports:
      - "127.0.0.1:8081:8081"

    depends_on:
      - spark-master

    networks:
      - spark-network

  spark-worker-2:
    image: spark:4.3.0-scala2.13-java17-ubuntu
    container_name: spark-worker-2
    hostname: spark-worker-2

    entrypoint: ["/opt/spark/bin/spark-class"]

    command:
      - org.apache.spark.deploy.worker.Worker
      - --host
      - spark-worker-2
      - --cores
      - "2"
      - --memory
      - "2g"
      - --webui-port
      - "8081"
      - spark://spark-master:7077

    environment:
      SPARK_DAEMON_MEMORY: 512m

    ports:
      - "127.0.0.1:8082:8081"

    depends_on:
      - spark-master

    networks:
      - spark-network

  spark-client:
    image: spark:4.3.0-scala2.13-java17-ubuntu
    container_name: spark-client
    hostname: spark-client

    working_dir: /workspace

    entrypoint: ["/bin/bash", "-c"]
    command: ["sleep infinity"]

    volumes:
      - ./:/workspace

    ports:
      - "127.0.0.1:4040:4040"

    depends_on:
      - spark-master

    networks:
      - spark-network

  maven:
    image: maven:3.9.11-eclipse-temurin-17

    working_dir: /workspace

    volumes:
      - ./:/workspace
      - maven-cache:/root/.m2

    profiles:
      - build

    networks:
      - spark-network

networks:
  spark-network:
    driver: bridge

volumes:
  maven-cache:
```

Both image tags below are published library images.

- Spark tags: https://hub.docker.com/_/spark/tags (`spark:4.3.0-scala2.13-java17-ubuntu`)
- Maven tags: https://hub.docker.com/_/maven/tags (`maven:3.9.11-eclipse-temurin-17`)

### **Understand the Docker configuration**

| Configuration    | Explanation                                                      |
| ---------------- | ---------------------------------------------------------------- |
| `spark-master`   | Starts the Spark master process                                  |
| `spark-worker-1` | Registers the first worker with the master                       |
| `spark-worker-2` | Registers the second worker with the master                      |
| `spark-client`   | Provides an environment to execute `spark-submit`                |
| `maven`          | Downloads dependencies and builds the application JAR            |
| `--cores 2`      | Advertises two task execution cores per worker                   |
| `--memory 2g`    | Advertises 2 GB of Spark application memory per worker           |
| `spark-network`  | Provides communication between containers                        |
| `maven-cache`    | Retains downloaded Maven dependencies                            |
| `/workspace`     | Maps the local Java project into the build and client containers |

**Important:** The worker core and memory settings are Spark resource allocations, not hard Docker CPU and memory limits.

The second worker also uses port 8081 internally, but Docker publishes it as port 8082 on your computer.

We intentionally bind the monitoring ports to localhost. This is a development environment, not a secured production cluster.

## **Step 7 – Validate and download Docker images**

Open the VS Code terminal using **Terminal → New Terminal**.

Confirm that you are in the project directory:

```
Get-Location
```

Validate the Compose file:

```
docker compose config
```

Download the Spark and Maven images:

```
docker compose --profile build pull
```

Verify the downloaded images:

```
docker images
```

You should find:

```
REPOSITORY   TAG
spark        4.3.0-scala2.13-java17-ubuntu
maven        3.9.11-eclipse-temurin-17
```

The first download may take several minutes depending on the internet connection.

## **Step 8 – Start the Spark standalone cluster**

Execute:

```
docker compose up -d
```

Verify:

```
docker compose ps
```

Expected running services:

```
spark-master
spark-worker-1
spark-worker-2
spark-client
```

The Maven service does not run continuously. We will start it when building our application.

### **Verify through Docker Desktop**

1. Open Docker Desktop.
2. Select **Containers**.
3. Locate the Compose project named `spark-java-training`.
4. Expand the project.
5. Verify that all four Spark services are running.
6. Select `spark-master` and open **Logs** to view startup information.
7. Select either worker and inspect its logs.

Alternatively, execute:

```
docker compose logs spark-master
```

```
docker compose logs spark-worker-1
```

```
docker compose logs spark-worker-2
```

The worker logs should indicate successful registration with the master.

## **Step 9 – Verify Spark Master Web UI**

Open Chrome or Microsoft Edge.

Navigate to:

http://localhost:8080

The Spark Master page should show:

| Master UI field | Expected value |
| --- | --- |
| Spark Master | `spark://spark-master:7077` |
| Alive Workers | 2 |
| Total Cores | 4 |
| Total Worker Memory | 4 GB |
| Running Applications | 0 |

**Workers**

| Worker | State | Cores | Memory |
| --- | --- | --- | --- |
| spark-worker-1 | ALIVE | 2 | 2 GB |
| spark-worker-2 | ALIVE | 2 | 2 GB |

Worker identifiers in the UI can be longer than the container hostnames. The state, core count, and memory are the values to check.

Confirm all of the following before you continue:

- Alive Workers: 2
- Total Cores: 4
- Total advertised memory: 4 GB
- Both workers show state ALIVE

If only one worker appears, inspect that worker's container logs before continuing. The commands are in Step 8.

## **Step 10 – Verify both Worker Web UIs**

Open the first worker:

[http://localhost:8081](http://localhost:8081)

Open the second worker:

[http://localhost:8082](http://localhost:8082)

On each worker UI, identify its master address, worker ID, total cores, available memory and running executors.

There should be no running application executors yet.

Use the published localhost addresses above. Links inside Spark's master and worker pages may contain internal Docker hostnames that your Windows browser cannot resolve.

## **Step 11 – Verify Java, Spark and Maven versions**

Execute:

```
docker compose exec spark-client java -version
```

```
docker compose exec spark-client javac -version
```

```
docker compose exec spark-client /opt/spark/bin/spark-submit --version
```

Verify Maven:

```
docker compose run --rm maven mvn -version
```

Expected major versions:

```
Java: 17
Apache Spark: 4.3.0
Scala: 2.13.x
Apache Maven: 3.9.11
```

Exact Java and Scala patch versions may differ.

## **Step 12 – Create the Maven configuration**

In the root project folder, create:

```
pom.xml
```

Paste the following content.

```
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.training</groupId>
    <artifactId>spark-java-training</artifactId>
    <version>1.0.0</version>
    <packaging>jar</packaging>

    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <spark.version>4.3.0</spark.version>
        <scala.binary.version>2.13</scala.binary.version>
    </properties>

    <dependencies>

        <dependency>
            <groupId>org.apache.spark</groupId>
            <artifactId>spark-core_${scala.binary.version}</artifactId>
            <version>${spark.version}</version>
            <scope>provided</scope>
        </dependency>

        <dependency>
            <groupId>org.apache.spark</groupId>
            <artifactId>spark-sql_${scala.binary.version}</artifactId>
            <version>${spark.version}</version>
            <scope>provided</scope>
        </dependency>

    </dependencies>

    <build>

        <finalName>spark-java-training</finalName>

        <plugins>

            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.14.1</version>
            </plugin>

            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-jar-plugin</artifactId>
                <version>3.4.2</version>
            </plugin>

        </plugins>

    </build>

</project>
```

### **Understand Maven dependencies**

| Dependency          | Purpose                                        |
| ------------------- | ---------------------------------------------- |
| spark-core_2.13     | SparkContext, scheduling, RDD APIs             |
| spark-sql_2.13      | SparkSession, Dataset, DataFrame and SQL APIs  |
| provided            | Dependencies are supplied by the Spark runtime |
| compiler release 17 | Compiles Java 17-compatible bytecode           |
| finalName           | Produces `spark-java-training.jar`             |

Spark dependencies are not bundled inside our application JAR because they are already present in the Spark Docker image.

## **Step 13 – Create the first Java Spark application**

Inside:

```
src/main/java/com/training/spark/
```

Create:

```
SparkVerification.java
```

Paste the complete code:

```
package com.training.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

public class SparkVerification {

    public static void main(String[] args)
            throws Exception {

        SparkSession spark = SparkSession.builder()
                .appName("Spark-Java-Verification")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        try {

            System.out.println(
                    "Spark Version: " + spark.version());

            System.out.println(
                    "Master: " + spark.sparkContext().master());

            System.out.println(
                    "Default Parallelism: "
                    + spark.sparkContext().defaultParallelism());

            Dataset<Row> numbers = spark
                    .range(1, 101, 1, 8)
                    .toDF("number");

            Dataset<Row> result = numbers.withColumn(
                    "square",
                    col("number").multiply(col("number"))
            );

            System.out.println("\nSAMPLE RECORDS");

            result.show(10);

            long count = result.count();

            long total = result
                    .agg(sum("number"))
                    .first()
                    .getLong(0);

            System.out.println("Total Records: " + count);
            System.out.println("Sum: " + total);

            if (count != 100 || total != 5050) {
                throw new IllegalStateException(
                        "Environment verification failed");
            }

            System.out.println("Verification: PASSED");

            System.out.println(
                    "Open http://localhost:4040");

            System.out.println(
                    "Application stays active for 90 seconds");

            Thread.sleep(90_000);

        } finally {
            spark.stop();
        }
    }
}
```

### **Understand the application**

| Code                     | Explanation                              |
| ------------------------ | ---------------------------------------- |
| `SparkSession.builder()` | Creates the Spark application            |
| `spark.range()`          | Generates distributed numeric data       |
| `Dataset<Row>`           | Java representation of a Spark DataFrame |
| `withColumn()`           | Creates a new calculated column          |
| `show()`                 | Executes the query and displays results  |
| `count()`                | Counts distributed records               |
| `agg()`                  | Performs distributed aggregation         |
| `Thread.sleep()`         | Keeps Spark UI available for inspection  |
| `spark.stop()`           | Releases Spark resources                 |

Notice that we do not hardcode `.master("local[4]")`. The master address will be supplied using `spark-submit`, allowing the same application to run locally or on a cluster.

## **Step 14 – Build the Java application**

Save all files.

In the VS Code PowerShell terminal, execute:

```
docker compose run --rm maven mvn clean package -DskipTests
```

Maven will:

1. Download Spark dependencies.
2. Download required build plugins.
3. Compile Java source code.
4. Package compiled classes into a JAR.

Expected output:

```
[INFO] BUILD SUCCESS
```

Verify the generated JAR:

```
Get-ChildItem target
```

Confirm this file exists:

```
spark-java-training.jar
```

## **Step 15 – Submit the application to the Spark cluster**

Execute the following command from the project directory. Paste it as one line. PowerShell does not continue a command when the line ends with `\`.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.SparkVerification --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=8 /workspace/target/spark-java-training.jar
```

### **Understand the submission parameters**

| Parameter                      | Purpose                                          |
| ------------------------------ | ------------------------------------------------ |
| `--class`                      | Java main class to execute                       |
| `--master`                     | Spark standalone cluster address                 |
| `--deploy-mode client`         | Runs the driver inside spark-client              |
| `--driver-memory 1g`           | Configures 1 GB driver heap                      |
| `--executor-memory 1g`         | Configures 1 GB heap per executor                |
| `--executor-cores 2`           | Requests two cores per executor                  |
| `--total-executor-cores 4`     | Requests four executor cores in total            |
| `spark.driver.host`            | Advertises the Docker hostname to executors      |
| `spark.driver.bindAddress`     | Allows the driver to listen inside the container |
| `spark.ui.port`                | Configures application UI port 4040              |
| `spark.sql.shuffle.partitions` | Reduces shuffle partitions for training          |

## **Step 16 – Verify application results**

Expected terminal output:

```
Spark Version: 4.3.0
Master: spark://spark-master:7077
Default Parallelism: 4

+------+------+
|number|square|
+------+------+
|     1|     1|
|     2|     4|
|     3|     9|
|     4|    16|
|     5|    25|
...
+------+------+

Total Records: 100
Sum: 5050
Verification: PASSED
```

`spark.range(1, 101)` produces the integers 1 through 100. Their sum is `100 * 101 / 2 = 5050`. If either check fails, the program throws `Environment verification failed` and you should stop and use the troubleshooting appendix.

The application then waits 90 seconds so the application UI stays available.

## **Step 17 – Inspect the running application**

### **17.1 Spark Master UI**

Open [http://localhost:8080](http://localhost:8080).

1. Locate **Running Applications**.
2. Find `Spark-Java-Verification`.
3. Observe the assigned application ID.
4. Observe the number of allocated cores.
5. Check executor memory allocation.

### **17.2 Spark Application UI**

Open http://localhost:4040 while the application is still in its 90-second wait.

Use these tabs:

| Tab | What to look for |
| --- | --- |
| Jobs | Completed actions and their timelines |
| Stages | Tasks, shuffle, and execution details |
| Storage | Persisted datasets. This application does not persist any |
| Environment | Spark properties and JVM configuration |
| Executors | The driver and the distributed executors |
| SQL / DataFrame | SQL and DataFrame execution plans |

The page title should include `Spark-Java-Verification`. Actual Spark UI formatting can differ between patch releases.

Perform these actions:

1. Select **Jobs** and examine completed jobs.
2. Select **Stages** and open a completed stage.
3. Observe the number of tasks.
4. Select **Executors**.
5. Verify the driver and, normally, two distributed executors.
6. Select **Environment**.
7. Search for `spark.master`.
8. Confirm its value is `spark://spark-master:7077`.

After 90 seconds, the application will stop and the application UI will disappear. The Spark cluster itself remains active.

Do not start Lab 01 until every item below is done.

## **Lab 00 – Completion checklist**

Mark each item in this file when you have completed it.

- [ ] Docker Desktop is running and `docker info` reports the operating system type `linux`.
- [ ] Spark master is running.
- [ ] Two Spark workers are registered and ALIVE.
- [ ] The master UI shows four advertised cores and 4 GB of worker memory.
- [ ] Java 17, Spark 4.3.0, and Maven 3.9.11 were printed by the version commands.
- [ ] Maven printed `BUILD SUCCESS`.
- [ ] `target/spark-java-training.jar` exists.
- [ ] The application printed `Total Records: 100`, `Sum: 5050`, and `Verification: PASSED`.
- [ ] http://localhost:4040 opened while the application was still waiting.

## **If a step fails**

Stop on the failing step. Do not skip ahead. Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md), then repeat the step from the command that failed.
