# Flink Quickstart Java Project

This is a basic Apache Flink Java project created using the Flink Maven archetype. It provides a starting point for developing Flink streaming applications.

## Project Details
- GroupId: io.github._0x1d1983
- ArtifactId: flink-quickstart-java 
- Version: 1.0.0
- Flink Version: 2.1.0
- Java Version: 11

## Getting Started

### Prerequisites
- Java 11 or later
- Maven 3.x
- Apache Flink 2.1.0

### Building the Project
To build the project, run:

```
mvn archetype:generate                \
  -DarchetypeGroupId=org.apache.flink   \
  -DarchetypeArtifactId=flink-quickstart-java \
  -DarchetypeVersion=2.1.0
```

```
/usr/libexec/java_home -V
export JAVA_HOME=`/usr/libexec/java_home -v 11.0.16.1`
```

```
   export JAVA_HOME=$(/usr/libexec/java_home -v 11)
   mvn test
```

```
   mvn test -Dtest=PatternMatchingLogicTest  # Fast logic tests
   mvn test -Dtest=DataStreamJobTest         # Component tests
   mvn test -Dtest=DataStreamJobIntegrationTest  # Pipeline tests
```

```
   mvn clean package  # Creates fat JAR
```