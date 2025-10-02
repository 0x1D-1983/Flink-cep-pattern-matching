# Flink CEP Pattern Detection 

This project demonstrates pattern detection in data streams using Apache Flink's Complex Event Processing (CEP) capabilities.

The application processes a stream of events (clicks, scrolls, purchases) and detects specific patterns in real-time using Flink CEP. The pattern matching logic looks for sequences of events with specific IDs and types.

Key features:
- Pattern detection using Flink CEP
- Event stream processing
- Kafka integration for input/output
- Unit tests for pattern matching logic
- Integration tests for full pipeline

The pattern detection is configured to identify sequences of:
1. A "start" event with ID=1
2. Followed by a "middle" event with ID=2  
3. Followed by an "end" event with ID=3

When a matching pattern is found, it outputs a message with the detected event sequence.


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