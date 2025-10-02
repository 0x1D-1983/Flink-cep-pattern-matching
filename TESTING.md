# Testing Guide for Flink CEP Job

This document explains how to run the unit tests for the pattern matching logic without needing to submit JARs to the Flink Job Manager.

## Test Structure

The project now includes three types of tests:

### 1. **PatternMatchingLogicTest.java**
- **Purpose**: Tests pure logic without Flink execution environment
- **What it tests**: 
  - `processPatternMatch()` method
  - Pattern definitions in `Patterns` class
  - Event object creation and properties
  - Error handling scenarios

### 2. **DataStreamJobTest.java**
- **Purpose**: Tests individual components with Flink test environment
- **What it tests**:
  - `createInputDataStream()` method
  - `applyPatternMatching()` method
  - Integration with Flink test utilities

### 3. **DataStreamJobIntegrationTest.java**
- **Purpose**: Tests complete pipeline with different data scenarios
- **What it tests**:
  - Full pipeline execution
  - Pattern matching with custom test data
  - Edge cases (no matching data)

## Running Tests

### Run All Tests
```bash
mvn test
```

### Run Specific Test Classes
```bash
# Run only logic tests (fastest)
mvn test -Dtest=PatternMatchingLogicTest

# Run integration tests
mvn test -Dtest=DataStreamJobIntegrationTest

# Run all DataStreamJob tests
mvn test -Dtest=DataStreamJobTest*
```

### Run Individual Test Methods
```bash
# Test specific method
mvn test -Dtest=PatternMatchingLogicTest#testProcessPatternMatchWithValidPattern
```

## Test Benefits

1. **Fast Feedback**: Logic tests run in milliseconds
2. **No Infrastructure**: No need for Kafka or Flink cluster
3. **Isolated Testing**: Each component can be tested independently
4. **Comprehensive Coverage**: Tests cover happy path, edge cases, and error scenarios

## Refactored Code Structure

The `DataStreamJob` has been refactored into testable methods:

- `createInputDataStream()`: Creates input data
- `applyPatternMatching()`: Applies CEP patterns
- `processPatternMatch()`: Processes matched patterns
- `configureKafkaSinks()`: Sets up Kafka sinks

## Test Data

The tests use various scenarios:
- Events with matching patterns (id=1)
- Events without matching patterns
- Empty data streams
- Multiple matching events

## Continuous Integration

These tests can be easily integrated into CI/CD pipelines since they don't require external dependencies like Kafka or Flink clusters.
