# Woolf University. Data Engineering Course. Homework – Apache Airflow

Practice data workflow orchestration using Apache Airflow and MySQL.

## Topic

Build a data processing DAG using:

- Apache Airflow operators
- MySQL integration
- Conditional branching
- Task dependencies
- Sensors and execution delays

## Main Logic

The app should demonstrate:

- Creating a database table if it does not exist
- Randomly selecting a medal type (Bronze, Silver, or Gold)
- Executing a corresponding task through conditional branching
- Counting Olympic medals and storing aggregated results
- Introducing configurable execution delays
- Validating record freshness using a sensor
- Handling successful and failed task execution

## Validation

- The latest database record must not be older than 30 seconds.
- A 35-second delay should demonstrate sensor failure.
