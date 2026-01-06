# Spark Streaming Project

This project demonstrates a simple Spark Structured Streaming application that reads data from a Netcat socket and performs a word count.

## Prerequisites

1.  **Python**: Ensure Python is installed.
2.  **PySpark**: Installed via `pip install pyspark`.
3.  **Netcat**: You need Netcat (nc) installed and available in your PATH.

## How to Run

1.  **Start Netcat**: Open a terminal and start a Netcat server on port 9999:
    ```bash
    nc -lk 9999
    ```
    *(On Windows, you might need to use `nc -lp 9999` or similar depending on your Netcat version)*

2.  **Run the Spark App**: Open another terminal and run the streaming application:
    ```bash
    python streaming_app.py
    ```

3.  **Input Data**: Type some words into the Netcat terminal and press Enter. You should see the word counts updating in the Spark application terminal.

## Project Structure

- `streaming_app.py`: The main Spark Structured Streaming script.
- `README.md`: This file.
