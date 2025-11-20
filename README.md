# Company Data Processing Pipeline

## 1. Project Overview

This project contains a Python script (`process_data.py`) designed to perform the Extract, Transform, and Load (ETL) process for company data from two distinct JSON sources:

1.  **`family_tree.json`**: Contains corporate hierarchy and basic company information for a list of companies.
2.  **`data_blocks.json`**: Contains deep, detailed enrichment data for a single company.

The primary goal of this pipeline is to ingest this complex, nested JSON data, normalize it according to a predefined relational schema (ERD), and output a set of clean, query-ready Parquet files. This solution serves as the foundational data processing step for a larger analytics platform.

### Key Features
-   **Parses Complex JSON**: Handles deeply nested objects and lists from source files.
-   **Data Normalization**: Transforms the source data into a set of normalized tables (e.g., `companies`, `addresses`, `company_status`), minimizing redundancy and ensuring data integrity.
-   **Handles Multiple Sources**: Intelligently combines a base list of companies with detailed enrichment data from a separate source.
-   **Data Quality Checks**: Includes a dedicated function to perform basic validation, such as checking for primary key uniqueness and referential integrity.
-   **Scalable Output Format**: Outputs data to Apache Parquet, a columnar storage format optimized for large-scale analytical queries.

## 2. Project Structure

To run this script, your project directory should be structured as follows. The script is designed to process data for multiple companies, each located in its own subdirectory.

```
.
├── companyA/
│   ├── data_blocks.json
│   └── family_tree.json
├── companyB/
│   ├── data_blocks.json
│   └── family_tree.json
├── companyC/
│   ├── data_blocks.json
│   └── family_tree.json
├── process_data.py
└── requirements.txt
```

The script will create an `output_parquet/` directory to store the results.

## 3. Prerequisites

-   Python 3.8+
-   `pip` (Python package installer)

## 4. Setup and Installation

Follow these steps to set up the environment and install the necessary dependencies.

**1. Clone the repository (if applicable)**
```bash
git clone https://github.com/dreytengan/DataEngineeringTask.git
cd DataEngineeringTask
```

**2. Create and activate a virtual environment**

This is a best practice to isolate project dependencies.

*   **On macOS / Linux:**
    ```bash
    python3 -m venv .venv
    source .venv/bin/activate
    ```
*   **On Windows:**
    ```bash
    python -m venv .venv
    .\.venv\Scripts\activate
    ```

**3. Install dependencies**

The required Python libraries are listed in `requirements.txt`.
```bash
pip install -r requirements.txt
```

**`requirements.txt` file:**
```
numpy==2.3.5
pandas==2.3.3
pyarrow==22.0.0
python-dateutil==2.9.0.post0
pytz==2025.2
six==1.17.0
tzdata==2025.2
```

## 5. Usage

Once the setup is complete and the input data is in the correct directory structure, run the script from the root of the project directory:

```bash
python process_data.py
```

### Expected Output
The script will print log messages to the console, indicating its progress as it processes data for each company and saves the output files.

```
2024-05-22 10:30:00 - INFO - Starting data processing pipeline...
2024-05-22 10:30:00 - INFO - Processing data for companyA...
2024-05-22 10:30:01 - INFO - Processing family_tree.json...
2024-05-22 10:30:02 - INFO - Extracted 1299 companies from family tree.
2024-05-22 10:30:02 - INFO - Processing data_block.json...
2024-05-22 10:30:03 - INFO - Extracted detailed enrichment data for DUNS 081466849.
2024-05-22 10:30:03 - INFO - Combining data for table: 'addresses'
2024-05-22 10:30:03 - INFO - Merging enrichment data into 'companies' table...
2024-05-22 10:30:04 - INFO - Running data quality checks...
2024-05-22 10:30:04 - INFO - All data quality checks passed successfully.
2024-05-22 10:30:04 - INFO - Saving transformed companyA data to Parquet files in 'output_parquet'...
2024-05-22 10:30:05 - INFO -   -> Successfully saved companies.parquet
...
```

The final output will be a set of Parquet files located in the `output_parquet/` directory, organized by company.

## 6. Architectural Decisions

A few key decisions were made in the design of this script:

-   **Core Technology**: **Pandas** was chosen for its powerful and readable API for data manipulation. It is ideal for developing and demonstrating the transformation logic clearly. For larger-than-memory datasets, this logic could be migrated to a distributed framework like Apache Spark (on AWS Glue).
-   **ETL Strategy**: The script uses a modular, two-function approach (`process_family_tree` and `process_data_block`) to handle the different data sources. An intermediate **`company_enrichment`** DataFrame is created to cleanly separate the extraction of detailed data from the final step of merging it into the main `companies` table. This improves readability and follows standard ETL staging patterns.
-   **Data Quality**: A dedicated `run_data_quality_checks` function is included to programmatically validate the data post-transformation. This is a crucial step for ensuring the reliability of any production data pipeline.
-   **Defensive Programming**: The `get_nested` helper function is used for all data extraction to make the script resilient to missing keys or unexpected structural changes in the source JSON, preventing the pipeline from crashing on malformed records.

## 7. Future Improvements

This script provides a solid foundation. For a full production system, the following improvements would be considered:

1.  **Configuration Management**: Externalize hardcoded paths and values (like the list of companies) into a configuration file (e.g., `config.yaml`).
2.  **Containerization**: Package the application and its dependencies into a Docker container for consistent execution across different environments (dev, prod) and for deployment on services like AWS ECS.
3.  **CI/CD Integration**: Set up a continuous integration and deployment pipeline (e.g., using GitHub Actions or AWS CodePipeline) to automate testing and deployment.
4.  **Advanced Data Quality**: Integrate a dedicated data quality framework like **Great Expectations** to define a more comprehensive suite of tests and generate data quality reports.
5.  **Scheduler Integration**: Instead of a manual run, the script would be triggered by a scheduler like **Airflow** or **Amazon EventBridge**, which would also handle dependency management and retries.