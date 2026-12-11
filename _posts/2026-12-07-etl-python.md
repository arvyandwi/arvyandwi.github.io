---
layout: post
title: Extract, Transform, and Load with Python and Open-Meteo API
date: 2026-12-07 11:00:00 +0700
description: From extracting location data to storing clean and structured records in PostgreSQL
tags: [ETL, Python, API, Database, PostgreSQL]
categories: [Data Engineer]
toc:
  sidebar: left
images:
  slider: true
---

From extracting location data to storing clean and structured records in PostgreSQL.

<div class="row mt-3">
    <div class="col-sm mt-3 mt-md-0">
        {% include figure.liquid loading="eager" path="assets/img/etl_pipeline/img_0.jpg" class="img-fluid rounded z-depth-1" %}
    </div>
</div>

## Introduction

Working with data doesn't always start with a perfectly organized dataset. Sometimes, the data we need is scattered across external sources, returned in different formats, and requires a little work before it becomes useful.

That's exactly what I wanted to explore with this project.

I built a simple **ETL (Extract, Transform, Load)** pipeline using Python to retrieve geographical location data from the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo Geocoding API</a>, process the returned records, and store the results in a **PostgreSQL** database.

The goal wasn't just to make an API request and save its response. I wanted to understand how a basic data pipeline works in practice, from retrieving raw data to preparing it for database storage.

## 1. Understanding the Data Source

For this project, I used the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo Geocoding API</a>.

<swiper-container keyboard="true" navigation="true" pagination="true" pagination-clickable="true" pagination-dynamic-bullets="true" rewind="true">
    <swiper-slide>{% include figure.liquid loading="eager" path="assets/img/etl_pipeline/img_1.jpg" class="img-fluid rounded z-depth-1" %}</swiper-slide>
    <swiper-slide>{% include figure.liquid loading="eager" path="assets/img/etl_pipeline/img_2.jpg" class="img-fluid rounded z-depth-1" %}</swiper-slide>
    <swiper-slide>{% include figure.liquid loading="eager" path="assets/img/etl_pipeline/img_3.jpg" class="img-fluid rounded z-depth-1" %}</swiper-slide>
</swiper-container>

The expected JSON output should look like:
```json
{
    "results": [
        {
            "id": 5128581,
            "name": "New York",
            "latitude": 40.71427,
            "longitude": -74.00597,
            "elevation": 10,
            "feature_code": "PPL",
            "country_code": "US",
            "admin1_id": 5128638,
            "timezone": "America/New_York",
            "population": 8804190,
            "postcodes": [
                "10001",
                "10002",
                "10003",
                "10004",
                "10005",
                ...
            ],
            "country_id": 6252001,
            "country": "United States",
            "admin1": "New York"
        },
        {
            ...
        }
    ],
    "generationtime_ms": 0.36370754
}
```

The API allows users to search for geographical locations using a location `name`. It returns information such as:

- Location ID and name
- Latitude and longitude
- Elevation
- Country and country code
- Timezone
- Population
- Administrative region
- Postal codes

```python
API_URL = "https://geocoding-api.open-meteo.com/v1/search"

API_PARAMS = {
    "name": "New York"
}
```

For the initial implementation, I used `New York` as the search keyword.

The API returned 10 location records, each containing geographical information that could later be used for further analysis or other data-related applications.

The response came in JSON format, which made it straightforward to process using Python.

## 2. Designing the ETL Workflow

I divided the pipeline into three main stages: ***Extract***, ***Transform***, and ***Load***.

<div class="row mt-3">
    <div class="col-sm mt-3 mt-md-0">
        {% include figure.liquid loading="eager" path="assets/img/etl_pipeline/img_6.jpg" class="img-fluid rounded z-depth-1" zoomable = true %}
    </div>
</div>
<div class="caption">
    The corresponding flow should be as Extract the data from <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo API</a> with Python Requests → Transform using Pandas → Load the data to PostgreSQL.
</div>

Each stage has its own responsibility, making the overall process easier to understand, maintain, and troubleshoot.

### Extract — Getting Data from the API

The first step was retrieving data from the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo API</a>.

```python
def extract_data():

    print("\n[EXTRACT] Fetching data from Open-Meteo API...")

    response = requests.get(
        API_URL,
        params=API_PARAMS,
        timeout=10
    )

    # Raise an error if the API request fails
    response.raise_for_status()

    # Convert API response into Python dictionary
    data = response.json()

    # Get location results from API response
    locations = data.get("results", [])

    if not locations:
        raise ValueError("No location data found!")

    # Convert API results into DataFrame
    df = pd.DataFrame(locations)

    print(f"[EXTRACT] Successfully fetched {len(df)} records.")

    return df
```

I used Python's requests library to send an **HTTP GET request**, passing the location `name` as an API parameter.

After receiving the response, I checked whether the request was successful using `raise_for_status()`. The JSON response was then converted into a Pandas DataFrame.

This allowed me to work with the API response in a tabular format instead of manually processing individual JSON objects.

### Transform — Cleaning and Preparing the Data

Raw API responses aren't always ready to be inserted directly into a database.

```python
# Columns that will be stored in Database
COLUMNS = [
    "id",
    "name",
    "latitude",
    "longitude",
    "elevation",
    "feature_code",
    "country_code",
    "admin1_id",
    "timezone",
    "population",
    "postcodes",
    "country_id",
    "country",
    "admin1",
    "created_at",
    "updated_at"
]
```

```python
# Columns that should contain numeric, float, double values
NUMERIC_COLUMNS = [
    "latitude",
    "longitude",
    "elevation"
]
```

```python
# Columns that should contain integer values
INTEGER_COLUMNS = [
    "id",
    "admin1_id",
    "population",
    "country_id"
]
```

```python
def transform_data(df):

    print("\n[TRANSFORM] Cleaning location data...")

    # --------------------------------------------------------
    # Step 1: Select required columns
    # --------------------------------------------------------

    df = df.reindex(columns=COLUMNS[:-2])

    # --------------------------------------------------------
    # Step 2: Remove duplicate locations
    # --------------------------------------------------------

    df = df.drop_duplicates(subset=["id"])

    # --------------------------------------------------------
    # Step 3: Remove records without primary key
    # --------------------------------------------------------

    df = df.dropna(subset=["id"])

    # --------------------------------------------------------
    # Step 4: Convert numeric columns
    # --------------------------------------------------------

    for column in NUMERIC_COLUMNS:

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    # --------------------------------------------------------
    # Step 5: Validate essential columns
    # --------------------------------------------------------

    df = df.dropna(
        subset=[
            "name",
            "latitude",
            "longitude"
        ]
    )

    # --------------------------------------------------------
    # Step 6: Convert missing values into None
    # --------------------------------------------------------

    df = df.astype(object).where(
        pd.notna(df),
        None
    )

    # --------------------------------------------------------
    # Step 7: Add timestamps
    # --------------------------------------------------------

    current_timestamp = datetime.now(timezone.utc)

    df["created_at"] = current_timestamp
    df["updated_at"] = current_timestamp

    print(f"[TRANSFORM] Successfully cleaned {len(df)} records.")

    return df
```

Before loading the data, I applied several transformation steps:

1. **Column selection**: Kept only the fields required by the destination table.
2. **Duplicate removal**: Removed duplicate location records based on their unique ID.
3. **Primary key validation**: Removed records without an ID.
4. **Data type conversion**: Converted `latitude`, `longitude`, and `elevation` into numeric values.
5. **Essential field validation**: Removed records without a location `name`, `latitude`, or `longitude`.
6. **Missing value handling**: Converted missing values into Python **None** so they could be handled properly by PostgreSQL.
7. **Timestamp creation**: Added `created_at` and `updated_at` columns using UTC timestamps.

I used **Pandas** to handle these operations because it provides convenient tools for filtering, cleaning, and manipulating structured data.

The idea was simple: make sure the data was clean and had the expected structure before sending it to the database.

### Load — Storing Data in PostgreSQL

Once the transformation process was complete, the next step was storing the records in PostgreSQL.

```python
def create_table(conn):

    print("\n[LOAD] Creating database table if not exists...")

    create_table_query = """
        CREATE TABLE IF NOT EXISTS dim_location (

            id BIGINT PRIMARY KEY,

            name VARCHAR(255),
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            elevation DOUBLE PRECISION,

            feature_code VARCHAR(20),
            country_code VARCHAR(2),

            admin1_id BIGINT,
            timezone VARCHAR(100),

            population BIGINT,
            postcodes JSONB,

            country_id BIGINT,
            country VARCHAR(255),
            admin1 VARCHAR(255),

            created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP

        );
    """

    with conn.cursor() as cursor:
        cursor.execute(create_table_query)

    conn.commit()

    print("[LOAD] Table is ready.")
```

I created a table called `dim_location` using `CREATE TABLE IF NOT EXISTS`. This ensured that the table was created when it didn't exist, without unnecessarily recreating an existing table.

The table stores location information such as coordinates, country details, timezone, population, and timestamps.

```python
TABLE_NAME = "dim_location"
```

```python
def load_data(conn, df):

    print("\n[LOAD] Preparing records for PostgreSQL...")

    if df.empty:
        print("[LOAD] No records to insert.")
        return

    # --------------------------------------------------------
    # Step 1: Convert DataFrame into Python records
    # --------------------------------------------------------

    records = []

    for row in df[COLUMNS].to_dict(orient="records"):

        values = []

        for column in COLUMNS:

            value = row[column]

            # Handle missing values
            if column == "postcodes" and value is not None:
                value = Json(value)

            elif value is not None and column in INTEGER_COLUMNS:
                value = int(value)
    
            elif value is not None and column in NUMERIC_COLUMNS:
                value = float(value)

            values.append(value)

        records.append(tuple(values))

    # --------------------------------------------------------
    # Step 2: Generate INSERT / UPSERT query
    # --------------------------------------------------------

    insert_columns = ", ".join(COLUMNS)

    update_columns = [
        column
        for column in COLUMNS
        if column not in ["id", "created_at"]
    ]

    update_query = ", ".join(
        f"{column} = EXCLUDED.{column}"
        for column in update_columns
    )

    insert_query = f"""
        INSERT INTO {TABLE_NAME} ({insert_columns})

        VALUES %s

        ON CONFLICT (id)

        DO UPDATE SET
            {update_query};
    """

    # --------------------------------------------------------
    # Step 3: Execute bulk insert
    # --------------------------------------------------------

    with conn.cursor() as cursor:

        execute_values(
            cursor,
            insert_query,
            records,
            page_size=100
        )

    conn.commit()

    print(f"[LOAD] Successfully loaded {len(records)} records.")
```

One interesting part of this implementation was handling the `postcodes` field.

Since the API returns postal codes as an array, I used PostgreSQL's `JSONB` data type to preserve the structure instead of converting it into a plain text value.

For inserting records, I used `execute_values()` from `psycopg2.extras`. This allowed me to insert multiple records in a single operation rather than executing an individual `INSERT` statement for every row.

I also implemented an `UPSERT` mechanism using `ON CONFLICT (id) DO UPDATE`.

This means that:

- If a location ID doesn't exist in the table, a new record is inserted.
- If the location ID already exists, the existing record is updated.

This approach helps prevent duplicate records when the pipeline is executed multiple times.

## 3. Putting Everything Together

After implementing each stage, I combined the functions into a single `main()` function.

```python
# Database configuration
DB_CONFIG = {
    "host": "host.docker.internal",
    "port": 5433,
    "database": "open_meteo",
    "user": "airflow",
    "password": "airflow"
}
```

```python
def main():

    conn = None

    try:

        print("========== OPEN-METEO ETL STARTED ==========")

        # EXTRACT
        df = extract_data()

        # TRANSFORM
        df = transform_data(df)

        # Connect to PostgreSQL
        print("\n[DATABASE] Connecting to PostgreSQL...")

        conn = psycopg2.connect(**DB_CONFIG)

        print("[DATABASE] Connection successful.")

        # CREATE TABLE
        create_table(conn)

        # LOAD
        load_data(conn, df)

        print("\n========== ETL COMPLETED SUCCESSFULLY ==========")

    except Exception as error:

        print(f"\n[ERROR] ETL failed: {error}")

        raise

    finally:

        # Always close database connection
        if conn is not None:
            conn.close()

            print("[DATABASE] Connection closed.")
```
```python
if __name__ == "__main__":
    main()
```

The execution follows this sequence:

1. Extract location data from <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo</a>.
2. Transform and clean the returned records.
3. Establish a connection to PostgreSQL.
4. Create the destination table if it doesn't exist.
5. Load the processed records into the database.
6. Close the database connection after execution.

I also included basic exception handling to catch errors during execution and ensure the database connection is closed in the finally block.

Keeping the pipeline organized into separate functions makes it easier to maintain and improve individual stages without changing the entire script.

## 4. Execution Results

The pipeline was successfully executed, and the API returned 10 location records for the selected search keyword.

<div class="row mt-3">
    <div class="col-sm mt-3 mt-md-0">
        {% include figure.liquid path="assets/img/etl_pipeline/img_4.jpg" class="img-fluid rounded z-depth-1" zoomable=true %}
    </div>
    <div class="col-sm mt-3 mt-md-0">
        {% include figure.liquid path="assets/img/etl_pipeline/img_5.jpg" class="img-fluid rounded z-depth-1" zoomable=true %}
    </div>
</div>

The execution log confirmed that all three ETL stages completed successfully:

- **Extract**: 10 records fetched.
- **Transform**: 10 records cleaned.
- **Load**: 10 records inserted or updated in PostgreSQL.

The destination table was also created successfully, and the database connection was closed after execution.

This confirmed that the end-to-end pipeline was working as expected.

## 5. What I Learned

This project gave me a better understanding of how data moves from an external source into a relational database.

A few things I learned along the way:

- **Working with REST APIs**: Understanding how to retrieve JSON data and process API responses using Python.
- **Data Cleaning**: Handling missing values, duplicates, and data type conversions before loading records into a database.
- **Database Design**: Understanding how to define table structures and choose appropriate data types, including `JSONB`.
- **Efficient Data Loading**: Using bulk insert operations and `UPSERT` logic to handle repeated pipeline executions.
- **Error Handling**: Managing API errors, database connections, and exceptions during pipeline execution.

More importantly, I learned that building a data pipeline isn't only about moving data from one place to another. It's also about making sure the data is structured, consistent, and ready to be used.

## Explore the Source Code

The source code and implementation details are available as follows:

{::nomarkdown}
{% assign jupyter_path = "assets/jupyter/etl_open_meteo_geocoding.ipynb" | relative_url %}
{% capture notebook_exists %}{% file_exists assets/jupyter/etl_open_meteo_geocoding.ipynb %}{% endcapture %}
{% if notebook_exists == "true" %}
{% jupyter_notebook jupyter_path %}
{% else %}

<p>Sorry, the notebook you are looking for does not exist.</p>
{% endif %}
{:/nomarkdown}

Feel free to modify the variables and configurations such as `DB_CONFIG`, `TABLE_NAME`, `API_URL`, `API_PARAMS`, etc. to your liking. The goal of this project is to demonstrate an end-to-end ETL pipeline using Python, API endpoint and a database connection (in my case, I'm using Docker and PostgreSQL).

## Conclusion

This project was a hands-on exercise in building an end-to-end ETL pipeline with Python and PostgreSQL.

Although the implementation is relatively simple, it gave me a practical foundation for understanding data ingestion, transformation, and database loading.

There is still plenty of room for improvement. Some ideas I'd like to explore next include scheduling automated pipeline execution, implementing more comprehensive logging, and adding stronger data validation.

For now, this project is a small but meaningful step in my journey into Data Engineering.
