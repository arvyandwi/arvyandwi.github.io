---
layout: post
title: Building an ETL Pipeline with Python and Open-Meteo API
date: 2026-12-07 11:00:00 +0700
description: From extracting location data to storing clean and structured records in PostgreSQL
tags: [Data-Engineer, ETL, Python, API, Database, PostgreSQL]
categories: [Data-Engineer]
giscus_comments: true
toc:
  sidebar: left
---

From extracting location data to storing clean and structured records in PostgreSQL.

## Introduction

Working with data doesn't always start with a perfectly organized dataset. Sometimes, the data we need is scattered across external sources, returned in different formats, and requires a little work before it becomes useful.

That's exactly what I wanted to explore with this project.

I built a simple **ETL (Extract, Transform, Load)** pipeline using Python to retrieve geographical location data from the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo Geocoding API</a>, process the returned records, and store the results in a ***PostgreSQL*** database.

The goal wasn't just to make an API request and save its response. I wanted to understand how a basic data pipeline works in practice, from retrieving raw data to preparing it for database storage.

## 1. Understanding the Data Source

For this project, I used the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo Geocoding API</a>.

The API allows users to search for geographical locations using a location `name`. It returns information such as:

- Location ID and name
- Latitude and longitude
- Elevation
- Country and country code
- Timezone
- Population
- Administrative region
- Postal codes

For the initial implementation, I used `New York` as the search keyword.

The API returned 10 location records, each containing geographical information that could later be used for further analysis or other data-related applications.

The response came in JSON format, which made it straightforward to process using Python.

## 2. Designing the ETL Workflow

I divided the pipeline into three main stages: ***Extract***, ***Transform***, and ***Load***.

Each stage has its own responsibility, making the overall process easier to understand, maintain, and troubleshoot.

### Extract — Getting Data from the API

The first step was retrieving data from the <a href="https://open-meteo.com/en/docs/geocoding-api">Open-Meteo API</a>.

I used Python's requests library to send an **HTTP GET request**, passing the location `name` as an API parameter.

After receiving the response, I checked whether the request was successful using `raise_for_status()`. The JSON response was then converted into a Pandas DataFrame.

This allowed me to work with the API response in a tabular format instead of manually processing individual JSON objects.

### Transform — Cleaning and Preparing the Data

Raw API responses aren't always ready to be inserted directly into a database.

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

I created a table called `dim_location` using **`CREATE TABLE IF NOT EXISTS`**. This ensured that the table was created when it didn't exist, without unnecessarily recreating an existing table.

The table stores location information such as coordinates, country details, timezone, population, and timestamps.

One interesting part of this implementation was handling the `postcodes` field.

Since the API returns postal codes as an array, I used PostgreSQL's `JSONB` data type to preserve the structure instead of converting it into a plain text value.

For inserting records, I used `execute_values()` from `psycopg2.extras`. This allowed me to insert multiple records in a single operation rather than executing an individual **`INSERT`** statement for every row.

I also implemented an **`UPSERT`** mechanism using **`ON CONFLICT (id) DO UPDATE`**.

This means that:

- If a location ID doesn't exist in the table, a new record is inserted.
- If the location ID already exists, the existing record is updated.

This approach helps prevent duplicate records when the pipeline is executed multiple times.

## 3. Putting Everything Together

After implementing each stage, I combined the functions into a single `main()` function.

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

The execution log confirmed that all three ETL stages completed successfully:

- Extract: 10 records fetched.
- Transform: 10 records cleaned.
- Load: 10 records inserted or updated in PostgreSQL.

The destination table was also created successfully, and the database connection was closed after execution.

This confirmed that the end-to-end pipeline was working as expected.

## 5. What I Learned

This project gave me a better understanding of how data moves from an external source into a relational database.

A few things I learned along the way:

- **Working with REST APIs**: Understanding how to retrieve JSON data and process API responses using Python.
- **Data Cleaning**: Handling missing values, duplicates, and data type conversions before loading records into a database.
- **Database Design**: Understanding how to define table structures and choose appropriate data types, including `JSONB`.
- **Efficient Data Loading**: Using bulk insert operations and **`UPSERT`** logic to handle repeated pipeline executions.
- **Error Handling**: Managing API errors, database connections, and exceptions during pipeline execution.

More importantly, I learned that building a data pipeline isn't only about moving data from one place to another. It's also about making sure the data is structured, consistent, and ready to be used.
