# Large-Scale GitHub Event Warehouse

An end-to-end data engineering platform built with **Snowflake, SQL, and GitHub Actions** to process and analyze large-scale GitHub activity data.

The project implements a Medallion Architecture entirely within Snowflake, using Streams, Tasks, Stored Procedures, and incremental processing to transform semi-structured GitHub events into an analytics-ready dimensional warehouse.

GitHub Actions manages CI/CD and environment promotion, with a manually triggered workflow that accepts a processing date.

## Project Overview

GitHub generates millions of public activity events daily, including commits, pull requests, issues, repository forks, and stars.

This project uses publicly available [GH Archive](https://www.gharchive.org/) data to build a scalable analytics platform capable of supporting high-volume event processing.

The initial dataset contained approximately **3.9 million events for a single day**, with the architecture designed to support continued historical ingestion and growth toward billion-row scale.

### Key Objectives

- Process large volumes of semi-structured JSON data.
- Implement a Snowflake-native Medallion Architecture.
- Support incremental, idempotent data processing.
- Track historical changes using Slowly Changing Dimensions (SCD).
- Orchestrate transformations using Snowflake Streams and Tasks.
- Build dimensional models for analytical workloads.
- Support automated environment deployment through GitHub Actions.
- Provide date-driven workflow execution.
- Explore query performance and scalability in Snowflake.

---

## Technology Stack

| Technology | Purpose |
|------------|---------|
| Snowflake | Data storage, processing, and analytical warehouse |
| SQL | Data transformations and dimensional modeling |
| Snowflake Stages | Landing compressed JSON source files |
| Snowflake Streams | Change Data Capture (CDC) |
| Snowflake Tasks | Native workflow orchestration |
| Snowflake Stored Procedures | Multi-step transformation logic |
| GitHub Actions | CI/CD, environment promotion, and workflow execution |
| GH Archive | Public GitHub activity dataset |

The entire transformation and analytical processing layer is implemented directly in Snowflake without dbt or an external transformation framework.

---

## Data Source

**Source:** [GH Archive](https://www.gharchive.org/)

GH Archive provides publicly available GitHub activity events organized into hourly compressed JSON files.

Source files follow the naming convention:

`YYYY-MM-DD-H.json.gz`

Each file contains GitHub events recorded during the corresponding hour.

### Supported Event Types

The dataset includes events such as:

- PushEvent
- PullRequestEvent
- PullRequestReviewEvent
- IssuesEvent
- IssueCommentEvent
- ForkEvent
- WatchEvent
- CreateEvent
- DeleteEvent
- ReleaseEvent

Each event includes common attributes such as:

- Event ID
- Event type
- Event timestamp
- Actor information
- Repository information
- Organization information
- Event-specific payload

Because payload structures vary between event types, the platform uses Snowflake's VARIANT data type to preserve semi-structured attributes.

---

## Architecture

The platform follows a three-layer Medallion Architecture.

```text
          GH ARCHIVE
              |
              v
       Compressed JSON
              |
              v
     Snowflake Internal Stage
              |
              v
          COPY INTO
              |
              v
    +---------------------+
    |       BRONZE        |
    |    Raw JSON Data    |
    +---------------------+
              |
              v
       Snowflake Stream
              |
              v
        Snowflake Task
              |
              v
    +---------------------+
    |       SILVER        |
    | Standardized Events |
    +---------------------+
              |
              v
     Tasks + Stored Procedures
              |
              v
    +---------------------+
    |        GOLD         |
    | Dimensions & Facts  |
    +---------------------+
              |
              v
        Analytics Marts
```

### Deployment Architecture

```text
       GitHub Repository
               |
               v
         GitHub Actions
               |
               v
        CI/CD Deployment
               |
       +-------+-------+
       |       |       |
       v       v       v
      DEV     TEST    PROD
               |
               v
       Snowflake Objects
               |
               v
       Snowflake Execution
```

GitHub Actions manages deployment and environment promotion, while Snowflake handles data transformation and downstream orchestration.

This separation allows the processing logic to operate independently of the deployment mechanism.

---

## Bronze Layer

The Bronze layer preserves the original source events without applying business transformations.

### Table

`BRONZE.GITHUB_EVENTS_RAW`

Main columns:

| Column | Description |
|--------|-------------|
| RAW_EVENT | Complete source event stored as VARIANT |
| FILE_NAME | Source file identifier |
| LOAD_TIMESTAMP | Timestamp of ingestion into Snowflake |

### Design Decisions

**Raw data preservation**

Storing events as VARIANT allows the platform to retain nested JSON structures without requiring a predefined schema for every event type.

**Source lineage**

The filename is retained to identify the originating source file and support ingestion troubleshooting.

**Idempotent ingestion**

Snowflake COPY INTO load tracking helps prevent previously processed files from being loaded repeatedly.

Original event identifiers are also preserved to support downstream deduplication.

**Compressed file support**

GH Archive files are ingested from compressed JSON without requiring conversion to CSV or Parquet.

---

## Silver Layer

The Silver layer converts semi-structured source events into a standardized relational structure.

### Table

`SILVER.GITHUB_EVENTS`

The table maintains a canonical event grain:

**One row represents one GitHub event.**

### Attributes

Common event attributes:

- EVENT_ID
- EVENT_TYPE
- CREATED_AT
- IS_PUBLIC

Actor attributes:

- ACTOR_ID
- ACTOR_LOGIN
- ACTOR_DISPLAY_LOGIN

Repository and organization attributes:

- REPO_ID
- REPO_NAME
- ORG_ID
- ORG_LOGIN

Event-specific attributes:

- PUSH_ID
- PUSH_SIZE
- DISTINCT_SIZE
- COMMIT_COUNT
- ISSUE_ID
- ISSUE_NUMBER
- ISSUE_STATE
- PR_ID
- PR_NUMBER
- PR_STATE
- PR_MERGED

The original event payload is retained as:

`RAW_PAYLOAD VARIANT`

### Design Decisions

**Canonical event model**

Events are standardized into a single Silver table rather than creating separate ingestion pipelines for each GitHub event type.

**Flexible schema**

Frequently used attributes are extracted into typed columns, while the original payload remains available for future analytical requirements.

**Incremental processing**

A Snowflake Stream captures newly inserted Bronze records.

A scheduled Task processes the changes using MERGE logic.

**Idempotency**

EVENT_ID serves as the business key, preventing duplicate events from being inserted into Silver during reprocessing.

---

## Gold Layer

The Gold layer implements dimensional modeling to support analytical queries and reporting.

### Dimensions

| Dimension | Strategy | Purpose |
|-----------|----------|---------|
| DIM_USERS_CURRENT | SCD Type 1 | Current user attributes |
| DIM_USERS_HISTORICAL | SCD Type 2 | Historical user attribute changes |
| DIM_REPO_CURRENT | SCD Type 1 | Current repository information |
| DIM_EVENT_TYPES | Static / Incremental | Standardized event classifications |
| DIM_DATE | Static | Calendar attributes for time-based analysis |

### Slowly Changing Dimensions

#### SCD Type 1

Current-state dimensions use MERGE operations to maintain the latest available attributes.

Changes overwrite previous values without creating historical versions.

This approach is suitable for attributes where the latest representation is sufficient.

#### SCD Type 2

`DIM_USERS_HISTORICAL` preserves observed changes to GitHub user attributes.

The historical dimension includes:

- SCD_ID
- USER_ID
- USER_LOGIN
- USER_DISPLAY_LOGIN
- START_DATE
- END_DATE
- IS_CURRENT
- CREATED_AT
- UPDATED_AT

The implementation uses:

1. A temporary table to identify changed users.
2. MERGE logic to expire existing versions.
3. MERGE logic to insert new users.
4. INSERT logic to create replacement versions.
5. Temporary table cleanup.

Effective dating uses event timestamps to represent when user attributes were observed.

Historical records can subsequently be joined to facts using temporal joins.

**Important:** The historical dimension represents changes observable in GH Archive events, rather than a complete audit log of every GitHub account modification.

---

## Fact Table

### FACT_GITHUB_EVENTS

The central fact table maintains the grain:

**One row per unique GitHub event.**

Main attributes:

| Column | Purpose |
|--------|---------|
| EVENT_ID | Unique event identifier |
| DATE_KEY | Date dimension reference |
| USER_SCD_ID | Historical user dimension reference |
| REPO_ID | Repository dimension reference |
| EVENT_TYPE_KEY | Event type dimension reference |
| CREATED_AT | Original event timestamp |
| PUSH_SIZE | Push event metric |
| DISTINCT_SIZE | Distinct push size |
| COMMIT_COUNT | Number of commits represented in the event |
| ISSUE_ID | Issue identifier |
| PR_ID | Pull request identifier |
| IS_PUBLIC | Public event indicator |

### Historical Dimension Integration

The fact table uses a temporal join to identify the user dimension version applicable at the event timestamp.

```sql
JOIN GOLD.DIM_USERS_HISTORICAL h
    ON s.ACTOR_ID = h.USER_ID
   AND s.CREATED_AT >= h.START_DATE
   AND s.CREATED_AT < h.END_DATE
```

This enables historical analysis using the user attributes observed during the corresponding period.

### Fact Loading Strategy

Facts are maintained incrementally using MERGE operations matched on EVENT_ID.

Existing events are not unnecessarily updated, preserving the immutable-event design.

---

## Analytics Marts

The dimensional warehouse supports subject-specific analytical marts.

### Repository Activity

Analyzes:

- Repository event volume
- Push activity
- Pull request activity
- Issue activity
- Commit activity
- Unique contributors

### Contributor Activity

Analyzes:

- User contribution frequency
- Repository participation
- Push and commit activity
- Contributor engagement over time

### Pull Request Activity

Analyzes:

- Pull requests opened
- Pull requests closed
- Pull requests merged
- Merge rates
- Repository-level pull request trends

### Repository Popularity

Analyzes:

- Watch events
- Fork events
- Repository popularity trends
- Popularity changes over time

### Event Trends

Analyzes:

- Daily and monthly event volume
- Activity by event type
- Historical event trends
- Community activity patterns

These marts provide business-oriented analytical outputs without requiring consumers to repeatedly process the underlying event-level data.

---

## Incremental Processing and Orchestration

Snowflake Streams and Tasks automate downstream processing.

### Streams

Streams capture changes to source tables and expose new records for incremental transformation.

This avoids repeatedly scanning the entire Bronze dataset.

### Tasks

Tasks execute transformation logic according to schedules or upstream task dependencies.

### Stored Procedures

Stored Procedures encapsulate multi-step Gold transformations, including:

- Dimension maintenance
- Historical version management
- Fact loading
- Temporary table operations

### Task Dependencies

Snowflake task dependencies establish execution order between the transformation stages.

Silver processing completes before dependent Gold transformations execute.

Fact loading follows the required dimension processing steps so that dimensional references can be resolved.

---

## Data Quality and Idempotency

The platform incorporates multiple mechanisms to support reliable execution.

### Ingestion Idempotency

Snowflake COPY INTO tracks loaded files to reduce accidental duplicate ingestion.

### Business-Key Idempotency

EVENT_ID is used to identify unique GitHub events.

MERGE operations prevent the repeated insertion of existing events.

### Dimension Maintenance

Natural business keys are used to identify users and repositories.

SCD Type 1 dimensions update existing attributes.

SCD Type 2 dimensions maintain historical attribute versions.

### Data Validation

Important quality checks include:

- Duplicate event identifiers
- Null business keys
- Duplicate current dimension records
- Overlapping SCD2 validity periods
- Missing dimension references
- Bronze-to-Silver record reconciliation
- Fact-table row count reconciliation

These checks help identify processing inconsistencies as data volumes increase.

---

## Monitoring and Observability

Snowflake provides native metadata for monitoring pipeline execution.

### Task Monitoring

Task history can be queried to inspect:

- Execution status
- Scheduled execution times
- Completion times
- Error messages
- Associated query identifiers

### Stream Monitoring

Stream status can be inspected using:

```sql
SELECT SYSTEM$STREAM_HAS_DATA(
    'DEV1.BRONZE.GITHUB_EVENTS_RAW_STREAM'
);
```

### Query Performance

Snowflake Query History and Query Profile can be used to investigate:

- Warehouse execution time
- Data scanned
- Micro-partition pruning
- Join performance
- Query bottlenecks
- Compute consumption

These capabilities support performance investigations as the dataset grows.

---

## CI/CD and Environment Management

GitHub Actions is responsible for deployment and environment promotion.

The project separates deployment responsibilities from runtime data processing.

### Environment Strategy

| Environment | Purpose |
|-------------|---------|
| DEV | Development and experimentation |
| TEST | Validation before production deployment |
| PROD | Production execution |

### Deployment Responsibilities

GitHub Actions supports:

- Deploying SQL definitions
- Creating Snowflake objects
- Deploying stored procedures
- Deploying Streams and Tasks
- Promoting changes between environments
- Executing deployment workflows

### Manual Date-Driven Execution

A manually triggered GitHub Actions workflow accepts a date as input.

The provided date identifies the GH Archive data period to process.

This enables controlled execution of historical batches without requiring changes to the transformation logic.

Example input:

```text
Processing Date: 2025-01-01
```

The workflow supports an explicitly selected processing date, making it suitable for historical batch execution and controlled data loading.

---

## Scalability Considerations

The platform is designed with large-scale processing requirements in mind.

### Micro-Partitioning

Snowflake automatically organizes table data into micro-partitions.

Query performance can benefit from effective partition pruning when frequently queried columns align with the physical data organization.

### Clustering

Clustering can be introduced when query profiles demonstrate insufficient partition pruning.

Typical optimization candidates include:

- Event timestamps
- Repository identifiers
- Frequently filtered analytical attributes

Clustering should be evaluated against its ongoing maintenance cost rather than enabled indiscriminately.

### Incremental Transformations

Streams and MERGE operations reduce unnecessary historical reprocessing.

### Compute Management

Snowflake warehouse sizing, auto-suspend, and task scheduling help control compute consumption.

### Large-Scale Design

The platform is intended to scale beyond the initial 3.9 million-event batch through continued ingestion of historical GH Archive files.

Performance should be evaluated through query benchmarks, execution metrics, and measured warehouse consumption as data volume increases.

---

## Key Engineering Decisions

| Decision | Rationale |
|----------|-----------|
| Snowflake-only transformation architecture | Focus on native Snowflake engineering capabilities |
| Internal Stage | Simplify landing infrastructure while retaining bulk ingestion |
| VARIANT Bronze storage | Preserve complete semi-structured source events |
| Canonical Silver event table | Standardize heterogeneous GitHub event types |
| Preserve RAW_PAYLOAD | Support future schema and analytical requirements |
| Streams + Tasks | Implement incremental Snowflake-native orchestration |
| MERGE-based processing | Support repeatable, idempotent execution |
| SCD Type 2 user dimension | Preserve observed historical attribute changes |
| Temporal fact joins | Associate events with applicable historical user versions |
| Date dimension + event timestamp | Support calendar analytics without losing time precision |
| GitHub Actions CI/CD | Separate environment deployment from Snowflake execution |
| Manual date-driven workflow | Support controlled historical batch processing |

---

## Future Enhancements

Potential improvements include:

- Automated source file landing
- Snowpipe-based ingestion
- Additional historical data ingestion
- Automated data quality alerting
- Enhanced pipeline audit logging
- Query performance benchmarking
- Clustering optimization experiments
- Expanded analytics marts
- Additional production monitoring

---

## Project Highlights

This project demonstrates practical experience with:

- Large-scale semi-structured data ingestion
- Snowflake Medallion Architecture
- Incremental ELT processing
- Change Data Capture
- Snowflake-native task orchestration
- SQL Stored Procedures
- Slowly Changing Dimensions
- Temporal joins
- Dimensional data modeling
- Idempotent pipeline design
- Multi-environment CI/CD
- Performance and cost-conscious architecture

The primary engineering objective was not simply to ingest a large dataset, but to design a maintainable Snowflake-native platform that can process historical event data reliably while supporting analytical workloads at scale.

---

## Data Attribution

Data Source: [GH Archive](https://www.gharchive.org/)

GitHub activity data is collected and made publicly available through the GH Archive project.

This repository is an independent educational and portfolio project and is not affiliated with GitHub or GH Archive.
