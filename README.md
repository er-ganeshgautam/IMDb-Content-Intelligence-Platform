
# IMDb Content Intelligence Platform
### An End-to-End Databricks Lakehouse & Data Engineering Project

![Databricks](https://img.shields.io/badge/Platform-Databricks-orange)
![PySpark](https://img.shields.io/badge/Processing-PySpark-blue)
![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-4B8BBE)
![Lakeflow](https://img.shields.io/badge/Pipeline-Lakeflow%20Declarative%20Pipelines-purple)
![Python](https://img.shields.io/badge/Language-Python-yellow)
![SQL](https://img.shields.io/badge/Language-SQL-blue)

---

# 1. Project Overview

The IMDb Content Intelligence Platform is an end-to-end data engineering and analytics solution built using the Databricks Lakehouse architecture.

The platform integrates seven publicly available IMDb datasets and transforms them into structured, quality-controlled and governed analytical data products. It follows the Medallion Architecture (Bronze, Silver and Gold) and uses PySpark, Delta Lake, Auto Loader, Lakeflow Declarative Pipelines and Unity Catalog.

The primary objective is to establish a reliable analytical foundation that allows users to explore movie and television content, audience reception, talent relationships and global catalogue coverage through a centralized data platform.

Rather than querying independent source files, the platform consolidates related datasets into a consistent analytical model and exposes the resulting data through a Streamlit-based application.

### Key capabilities

- Automated ingestion of multiple IMDb source datasets.
- Incremental file ingestion using Databricks Auto Loader.
- Distributed transformations using PySpark.
- Data standardization and validation across the Silver layer.
- Invalid-record handling through a dedicated Quarantine layer.
- Dimensional modelling and analytical data marts in Gold.
- Centralized data governance using Unity Catalog.
- Pipeline orchestration and operational validation.
- Interactive data exploration through a Databricks application.

---

# 2. Business Problem

IMDb provides extensive information about movies, television series, episodes, ratings, cast, crew and alternative titles. However, these datasets are distributed across separate source files, each with different structures, relationships and data-quality characteristics.

For example, investigating a particular title may require combining title information, ratings, genres, principal credits, directors, writers and international title variations. Performing these operations directly against raw source files creates repetitive data preparation work and makes consistent analytical reporting difficult.

This project addresses that challenge by building a centralized lakehouse that integrates these datasets, applies standardized quality rules and organizes them into reusable analytical data products.

The final platform supports three primary business domains:

1. Content Performance
2. Talent & Collaboration
3. Global Catalog & Localization

**Important analytical distinction:** IMDb average ratings and vote counts are treated as audience-reception indicators. They are not measures of streaming viewership, revenue, profitability or commercial performance.

---

# 3. Technology Stack

| Technology | Role in the Platform |
|---|---|
| Python | External source ingestion and file-delivery automation |
| PySpark | Distributed data transformation and validation |
| Databricks | Lakehouse processing and analytics platform |
| Auto Loader | Incremental file ingestion |
| Delta Lake | Reliable storage and table management |
| Lakeflow Declarative Pipelines | Declarative pipeline transformations |
| Unity Catalog | Data governance, access management and lineage |
| Databricks Workflows | Job orchestration and scheduling |
| Databricks SQL Warehouse | SQL-based analytical consumption |
| Streamlit | Interactive frontend application |
| Git & GitHub | Version control and project documentation |

---

# 4. Source Data Architecture

The project integrates seven IMDb datasets.

All datasets are provided in tab-separated value (TSV) format.

| Source Dataset | Description | Analytical Purpose |
|---|---|---|
| title.basics | Core title attributes, including title type, primary title, release years, runtime and genres | Title catalogue and classification |
| title.ratings | Average ratings and number of votes | Audience-reception analysis |
| title.akas | Alternative title names, regions and language information | Global localization |
| title.crew | Director and writer identifiers associated with titles | Crew relationships |
| title.episode | Episode identifiers, parent series and season/episode numbers | Episodic content analysis |
| title.principals | Principal cast and crew credits | Talent and collaboration analysis |
| name.basics | Person identifiers, names, professions and available biographical attributes | Talent dimension |

### Source data characteristics

The source files contain several characteristics that require explicit data engineering treatment:

- `\N` placeholders representing missing values.
- Numeric fields initially represented as strings.
- Array-like attributes encoded as delimited strings.
- Multiple relationships between titles, people and credits.
- Missing or unresolved identifiers across datasets.
- Potentially invalid values in business attributes.
- Different dataset sizes and ingestion characteristics.

The transformation architecture handles these characteristics before publishing business-facing datasets.

---

# 5. High-Level Lakehouse Architecture

The project follows the Medallion Architecture.

```mermaid
flowchart TD
    A["IMDb Public TSV Datasets<br/>7 Source Files"]

    B["External Python Ingestion<br/>Daily Scheduled Delivery"]

    C["Unity Catalog Volume<br/>imdb_dev.landing.raw_files"]

    D["BRONZE LAYER<br/>Auto Loader + Delta Lake"]

    E["SILVER LAYER<br/>Standardization + Validation"]

    F["QUARANTINE LAYER<br/>Invalid Records + Reason Codes"]

    G["GOLD LAYER<br/>Dimensions + Facts + Bridges + Views"]

    H["UNITY CATALOG<br/>Governance + Permissions + Lineage"]

    I["Databricks SQL Warehouse"]

    J["Streamlit Databricks Application"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    E --> G
    F -. "Exceptions retained" .-> E
    G --> H
    H --> I
    I --> J
```

## 5.1 Landing Layer

The landing layer is responsible for receiving and retaining the original source files before they enter the transformation pipeline.

**Storage location:**

`imdb_dev.landing.raw_files`

The landing layer is implemented using a Unity Catalog Volume.

The external ingestion process uploads the seven expected source files to this location.

Responsibilities:

- Receive source files.
- Maintain a predictable file-delivery structure.
- Separate file delivery from downstream transformation.
- Verify that all expected files have arrived.
- Provide a consistent starting point for Auto Loader.

The landing layer does not perform business transformations.

## 5.2 Bronze Layer

The Bronze layer represents the raw ingestion layer of the lakehouse.

Databricks Auto Loader is used to discover and ingest source files incrementally into Delta streaming tables.

**Schema:**

`imdb_dev.bronze_lf`

The Bronze layer preserves source-level information while adding technical ingestion metadata.

Typical metadata attributes include:

- `_source_file`: Original source file path.
- `_load_date`: Date associated with ingestion.
- `_ingested_at`: Timestamp when the record was ingested.

### Bronze responsibilities

1. Detect newly delivered source files.
2. Read source TSV data using the configured schema.
3. Preserve source attributes.
4. Add ingestion metadata.
5. Persist the ingested data in Delta tables.
6. Provide a traceable foundation for Silver transformations.

The Bronze layer is designed to preserve source information rather than apply extensive business logic.

## 5.3 Silver Layer

The Silver layer transforms raw source records into standardized and quality-controlled datasets.

**Schema:**

`imdb_dev.silver_lf`

The Silver transformation logic is implemented using PySpark and Lakeflow Declarative Pipelines.

The objective is to make the source datasets consistent, structured and suitable for downstream analytical modelling.

### Silver transformation responsibilities

**A. Schema standardization**

- Standardize column naming conventions.
- Convert source fields into appropriate data types.
- Normalize source-specific null representations.
- Maintain consistent field definitions.

**B. Data type conversion**

Examples include:

- Release years to integer.
- Runtime values to appropriate numeric types.
- Ratings to decimal.
- Vote counts to integer or long.
- Season and episode numbers to numeric types.
- Delimited attributes to Spark arrays.

**C. Data validation**

Example validation rules:

| Attribute | Validation |
|---|---|
| `tconst` | Required title identifier |
| `nconst` | Required person identifier |
| `titleType` | Required title classification |
| `primaryTitle` | Required primary title |
| `isAdult` | Must contain a valid 0 or 1 value |
| `averageRating` | Must be between 0 and 10 |
| `numVotes` | Must be non-negative |
| Numeric attributes | Must be convertible to their expected data types |

**D. Null normalization**

IMDb uses `\N` to represent missing values in several source fields.

These placeholders are normalized into appropriate null representations before downstream processing.

**E. Relationship preparation**

Silver datasets retain the source identifiers required for relationships between titles, people, episodes and credits.

This allows Gold modelling to establish the required relationships without repeatedly parsing the original source files.

## 5.4 Quarantine Layer

The Quarantine layer provides a controlled mechanism for retaining records that fail defined Silver validation rules.

**Schema:**

`imdb_dev.quarantine_lf`

Instead of silently removing invalid records, the pipeline preserves them with a reason code.

Example:

| Record | Validation Failure | Quarantine Reason |
|---|---|---|
| Invalid title record | Missing title identifier | MISSING_TCONST |
| Invalid rating | Rating outside allowed range | INVALID_RATING |
| Invalid adult flag | Value outside 0/1 | INVALID_IS_ADULT |
| Invalid numeric field | Conversion failure | INVALID_NUMERIC_VALUE |

The actual reason codes should match the validation implementation in the pipeline.

### Why quarantine matters

- Maintains visibility into source-data problems.
- Prevents invalid records from contaminating curated data.
- Supports investigation and remediation.
- Makes data-quality reporting measurable.
- Preserves traceability between source and transformed records.

Referential-integrity exceptions, such as an unresolved person identifier in a credit record, can be measured separately where appropriate. Not every unmatched relationship automatically indicates an invalid source record.

## 5.5 Gold Layer

The Gold layer represents the business-facing analytical layer.

**Schema:**

`imdb_dev.gold_lf`

Gold transforms the standardized Silver datasets into reusable analytical models.

The layer follows dimensional modelling principles and contains:

- Dimensions
- Fact tables
- Bridge tables
- Analytical views

The Gold layer is designed around the three business domains defined earlier.

---

# 6. Gold Data Modelling

The Gold model is organized into dimensions, facts and bridges.

## 6.1 Dimension Tables

| Dimension | Description |
|---|---|
| `dim_title` | Central descriptive information about movies, television series, episodes and other title types |
| `dim_name` | Person information, including names and available professional attributes |
| `dim_genre` | Standardized genre reference information |
| `dim_region` | Region reference information derived from alternative-title records |
| `dim_language` | Language reference information derived from alternative-title records |

Dimensions provide descriptive context for analytical queries.

## 6.2 Fact Tables

| Fact Table | Grain | Description |
|---|---|---|
| `fact_title_ratings` | One title per source snapshot date | Stores average rating and vote count |
| `fact_episode` | One episode record | Stores episode-to-series relationships and episode attributes |
| `fact_title_credits` | One title-person principal credit | Stores the relationship between a title and credited people |

The fact-table grain is important because it defines what one row represents.

For example, `fact_title_ratings` uses a title and snapshot date as its business grain. This allows historical snapshots to be represented if multiple source snapshots are retained.

## 6.3 Bridge Tables

| Bridge Table | Grain | Description |
|---|---|---|
| `bridge_title_genres` | One title-genre association | Resolves the many-to-many relationship between titles and genres |
| `bridge_title_akas` | One alternative-title source record | Represents localized and alternative title records |
| `bridge_title_crew` | One title-person-role association | Connects titles with directors, writers and other crew relationships |

Bridge tables allow multi-valued relationships to be represented without duplicating descriptive dimension records.

## 6.4 Analytical Views

| View | Business Purpose |
|---|---|
| `vw_title_performance` | Combines title attributes with audience-reception indicators |
| `vw_top_rated_titles` | Supports discovery of highly rated titles |
| `vw_genre_performance` | Enables genre-level catalogue and rating analysis |
| `vw_title_type_performance` | Compares different title classifications |
| `vw_catalog_overview` | Provides high-level catalogue indicators |
| `vw_localization_coverage` | Analyzes region and language coverage |
| `vw_talent_insights` | Supports people and credit analysis |
| `vw_title_intelligence` | Provides consolidated title-level analytical information |
| `vw_platform_overview` | Supplies application homepage indicators |

---

# 7. Data Mart Design

The Gold layer is organized around three analytical data marts.

## 7.1 Content Performance Data Mart

**Business objective:**

Understand the composition of the content catalogue and explore how titles are received by IMDb users.

Key analytical questions:

- Which title types have the highest catalogue representation?
- Which genres have the largest number of titles?
- Which titles have high average ratings?
- How does vote volume vary across title types?
- How do ratings differ across genres?

Primary data products:

- `dim_title`
- `dim_genre`
- `fact_title_ratings`
- `bridge_title_genres`
- `vw_title_performance`
- `vw_top_rated_titles`
- `vw_genre_performance`

## 7.2 Talent & Collaboration Data Mart

**Business objective:**

Explore relationships between people, titles, principal credits and crew contributions.

Key analytical questions:

- Which people have the largest number of recorded credits?
- Which directors are associated with multiple titles?
- Which writers are connected to different title types?
- How are principal cast and crew members distributed?
- Which people have diverse professional credits?

Primary data products:

- `dim_name`
- `dim_title`
- `fact_title_credits`
- `bridge_title_crew`
- `vw_talent_insights`

## 7.3 Global Catalog & Localization Data Mart

**Business objective:**

Understand how titles are represented across regions and languages through alternative-title records.

Key analytical questions:

- How many alternative title records are available?
- Which regions have the largest number of localized records?
- Which languages are represented in the catalogue?
- How does localization coverage vary across title types?
- How are episodes distributed across parent series?

Primary data products:

- `dim_region`
- `dim_language`
- `bridge_title_akas`
- `fact_episode`
- `vw_catalog_overview`
- `vw_localization_coverage`

---

# 8. Data Quality Framework

Data quality is implemented as part of the transformation architecture rather than as a separate manual activity.

## 8.1 Silver Quality Checks

The Silver layer applies validation rules to prevent malformed records from entering the curated data model.

Examples:

- Required identifiers must be populated.
- Required title attributes must be available.
- Numeric fields must be convertible.
- Ratings must fall within the allowed range.
- Vote counts must not be negative.
- Adult indicators must follow the expected domain.
- Array attributes must be normalized.

Invalid records are routed to Quarantine with reason codes.

## 8.2 Bronze-to-Silver Reconciliation

A key reconciliation check is:

```text
Bronze Input Records
        =
Silver Valid Records
        +
Quarantined Records
```

The comparison must use the same source delivery, file scope or load-date scope.

This helps verify that records have not been silently lost during transformation.

## 8.3 Gold Quality Checks

Gold-level checks include:

- Duplicate business-grain detection.
- Null checks on required business keys.
- Referential-integrity checks.
- Fact and bridge relationship validation.
- Source-to-Gold reconciliation.
- Expected data population checks.

Example SQL:

```sql
SELECT
    tconst,
    snapshot_date,
    COUNT(*) AS record_count
FROM imdb_dev.gold_lf.fact_title_ratings
GROUP BY
    tconst,
    snapshot_date
HAVING COUNT(*) > 1;
```

This query identifies duplicate records at the expected rating-fact grain.

---

# 9. Unity Catalog Governance

Unity Catalog provides centralized governance for the lakehouse.

### Catalog structure

```text
imdb_dev
│
├── landing
│   └── raw_files (Volume)
│
├── bronze_lf
│
├── silver_lf
│
├── quarantine_lf
│
└── gold_lf
    ├── Dimensions
    ├── Facts
    ├── Bridges
    └── Analytical Views
```

### Governance objectives

- Centralized organization of data assets.
- Controlled access to schemas and tables.
- Data discovery and lineage.
- Separation of raw, intermediate and curated data.
- Least-privilege access for application consumers.

### Example Gold access privileges

```sql
GRANT USE CATALOG
ON CATALOG imdb_dev
TO `<APPLICATION_PRINCIPAL>`;

GRANT USE SCHEMA
ON SCHEMA imdb_dev.gold_lf
TO `<APPLICATION_PRINCIPAL>`;

GRANT SELECT
ON SCHEMA imdb_dev.gold_lf
TO `<APPLICATION_PRINCIPAL>`;
```

These statements are examples and should be applied only after verifying the actual application service principal or group identity.

The intended application access model is read-only access to approved Gold objects.

---

# 10. Ingestion and Pipeline Orchestration

The ingestion architecture accounts for source files that may arrive at different times.

The external Python process is scheduled daily because of the current Databricks Free Edition setup and its orchestration limitations.

The downstream pipeline should only run after the complete delivery has been verified.

## 10.1 Delivery Readiness

The external ingestion process performs the following operations:

1. Identify the seven expected source files.
2. Upload each source file to the Unity Catalog landing volume.
3. Verify that all expected files have uploaded successfully.
4. Perform basic file-delivery checks.
5. Create a `_SUCCESS` marker after the complete delivery is ready.

The `_SUCCESS` marker represents the completion of the delivery contract.

## 10.2 Workflow Execution

```mermaid
flowchart TD
    A["Daily Python Ingestion"] --> B["Upload IMDb Source Files"]
    B --> C{"All Seven Files Ready?"}

    C -- No --> D["Stop / Report Incomplete Delivery"]

    C -- Yes --> E["Create _SUCCESS Marker"]

    E --> F["Trigger or Schedule Pipeline Update"]

    F --> G["Bronze Auto Loader"]

    G --> H["Silver Transformations"]

    H --> I["Quarantine Invalid Records"]

    H --> J["Gold Modelling"]

    J --> K["Post-Run SQL Validation"]

    K --> L{"Quality Checks Passed?"}

    L -- Yes --> M["Success Notification"]

    L -- No --> N["Failure Notification"]
```

## 10.3 Workflow Task Sequence

| Order | Task | Purpose |
|---|---|---|
| 1 | External Python ingestion | Upload all seven source datasets |
| 2 | Delivery readiness check | Confirm complete delivery and `_SUCCESS` marker |
| 3 | Lakeflow pipeline update | Execute Bronze, Silver, Quarantine and Gold |
| 4 | SQL validation | Execute reconciliation and quality checks |
| 5 | Notification | Report successful or failed execution |

### Trigger strategy

The desired downstream trigger is based on complete file delivery, not the arrival of an individual file.

Where native file-arrival triggering is supported and configured, the ready marker can initiate the downstream process.

If this is unavailable in the current Free Edition environment, a scheduled Databricks Workflows task can poll for `_SUCCESS` and launch the pipeline once the marker exists.

The daily Python ingestion schedule and the downstream pipeline trigger are separate responsibilities.

---

# 11. Application Architecture

The Streamlit frontend provides a business-facing interface over the curated Gold layer.

The application is designed to make the analytical data products accessible without requiring users to query the underlying source datasets directly.

## 11.1 Homepage

The homepage provides an overview of the available IMDb catalogue and analytical indicators.

Potential indicators include:

- Total titles.
- Total people.
- Genre coverage.
- Rating coverage.
- Available localized title records.

Primary data source:

`vw_platform_overview`

## 11.2 Content Explorer

Provides title-level exploration and audience-reception analysis.

Features include:

- Title search.
- Title-type filtering.
- Genre exploration.
- Rating and vote analysis.
- Top-rated title discovery.

Primary data sources:

- `vw_title_intelligence`
- `vw_top_rated_titles`
- `vw_genre_performance`

## 11.3 Talent Explorer

Provides people and credit exploration.

Features include:

- Person-level exploration.
- Principal credit analysis.
- Director and writer relationships.
- Title association discovery.

Primary data sources:

- `vw_talent_insights`
- `fact_title_credits`
- `bridge_title_crew`

## 11.4 Global Catalog

Provides localization and episodic catalogue exploration.

Features include:

- Region-level catalogue coverage.
- Language distribution.
- Alternative-title exploration.
- Episode and parent-series relationships.

Primary data sources:

- `vw_catalog_overview`
- `vw_localization_coverage`
- `bridge_title_akas`
- `fact_episode`

---

# 12. Repository Structure

The GitHub repository is organized according to engineering responsibilities and the lakehouse architecture.

```text
imdb-content-intelligence/
│
├── README.md
├── .gitignore
├── LICENSE
│
├── ingestion/
│   ├── src/
│   │   ├── imdb_ingestion.py
│   │   └── delivery_validation.py
│   ├── config/
│   │   └── source_files.yaml
│   └── notebooks/
│
├── lakehouse/
│   ├── transformations/
│   │   ├── 01_bronze/
│   │   │   └── bronze_ingestion.py
│   │   │
│   │   ├── 02_silver/
│   │   │   └── silver_processing.py
│   │   │
│   │   ├── 03_quarantine/
│   │   │   └── quarantine_rules.py
│   │   │
│   │   └── 04_gold/
│   │       └── gold_modeling.py
│   │
│   ├── notebooks/
│   │   ├── setup/
│   │   ├── ingestion/
│   │   ├── silver/
│   │   └── gold/
│   │
│   └── config/
│       └── pipeline_config.yaml
│
├── application/
│   ├── app.py
│   ├── pages/
│   ├── components/
│   ├── queries/
│   └── assets/
│
├── sql/
│   ├── grants/
│   └── validation/
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── data_quality/
│
├── docs/
│   ├── architecture/
│   ├── data_model/
│   └── screenshots/
│
└── deployment/
    ├── databricks.yml
    └── README.md
```

This is the recommended repository organization. Retain the actual notebook and Python filenames where they are already referenced by the Databricks pipeline. Optional folders can be introduced incrementally.

---

# 13. Development and Execution

The project is developed using Databricks notebooks and Lakeflow Declarative Pipelines.

### Development sequence

1. Configure the Unity Catalog catalog and landing volume.
2. Upload the seven IMDb source files.
3. Execute the ingestion process and verify file readiness.
4. Run the Bronze ingestion pipeline.
5. Execute Silver standardization and validation.
6. Review quarantine records and validation reasons.
7. Build and validate Gold dimensions, facts, bridges and analytical views.
8. Execute SQL reconciliation and data-quality checks.
9. Verify Unity Catalog access permissions.
10. Connect the Streamlit application to the approved Gold data products.

### Pipeline development conventions

The Lakeflow pipeline uses the modern PySpark pipelines API:

```python
from pyspark import pipelines as dp
```

Pipeline definitions should use the appropriate Lakeflow decorators, such as streaming tables and materialized views, based on the transformation requirements.

The project keeps declarative pipeline definitions separate from exploratory notebooks wherever practical.

---

# 14. Screenshots and Project Evidence

The following evidence can be added to the repository to demonstrate the implementation.

### 14.1 Lakehouse Pipeline

Add screenshots showing:

- Pipeline graph.
- Bronze tables.
- Silver transformations.
- Quarantine outputs.
- Gold data products.

Suggested location:

`docs/screenshots/pipeline/`

### 14.2 Unity Catalog

Add screenshots showing:

- `imdb_dev` catalog.
- Landing volume.
- Bronze and Silver schemas.
- Quarantine schema.
- Gold schema.
- Gold tables and permissions, where verified.

Suggested location:

`docs/screenshots/catalog/`

### 14.3 Frontend Application

Add screenshots showing:

- Application homepage.
- Content Explorer.
- Talent Explorer.
- Global Catalog.
- Application navigation.

Suggested location:

`docs/screenshots/application/`

### Frontend navigation walkthrough

[Add Google Drive link here]

### Application URL

[Add Databricks application URL here]

---

# 15. Future Improvements

Potential engineering enhancements include:

- Implement automated unit and integration testing.
- Introduce reusable data-quality validation functions.
- Improve delivery-level audit logging and ingestion manifests.
- Implement robust handling for late-arriving and re-delivered files.
- Add pipeline failure notifications and operational monitoring.
- Improve Spark performance through execution-plan analysis and workload tuning.
- Introduce deployment automation using Databricks Declarative Automation Bundles.
- Expand the analytical data marts and application functionality.
- Implement more advanced incremental processing patterns where appropriate.

---

# 16. Learning Objectives

This project also serves as a practical foundation for developing broader data engineering capabilities.

### Spark Engineering

- DataFrame transformations and actions.
- Joins and aggregations.
- Window functions.
- Partitioning and shuffle optimization.
- Execution-plan analysis.

### Databricks Engineering

- Delta Lake.
- Auto Loader.
- Lakeflow Declarative Pipelines.
- Unity Catalog.
- Databricks Workflows.
- SQL Warehouses.
- Databricks Apps.

### Core Data Engineering

- Idempotent ingestion.
- Change Data Capture (CDC).
- Slowly Changing Dimensions (SCD Type 1 and Type 2).
- Dimensional modelling.
- Data contracts.
- Data quality automation.
- Observability and monitoring.
- Performance optimization.

### Certification Path

**Databricks Certified Data Engineer Associate**

This certification aligns with the project's core engineering areas, including data ingestion, Spark transformations, Delta Lake, orchestration and governance.

I am also interested in joining the **Databricks AI Data Engineer Bootcamp**, particularly the opportunity to learn alongside a cohort that includes AI Data Experts and strengthen my understanding of the data engineering foundations behind AI workloads.

---

# 17. Project Information

| Attribute | Details |
|---|---|
| Project | IMDb Content Intelligence Platform |
| Platform | Databricks Lakehouse |
| Processing | PySpark |
| Storage | Delta Lake |
| Pipeline framework | Lakeflow Declarative Pipelines |
| Governance | Unity Catalog |
| Orchestration | Databricks Workflows |
| Application | Streamlit |
| Languages | Python, PySpark, SQL |
| Version control | GitHub |

---

# 18. Disclaimer and Attribution

This is an independent data engineering and analytics project using IMDb public datasets.

The project is not affiliated with, endorsed by or officially associated with IMDb.

IMDb ratings and vote counts are used as audience-reception indicators and should not be interpreted as commercial performance, streaming viewership or revenue.

Review IMDb's current dataset terms and attribution requirements before redistributing source data.

---

**Built as a practical demonstration of modern data engineering using the Databricks Lakehouse architecture.**
