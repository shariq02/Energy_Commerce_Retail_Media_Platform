# ECRMAP — Ecosystem-Centric Real-World Multi-Domain Analytics Platform

A multi-ecosystem data and analytics platform built on Databricks. ECRMAP acquires heterogeneous real-world data across independent ecosystems, preserves source meaning and provenance at every stage, and builds governed analytical data products that support BI, ML, and the platform's own GenAI capabilities as downstream consumers.

**GenAI is a first-class part of ECRMAP from the beginning.** It applies across the whole project — development, engineering, analysis, documentation, research, reasoning and other project work. ECRMAP also builds its own GenAI capabilities on top of the data products: a knowledge base, MCP tool servers, a question graph, and their evaluation.

## Ecosystems

Five peer ecosystems, each with its own sources, models and findings:

- **Energy** — electricity market, generation units, grid operations and weather.
- **Commerce** — retail sessions, customers and randomised e-mail experiments (retail only).
- **Genomics** — variants, genes, disease evidence and clinical trials.
- **Logistics** — marketplace orders, rail traffic and parcel pickup tasks.
- **Literature** — scientific works and their citations.

Shared reference data (places, calendars, weather) is conformed once and used by every ecosystem.

## Pipeline

Every ecosystem follows the same layers:

1. **Bronze** — source files as Parquet in a Unity Catalog volume, loaded by one loader.
2. **Silver** — typed, validated and semantically named tables, one design for all ecosystems.
3. **Gold** — wide tables for each ecosystem at its natural grain.
4. **Analytics** — marts and measures built from Gold.
5. **ML datasets** — leakage-checked training datasets with a frozen split, a documented feature clock and a gate.
6. **Models** — baselines and candidate models, evaluation, approval, model cards and model registration.
7. **AI layer** — knowledge base, MCP tool servers and a LangGraph question graph.

Databricks owns Bronze through the models. Execution is a direct notebook and script sequence, and governance is cross-cutting, not a separate layer.

## Tech Stack

Databricks (PySpark, Delta Lake, Unity Catalog, serverless compute) | scikit-learn, LightGBM, PyTorch | BigQuery (acquisition of Google-source data only) | PostgreSQL | FastAPI | MCP, LangGraph | GitHub Actions

The repository and Unity Catalog names still contain "Retail Media" for historical reasons; Retail Media / advertising is not a target domain.

---

*ECRMAP*
