# Project Roadmap: Phase 2 - Autonomous Diagnostics and LLM Integration

This document outlines the strategic plan for the next stage of the TelcoETL project. Building on the 50% foundation of robust data ingestion and schema management, Phase 2 focuses on turning raw data into actionable intelligence.

## Vision

To transform the ETL pipeline into an autonomous diagnostic platform that provides real-time observability for RPA workflows and predictive fault detection for telecom devices using Large Language Models (LLMs).

## Core Objectives

### 1. Advanced Data Categorization and Profiling

Enhance the ingestion layer to not only load data but understand its context immediately.

- Implementation of automated data tagging based on source device and RPA stage.
- Real-time telemetry during ingestion to monitor null-counts, outliers, and data drift.
- Immediate persistence of profiling statistics into a dedicated diagnostic metadata table.

### 2. RPA Process Observability (The "Autopsy" System)

Solve the "black box" problem of RPA automation by correlating intermediate data dumps with process stages.

- Mapping RPA workflow stages to specific intermediate database tables.
- Developing a diagnostic engine that identifies exactly where a process halted by analyzing the state of the last successful data write.
- Visualizing the journey of data from source device to final output to identify bottlenecks.

### 3. Device Fault Detection and Predictive Alerts

Transform empty fields and null values into hardware health indicators.

- Automated identification of devices sending "empty" or "malformed" payloads.
- Rule-based and AI-driven alerting for 15-minute interval failures.
- Historical trend analysis to predict device failures before they cause massive data loss.

### 4. LLM-Powered Natural Language Interface

Provide a "Chat with your Network" experience for non-technical stakeholders.

- Text-to-SQL: Leverage the dynamically generated config.yml and metadata to allow users to ask questions in plain English.
- Instant Diagnostics: Enable the LLM to provide human-readable explanations for RPA failures and device faults.
- General Support: Integrate a natural language assistant within the CLI to help users understand system state and data distribution.

## Implementation Path

### Stage 1: The Diagnostic Layer

- Update active/pipeline.py to include categorization metadata in every run.
- Build a "Diagnostic Table" in Oracle to track run history, row counts, and health scores.

### Stage 2: The Logic Mapping

- Create a mapping file that relates RPA process IDs to the tables they generate.
- Develop the logic to compare "intermediate" vs "final" data states for halt detection.

### Stage 3: LLM Integration

- Select a suitable LLM interface (e.g., OpenAI, Anthropic, or Local Llama).
- Feed the LLM the config.yml schema and the Diagnostic Table data for context-aware reasoning.

### Stage 4: Professional Interface Expansion

- Add a 'diagnose' and 'chat' command to the cli.py tool.
- Update start_etl.bat with a "Diagnostics & AI Support" menu option.

---
Phase 2 turns data into a conversation.
