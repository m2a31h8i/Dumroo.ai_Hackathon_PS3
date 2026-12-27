# Dumroo.ai_Hackathon_PS3 - Mini Clinical Data Platform

**Problem Statement 3** - Build a pipeline that turns raw patient records into one clean, private dataset that researchers can query.
**Question:** How many patients aged 18 or over when they started metformin, with type 2 diabetes, had at least one HbA1c above 5.7% after their first metformin date?

**Structure**
- pipeline/ — ingest, normalize, privacy, queries, API
- web/ — live dashboard HTML/JS
- tests/ — bad-input and privacy tests
- docs/ — one-page writeup and AI log
- run.py — single command to run on any matching folder

I have extracted the data and got 4 CSV files, this files are interconnected through Patient's ID.Raw CSV data (Coherent Data Set, MITRE, CC BY 4.0) is not included in this repo.
