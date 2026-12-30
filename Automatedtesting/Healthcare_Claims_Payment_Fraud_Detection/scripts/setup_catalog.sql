-- setup_catalog.sql
-- Initializes Unity Catalog catalog, schema, and volumes for Healthcare Claims pipeline

CREATE CATALOG IF NOT EXISTS main;

USE CATALOG main;

CREATE SCHEMA IF NOT EXISTS default;

USE SCHEMA default;

CREATE VOLUME IF NOT EXISTS main.default.healthcare_claims
COMMENT 'Volume storage for healthcare claims ingestion CSV and staging files';
