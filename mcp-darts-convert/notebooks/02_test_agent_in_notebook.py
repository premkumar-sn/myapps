# Databricks notebook source
# MAGIC %md
# MAGIC # Run the LangGraph agent directly in a notebook (before deploying the App)
# MAGIC Clone this repo into a Git folder, open this notebook from it, and run all.

# COMMAND ----------
# MAGIC %pip install -q -r ../requirements.txt
# MAGIC %restart_python

# COMMAND ----------
import os, sys
sys.path.insert(0, os.path.abspath(".."))
os.environ["DARTS_TRANSPORT"] = "direct"           # what the deployed app uses; "proxy" = via the UC connection
os.environ["DARTS_CONNECTION"] = "darts_conn"
os.environ["LLM_ENDPOINT"] = "databricks-gpt-oss-120b"   # any chat endpoint you have; "" -> keyword rules
os.environ["DARTS_VOLUME_PATH"] = "/Volumes/workspace/default/darts_artifacts"   # run sql/02_create_audit_tables.sql first
os.environ["DATABRICKS_WAREHOUSE_ID"] = ""          # set to a SQL warehouse id to write the audit tables

from darts_agent.graph import build_graph, run_conversion
g = build_graph()

# COMMAND ----------
sql = """SELECT c_mktsegment, COUNT(*) AS customers, AVG(c_acctbal) AS avg_balance
FROM samples.tpch.customer GROUP BY c_mktsegment"""
out = run_conversion(g, {"request": "Convert this SQL to PySpark", "source_code": sql}, thread_id="notebook-chat-1")
print(out["status"], out["run_kind"], out["run_id"], out["chat_session_id"])
print(out["artifacts"])          # zip_file, extraction_directory, metadata_file, final_response_file
print(out["message"])

# COMMAND ----------
# Follow-up in the same chat session: the run_id is looked up (Delta table, else memory) and
# sent with the instructions; no file unless DARTS_FOLLOWUP_SEND_FILE=true
out2 = run_conversion(g, {"request": "Now alias the columns in snake_case"}, thread_id=out["chat_session_id"])
print(out2["status"], out2["run_kind"], out2["run_id"], out2["message"][:500])

# COMMAND ----------
# If a call returns status "processing", resume it with the run_id
# run_conversion(g, {"request": "get the result", "resume_run_id": out["run_id"]}, thread_id=out["chat_session_id"])

# COMMAND ----------
# Non-conversion request should be declined without calling DARTS
print(run_conversion(g, {"request": "Explain what this query does", "source_code": sql})["message"])
