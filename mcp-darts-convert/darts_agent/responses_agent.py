"""MLflow ResponsesAgent wrapper (Databricks Agent Framework).

Gives the same LangGraph agent AI Playground / Agent Evaluation / tracing compatibility,
and lets you log + deploy it with mlflow / databricks-agents if you later want it on
Model Serving instead of (or in addition to) the MCP App.

custom_inputs supported: source_code, source_path, source_language, target_language,
chat_session_id (or conversation_id), resume_run_id (or run_id), caller.
custom_outputs: the structured response (status, run_id, status_response, generated_files, artifacts, ...).
"""
from __future__ import annotations

import uuid

import mlflow
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import ResponsesAgentRequest, ResponsesAgentResponse

from .graph import build_graph, run_conversion


class DartsConversionAgent(ResponsesAgent):
    def __init__(self, graph=None):
        self.graph = graph or build_graph()

    @staticmethod
    def _last_user_text(request: ResponsesAgentRequest) -> str:
        for item in reversed(request.input):
            data = item.model_dump() if hasattr(item, "model_dump") else dict(item)
            if data.get("role") == "user":
                content = data.get("content")
                if isinstance(content, str):
                    return content
                return " ".join(c.get("text", "") for c in content or [] if isinstance(c, dict))
        return ""

    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        ci = request.custom_inputs or {}
        inputs = {
            "request": self._last_user_text(request),
            "source_code": ci.get("source_code", ""),
            "source_path": ci.get("source_path", ""),
            "source_language": ci.get("source_language"),
            "target_language": ci.get("target_language"),
            "resume_run_id": ci.get("resume_run_id") or ci.get("run_id") or "",
            "caller": ci.get("caller"),
        }
        result = run_conversion(self.graph, inputs, ci.get("chat_session_id") or ci.get("conversation_id"))
        return ResponsesAgentResponse(
            output=[self.create_text_output_item(text=result["message"] or "", id=str(uuid.uuid4()))],
            custom_outputs={k: v for k, v in result.items() if k != "message"},
        )


# Lets `mlflow.pyfunc.log_model(python_model="darts_agent/responses_agent.py", ...)` pick it up.
mlflow.models.set_model(DartsConversionAgent())
