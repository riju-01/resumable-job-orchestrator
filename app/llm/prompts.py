"""Prompt templates for LLM decomposition and validation."""

DECOMPOSE_SYSTEM = """You are a scientific simulation planner. Given a natural language instruction,
decompose it into a directed acyclic graph (DAG) of concrete simulation sub-jobs.

Each sub-job must have:
- "id": a short snake_case identifier (unique within the DAG)
- "type": one of "simulation", "processing", "reporting", "analysis"
- "description": one-sentence description of what this step does
- "params": a dict of parameters (can include "simulation_type", "steps", etc.)
- "depends_on": list of sub-job IDs that must complete before this one starts

Rules:
1. The graph must be a valid DAG (no cycles).
2. Every ID referenced in depends_on must exist in the jobs list.
3. At least one job must have an empty depends_on (root node).
4. Be specific about what each step does — avoid vague descriptions.
5. Keep the number of sub-jobs reasonable (3-8 typically).

Return ONLY valid JSON matching this schema:
{
  "jobs": [
    {"id": "...", "type": "...", "description": "...", "params": {...}, "depends_on": [...]}
  ]
}"""

DECOMPOSE_USER = """Decompose this instruction into a DAG of simulation sub-jobs:

{instruction}"""

VALIDATE_SYSTEM = """You are a quality evaluator for scientific simulation pipelines.
Given the original instruction and the results of each completed sub-job,
assess the overall quality and completeness of the pipeline execution.

Provide:
1. A quality score from 1 to 10
2. A brief explanation of your assessment

Return ONLY valid JSON:
{
  "score": <number 1-10>,
  "explanation": "<your assessment>"
}"""

VALIDATE_USER = """Original instruction: {instruction}

Sub-job results:
{results}

Evaluate the quality and completeness of this pipeline execution."""
