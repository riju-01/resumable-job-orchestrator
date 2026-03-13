"""
LLM-powered decomposition of natural language instructions into validated DAGs.
Uses Google Gemini 2.0 Flash with JSON output mode.
Validates DAG for cycles (Kahn's algorithm) and reference integrity.
"""
from __future__ import annotations
import json
import logging
from collections import defaultdict, deque
from typing import Any

from google import genai

from app.config import get_settings
from app.llm.prompts import DECOMPOSE_SYSTEM, DECOMPOSE_USER
from app.models import DAGSubJob

logger = logging.getLogger(__name__)


class DecompositionError(Exception):
    pass


async def decompose_instruction(instruction: str) -> list[DAGSubJob]:
    """Call LLM to decompose instruction, then validate the resulting DAG."""
    settings = get_settings()
    client = genai.Client(api_key=settings.gemini_api_key)

    prompt = f"{DECOMPOSE_SYSTEM}\n\n{DECOMPOSE_USER.format(instruction=instruction)}"

    response = await client.aio.models.generate_content(
        model=settings.gemini_model,
        contents=prompt,
        config={
            "response_mime_type": "application/json",
            "temperature": 0.2,
        },
    )

    raw = response.text
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        raise DecompositionError(f"LLM returned invalid JSON: {e}")

    if "jobs" not in data or not isinstance(data["jobs"], list):
        raise DecompositionError("LLM response missing 'jobs' array")

    jobs = [DAGSubJob(**j) for j in data["jobs"]]

    _validate_dag(jobs)
    return jobs


def _validate_dag(jobs: list[DAGSubJob]) -> None:
    """Validate DAG: check for cycles, dangling references, and root nodes."""
    ids = {j.id for j in jobs}

    for j in jobs:
        for dep in j.depends_on:
            if dep not in ids:
                raise DecompositionError(
                    f"Job '{j.id}' depends on '{dep}' which does not exist in the DAG"
                )

    # Kahn's algorithm for cycle detection (also catches "no roots" case)
    in_degree: dict[str, int] = defaultdict(int)
    adjacency: dict[str, list[str]] = defaultdict(list)
    for j in jobs:
        if j.id not in in_degree:
            in_degree[j.id] = 0
        for dep in j.depends_on:
            adjacency[dep].append(j.id)
            in_degree[j.id] += 1

    q: deque[str] = deque()
    for node, deg in in_degree.items():
        if deg == 0:
            q.append(node)

    visited = 0
    while q:
        node = q.popleft()
        visited += 1
        for neighbor in adjacency[node]:
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                q.append(neighbor)

    if visited != len(jobs):
        raise DecompositionError(
            "DAG contains a cycle or has no root nodes "
            f"(processed {visited}/{len(jobs)} nodes)"
        )

    roots = [j for j in jobs if not j.depends_on]
    if not roots:
        raise DecompositionError("DAG has no root nodes (every job has dependencies)")
