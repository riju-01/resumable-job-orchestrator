"""
Simulated long-running tasks with checkpoint support.

Each simulation iterates N steps, sleeping briefly to mimic compute.
Checkpoints are written every `checkpoint_interval` steps.
Between steps, the worker checks for control signals (pause/cancel).
"""
from __future__ import annotations
import asyncio
import random
import math
from typing import Any, Callable, Awaitable

from app.config import get_settings


async def run_simulation(
    job_id: str,
    payload: dict[str, Any] | None,
    checkpoint: dict[str, Any] | None,
    on_checkpoint: Callable[[int, float, dict], Awaitable[None]],
    should_stop: Callable[[], Awaitable[bool]],
) -> dict[str, Any]:
    """
    Run a simulation. Returns the final result dict.

    Args:
        job_id: The job identifier.
        payload: Job payload with optional 'steps', 'simulation_type' keys.
        checkpoint: Previous checkpoint to resume from, or None.
        on_checkpoint: Async callback(step, progress, checkpoint_dict) called every N steps.
        should_stop: Async callback returning True if worker should pause/cancel.
    """
    settings = get_settings()
    payload = payload or {}
    total_steps = payload.get("steps", settings.default_simulation_steps)
    sim_type = payload.get("simulation_type", "generic")

    start_step = 0
    accumulated = []
    state = {"energy": 0.0, "iterations": 0}

    if checkpoint:
        start_step = checkpoint.get("step", 0)
        accumulated = checkpoint.get("partial_results", [])
        state = checkpoint.get("state", state)

    for step in range(start_step, total_steps):
        if await should_stop():
            break

        delay = random.uniform(
            settings.simulation_step_min_delay,
            settings.simulation_step_max_delay,
        )
        await asyncio.sleep(delay)

        # Simulate computation
        value = _compute_step(sim_type, step, state)
        accumulated.append(value)
        state["energy"] += value
        state["iterations"] = step + 1

        progress = (step + 1) / total_steps

        if (step + 1) % settings.checkpoint_interval == 0 or step == total_steps - 1:
            cp = {
                "step": step + 1,
                "partial_results": accumulated[-10:],  # keep last 10 for brevity
                "state": state.copy(),
            }
            await on_checkpoint(step + 1, progress, cp)

    return {
        "simulation_type": sim_type,
        "total_steps": total_steps,
        "completed_steps": state["iterations"],
        "final_energy": state["energy"],
        "sample_results": accumulated[-5:],
    }


def _compute_step(sim_type: str, step: int, state: dict) -> float:
    """Deterministic-ish computation per step for reproducibility from checkpoint."""
    base = math.sin(step * 0.1) * 10
    if sim_type == "fluid_dynamics":
        return base + random.gauss(0, 1.5)
    elif sim_type == "monte_carlo":
        return random.gauss(base, 3.0)
    elif sim_type == "mesh_generation":
        return abs(base) * (1 + step * 0.01)
    elif sim_type == "post_processing":
        return state.get("energy", 0) / max(step, 1)
    elif sim_type == "reporting":
        return float(step)
    return base + random.gauss(0, 1.0)
