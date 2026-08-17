"""Workflow and activity definitions (deterministic Temporal code only).

Kept separate from worker.py on purpose: Temporal's workflow sandbox re-imports
this module for validation, so it must not import restricted or non-deterministic
modules such as http.server, os, or threading.
"""

import asyncio
from datetime import timedelta

from temporalio import activity, common, workflow


@activity.defn
async def say_hello(name: str) -> str:
    return f"Hello, {name}! Worker build: v1"


@workflow.defn(name="Greeting", versioning_behavior=common.VersioningBehavior.PINNED)
class GreetingWorkflow:
    @workflow.run
    async def run(self, name: str) -> str:
        return await workflow.execute_activity(
            say_hello, name, start_to_close_timeout=timedelta(seconds=10)
        )


@workflow.defn(
    name="AutoGreeting", versioning_behavior=common.VersioningBehavior.AUTO_UPGRADE
)
class AutoGreetingWorkflow:
    @workflow.run
    async def run(self, name: str) -> list[str]:
        results: list[str] = []
        for i in range(20):
            r = await workflow.execute_activity(
                say_hello, name, start_to_close_timeout=timedelta(seconds=10)
            )
            results.append(f"iter {i}: {r}")
            workflow.logger.info("[AutoGreeting] %s", results[-1])
            await asyncio.sleep(15)
        return results


@workflow.defn(
    name="PinnedGreeting", versioning_behavior=common.VersioningBehavior.PINNED
)
class PinnedGreetingWorkflow:
    @workflow.run
    async def run(self, name: str) -> list[str]:
        results: list[str] = []
        for i in range(20):
            r = await workflow.execute_activity(
                say_hello, name, start_to_close_timeout=timedelta(seconds=10)
            )
            results.append(f"iter {i}: {r}")
            workflow.logger.info("[PinnedGreeting] %s", results[-1])
            await asyncio.sleep(15)
        return results
