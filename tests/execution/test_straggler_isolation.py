from __future__ import annotations

import asyncio
from pathlib import Path

from durable_agent_kernel.execution.scheduler import ExecutionScheduler
from durable_agent_kernel.execution.sql import SqlExecutionRepository
from tests.execution.factories import revision, work_item
from tests.execution.scheduler_fixtures import (
    MutableClock,
    lane,
    registry_with,
    scheduler_attempt_spec,
    successful_observation,
)


def test_one_straggler_does_not_hold_95_completed_results(tmp_path: Path) -> None:
    async def scenario() -> None:
        repository = SqlExecutionRepository.sqlite(tmp_path / "execution.db")
        selected_revision = repository.create_revision(
            revision(code_revision="approved", selected_entity_count=96)
        )
        repository.materialize_work(
            tuple(
                work_item(selected_revision=selected_revision, entity_id=f"acct-{index:02}")
                for index in range(96)
            )
        )
        repository.set_lane_state(lane(selected_revision, concurrency=96), expected_version=-1)
        release_straggler = asyncio.Event()

        async def invoke(request):
            if request.entity_id == "acct-95":
                await release_straggler.wait()
            return successful_observation()

        scheduler = ExecutionScheduler(
            repository=repository,
            registry=registry_with(invoke),
            attempt_spec=scheduler_attempt_spec(),
            runtime_code_revision="approved",
            clock=MutableClock(),
        )
        running = asyncio.create_task(scheduler.run_once(selected_revision, "qualifying"))
        for _ in range(100):
            if (
                sum(
                    item.result_id is not None
                    for item in repository.list_work(selected_revision.revision_id)
                )
                == 95
            ):
                break
            await asyncio.sleep(0.01)
        assert (
            sum(
                item.result_id is not None
                for item in repository.list_work(selected_revision.revision_id)
            )
            == 95
        )
        release_straggler.set()
        result = await running
        assert result.progressed == 96
        assert (
            sum(
                item.result_id is not None
                for item in repository.list_work(selected_revision.revision_id)
            )
            == 96
        )

    asyncio.run(scenario())
