from __future__ import annotations

import itertools
import logging
from collections import defaultdict, deque
from typing import TypeAlias

from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession
from .block import Block
from .context import ExecutionContext
from .exceptions import (
    CycleDetectedError,
    RunnerSuspendedError,
    PublishProcessingError
)
from ..chips.publish_steps.common import edge_step
from .step import Step

logger = logging.getLogger(__name__)

PlanItem: TypeAlias = tuple[Step, list[PublishInstance], Block]
PlanType: TypeAlias = list[PlanItem]


class Runner:
    """
    Execution runner for engine2.

    Builds and executes a flat execution plan from multiple product type configs.

    Key features:
    - Merges blocks from all product types using topological sort
    - Supports instance steps (per-instance) and session steps (all instances)
    - Session steps are synchronized across all instances
    - Auto-generates start/end block steps
    """

    def __init__(self, session: PublishSession) -> None:
        self.session = session
        self._blocks_map = self._create_blocks()
        self.ctx = ExecutionContext(self.session, self._blocks_map)

    def __str__(self):
        return str(self.session)

    def __repr__(self):
        return f'<Runner2: {self.session.id}>'

    # ==================== Block Creation ====================

    def _create_blocks(self) -> dict[str, list[Block]]:
        """
        Create blocks from session instances.

        Returns:
            Dict mapping instance_id to list of Blocks
        """
        block_map = defaultdict(list)
        for instance in self.session.iter_instances():
            instance_config = instance.product.type.get_config()
            for block_data in instance_config['blocks']:
                block = Block(**block_data)
                for i, step in enumerate(block.steps):
                    block_data['steps'][i]['id'] = step.id

                block_map[instance.id].append(block)

        return dict(block_map)

    def _create_auto_step(
            self,
            step_class,
            order: int
    ) -> Step:
        step_id = self._get_id_from_plan(order)
        step = Step.for_class(step_class, order=order, id=step_id)
        return step

    def _build_block_plan(
            self,
            block_name: str,
            order_counter: itertools.count
    ) -> list[PlanItem]:
        ...

    def build_execution_plan(self) -> PlanType:
        plan: PlanType = []
        ...
        return plan

    def run(self, dry_run: bool = False, reset: bool = False, **kwargs) -> None:
        plan = self.build_execution_plan()

        if dry_run:
            self.session.set_dry_run(True)
            self._print_execution_plan(plan, self.ctx)
            return

        if reset:
            self.ctx.reset()

        for step, instances, block in plan:
            if self.ctx.is_step_success(step):
                logger.debug('Skip done step #%s %s', step.order, step)
                continue

            logger.debug('Run step #%s %s', step.order, step)

            if step.is_session_step:
                with self.ctx(instances, block, step):
                    step_impl = step.get_execution_class()
                    try:
                        step_impl.execute_with_context(self.ctx, **kwargs)
                    except RunnerSuspendedError:
                        return
                    except Exception:
                        step_impl.rollback(self.ctx)
                        raise
            else:
                for inst in instances:
                    with self.ctx([inst], block, step):
                        step_impl = step.get_execution_class()
                        try:
                            step_impl.execute_with_context(self.ctx, **kwargs)
                        except RunnerSuspendedError:
                            return
                        except Exception:
                            step_impl.rollback(self.ctx)
                            raise

    def _print_execution_plan(
            self,
            plan: PlanType,
            context: ExecutionContext = None
    ) -> None:
        print()
        print("=== EXECUTION PLAN (engine2) ".ljust(80, '='))

        used_blocks = set()

        for step, instances, block in plan:
            if block.name not in used_blocks:
                print()
                print(f'=== Start block "{block.name}" '.ljust(80, '='))
                used_blocks.add(block.name)

            mode = 'S' if step.is_session_step else 'I'

            dep_info = ""
            deps = step.get_dependencies()
            if deps:
                dep_strs = [str(dep) for dep in deps]
                dep_info = f" [deps: {', '.join(dep_strs)}]"

            inst_names = ", ".join(i.name for i in instances)

            status = ''
            if context:
                status = f" [{context.get_step_status(step)}]"

            print(
                f"#{step.order:03d} [{mode}] {step.name:<25} "
                f"[{inst_names:<25}]{status}{dep_info}"
            )

        print()
        print(f"{'=' * 80}")
