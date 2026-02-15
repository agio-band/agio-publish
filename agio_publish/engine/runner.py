from __future__ import annotations

import itertools
import logging
from collections import defaultdict, deque
from functools import cached_property
from keyword import kwlist
from typing import TypeAlias

from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession
from .block import Block, PublishProcessingError
from .context import ExecutionContext
from .step import Step
from ..chips.publish_steps.common import edge_step
from ..exceptions import RunnerSuspendedError

logger = logging.getLogger(__name__)

# Type aliases
PlanItem: TypeAlias = tuple[Step, list[PublishInstance], Block]
PlanType: TypeAlias = list[PlanItem]
StepKeyItem: TypeAlias = tuple[PublishInstance, Step, Block]
StepsByKey: TypeAlias = dict[str, list[StepKeyItem]]
ConstraintGraph: TypeAlias = dict[str, list[str]]


class Runner:
    def __init__(self, session: PublishSession) -> None:
        self.session = session
        self._blocks_map = self._create_blocks()
        self.ctx = ExecutionContext(self.session, self._blocks_map)

    def __str__(self):
        return str(self.session)

    def __repr__(self):
        return f'<Runner: {self.session.id}>'

    def _create_blocks(self) -> dict[str, list[Block]]:
        block_map = defaultdict(list)
        for instance in self.session.iter_instances():
            instance_config = instance.product.type.get_config()
            for block_data in instance_config['blocks']:
                block = Block(**block_data)
                for i, step in enumerate(block.steps):
                    block_data['steps'][i]['id'] = step.id
                block_map[instance.id].append(block)
        return dict(block_map)

    def _get_step_node_id(self, instance: PublishInstance, step: Step, block: Block) -> str:
        # same key for batch strict steps
        if step.is_batch and step.is_strict:
            return f"strict_batch:{block.name}:{step.name}"
        # unique key for other
        return f"node:{instance.name}:{block.name}:{step.name}:{step.id}"

    def _build_graph(self, instance_blocks: dict[str, Block]) -> tuple[dict, dict, list]:
        steps_by_key = defaultdict(list)
        constraints = defaultdict(list)

        for inst_name, block in instance_blocks.items():
            instance = self.session.get_instance_by_name(inst_name)
            for step in block.steps:
                key = self._get_step_node_id(instance, step, block)
                steps_by_key[key].append((instance, step, block))

            # dependencies inside block
            for i in range(1, len(block.steps)):
                curr_key = self._get_step_node_id(instance, block.steps[i], block)
                prev_key = self._get_step_node_id(instance, block.steps[i - 1], block)
                if prev_key != curr_key and prev_key not in constraints[curr_key]:
                    constraints[curr_key].append(prev_key)

            # dependencies from options.depends_on
            for step in block.steps:
                for dep in step.get_dependencies():
                    dep_inst = self.session.get_instance_by_name(dep.instance)
                    if not dep_inst: continue # Should we raise?

                    # If dependency is in the same block name (but different instance):
                    if dep.instance in instance_blocks:
                         dep_block = instance_blocks[dep.instance]
                         dep_step = dep_block.find_step(dep.step)
                         if dep_step:
                             curr_key = self._get_step_node_id(instance, step, block)
                             dep_key = self._get_step_node_id(dep_inst, dep_step, dep_block)
                             if dep_key != curr_key and dep_key not in constraints[curr_key]:
                                 constraints[curr_key].append(dep_key)

        return constraints, steps_by_key, list(steps_by_key.keys())

    def _topological_sort(self, constraints: dict, steps_by_key: dict, all_keys: list) -> PlanType:
        """Kahn's algorithm with greedy union of non-strict batch steps"""
        graph = defaultdict(set)
        indegree = {k: 0 for k in all_keys}
        for node, prereqs in constraints.items():
            for p in prereqs:
                graph[p].add(node)
                indegree[node] += 1
        queue = deque([k for k in all_keys if indegree[k] == 0])
        result_plan_items: PlanType = []
        processed_keys = set()

        while queue:
            current_key = queue.popleft()
            if current_key in processed_keys:
                continue

            _, step, block = steps_by_key[current_key][0]
            group_keys = [current_key]
            if step.is_batch and not step.is_strict:
                compatible_keys = []
                for candidate_key in queue:
                    if candidate_key in processed_keys:
                        continue
                    _, c_step, c_block = steps_by_key[candidate_key][0]
                    if c_step.name == step.name and c_block.name == block.name:
                        compatible_keys.append(candidate_key)
                for k in compatible_keys:
                    group_keys.append(k)

            instances = []
            for k in group_keys:
                processed_keys.add(k)
                for inst, _, _ in steps_by_key[k]:
                    instances.append(inst)

            result_plan_items.append((step, instances, block))

            for k in group_keys:
                for neighbor in graph[k]:
                    indegree[neighbor] -= 1
                    if indegree[neighbor] == 0:
                        queue.append(neighbor)
        # check cycles
        if len(processed_keys) != len(all_keys):
            unprocessed = set(all_keys) - processed_keys
            # collect conflict step names
            bad_steps = {steps_by_key[k][0][1].name for k in unprocessed}
            sample_block = next(iter(steps_by_key.values()))[0][2]
            block_name = sample_block.name
            raise PublishProcessingError(
                f"Strict sequence violation or cycle detected in block '{block_name}'. "
                f"Conflicting steps: {list(bad_steps)}"
            )
        return result_plan_items

    def _check_and_log_splits(self, block_plan: list, block_name: str):
        """Check if non-strict batch step was separated"""
        batch_counts = defaultdict(list)

        for step, instances, _ in block_plan:
            if step.is_batch and not step.is_auto_step:
                batch_counts[step.name].append(instances)

        for step_name, occurrences in batch_counts.items():
            if len(occurrences) > 1:
                groups_str = " -> ".join([f"[{', '.join(i.name for i in g)}]" for g in occurrences])
                logging.warning(f"Batch step '{step_name}' split in '{block_name}': {groups_str}")

    def _get_instance_blocks(self, block_name: str) -> dict:
        result = {}
        for inst in self.session.iter_instances():
            blocks = self._blocks_map.get(inst.id, [])
            for block in blocks:
                if block.name == block_name:
                    result[inst.name] = block
        return result

    def build_execution_plan(self) -> list:
        plan: PlanType = []
        block_names = []
        # collect unique block names
        for block_list in self._blocks_map.values():
            for block in block_list:
                if block.name not in block_names:
                    block_names.append(block.name)
        counter = itertools.count(1)

        def create_or_restore_auto_step(cls, order):
            _step_id = self._get_id_from_plan(order)
            _step = Step.for_class(cls, order=order, id=_step_id)
            return _step

        for b_name in block_names:
            instance_blocks: dict = self._get_instance_blocks(b_name)
            if not instance_blocks:
                continue
            ref_block = next(iter(instance_blocks.values()))
            start_block_step = create_or_restore_auto_step(edge_step.StartBlockStep, next(counter))
            plan.append((start_block_step, list(self.session.iter_instances()), ref_block))
            # add block steps
            constraints, steps_by_key, all_keys = self._build_graph(instance_blocks)
            block_plan = self._topological_sort(constraints, steps_by_key, all_keys)
            # log is separated batch steps exists
            self._check_and_log_splits(block_plan, b_name)
            for step_data in block_plan:
                step_data[0].order = next(counter)
            plan.extend(block_plan)

            end_block_step = create_or_restore_auto_step(edge_step.EndBlockStep, next(counter))
            plan.append((end_block_step, list(self.session.iter_instances()), ref_block))
        self._store_plan_order(plan)
        return plan

    def _store_plan_order(self, plan: PlanType) -> None:
        for step, instances, block in plan:
            step_data = {
                'id': step.id,
                'name': step.name,
            }
            self.ctx.set_step_value(step, **step_data)

    def _get_id_from_plan(self, step_order: int) -> str|None:
        saved_step = self.session.get_value('running_plan', {}).get(str(step_order))
        if saved_step:
            return saved_step['id']
        return None

    def find_step_for_instance(self, instance, block_name: str, step_name: str) -> tuple[Block, Step]|tuple[None, ...]:
        for block in self._blocks_map.get(instance.id, []):
            if block.name == block_name:
                st = block.find_step(step_name)
                if st is not None:
                    return block, st
        raise NameError(f"Step '{step_name}' not found in block '{block_name}'")

    def run(self, dry_run: bool = False, reset: bool =False, **kwargs) -> None:
        plan = self.build_execution_plan()
        if dry_run:
            self.session.set_dry_run(True)
            self._print_execution_plan(plan, self.ctx)
            return None

        if reset:
            self.ctx.reset()

        for step, instances, block in plan:
            if self.ctx.is_step_success(step):
                logger.debug('Skip done step #%s %s', step.order, step)
                continue
            logger.debug('Run step #%s %s', step.order, step)
            if step.is_batch:
                # batch processing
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
                # Single instance processing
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

    @staticmethod
    def _print_execution_plan(plan: PlanType, context: ExecutionContext = None) -> None:
        print()
        print("=== EXECUTION PLAN ".ljust(80, '='))
        # Implementation similar to prototype
        step_counter = 0
        used_blocks = set()
        for idx, (step, instances, block) in enumerate(plan, start=1):
            if block.name not in used_blocks:
                print()
                print(f'=== Start block "{block.name:}" '.ljust(80, '='))
                used_blocks.add(block.name)
            step_counter += 1
            mode = 'B' if step.is_batch else 'S'

            dep_info = ""
            deps = step.get_dependencies()
            if deps:
                dep_strs = [f"{dep.instance}.{dep.step}" for dep in deps]
                dep_info = f" [dependencies: {', '.join(dep_strs)}]"

            inst_names = ", ".join(i.name for i in instances)
            status = ''
            if context:
                status = f" [{context.get_step_status(step)}]"
            print(f"#{step.order:03d} [{mode}] {step.name:<25} "
                  f"[{inst_names:<25}]{status} {dep_info}")
        print()
        print(f"{'=' * 80}")
