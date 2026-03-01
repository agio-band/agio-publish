from __future__ import annotations

import logging
from collections import defaultdict, deque
from typing import TypeAlias

from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession
from agio_publish.chips.publish_steps.common import edge_step
from .block import Block
from .context import ExecutionContext
from .exceptions import (
    CycleDetectedError,
    RunnerSuspendedError,
    PublishProcessingError, DependencyError, BlockOrderError
)
from .step import Step

logger = logging.getLogger(__name__)

PlanItem: TypeAlias = tuple[Step, list[PublishInstance], Block]
PlanType: TypeAlias = list[PlanItem]


class Runner:
    """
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
        return f'<Runner: {self.session.id}>'

    def _create_blocks(self) -> dict[str, list[Block]]:
        """
        Create blocks from session instances
        """
        block_map = defaultdict(list)
        for instance in self.session.iter_instances():
            instance_config = instance.product.type.get_config()
            for block_data in instance_config['blocks']:
                if not block_data.get('steps'):
                    raise PublishProcessingError(f'Empty block detected! {block_data["name"]}')
                block = Block(**block_data, instance=instance)
                for i, step in enumerate(block.steps):
                    block_data['steps'][i]['id'] = step.id
                block_map[instance.id].append(block)
        return dict(block_map)

    def _create_auto_step(
            self,
            step_class,
            order: int = 0
    ) -> Step:
        step = Step.for_class(step_class, order=order)
        return step

    def _get_ordered_block_names(self) -> list[str]:
        """
        Get unique block names using topological sort based on
        relative block order across all instances.
        """
        from collections import deque
        
        # Collect all unique block names
        all_blocks = set()
        for instance in self.session.iter_instances():
            for block in self._blocks_map.get(instance.id, []):
                all_blocks.add(block.name)
        
        # build dependency graph based on immediate predecessor in each instance
        # If block A is immediately before block B, then A -> B (A must come before B)
        graph = defaultdict(set)  # block -> set of blocks that must come after it
        in_degree = defaultdict(int)
        for block_name in all_blocks:
            in_degree[block_name] = 0
        # build edges from each instance
        for instance in self.session.iter_instances():
            blocks = self._blocks_map.get(instance.id, [])
            prev_block_name = None
            seen = set()
            
            for block in blocks:
                if block.name in seen:
                    continue
                seen.add(block.name)
                
                if prev_block_name is not None:
                    # prev_block_name must come before block.name
                    if block.name not in graph[prev_block_name]:
                        graph[prev_block_name].add(block.name)
                        in_degree[block.name] += 1
                
                prev_block_name = block.name
        queue = deque()
        for block_name in all_blocks:
            if in_degree[block_name] == 0:
                queue.append(block_name)
        result = []
        while queue:
            queue = deque(sorted(queue))
            block_name = queue.popleft()
            result.append(block_name)
            for dependent in graph[block_name]:
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)
        # check for cycles
        if len(result) != len(all_blocks):
            remaining = [name for name in all_blocks if in_degree[name] > 0]
            raise CycleDetectedError(f"Circular dependency detected in block ordering: {remaining}")
        
        return result

    def _group_steps_by_block(self) -> dict[str, dict[str, list[Step]]]:
        """
        return:
            {
                'block_name': {
                    'instance_id': [step1, step2, ...],
                    ...
                },
                ...
            }
        """
        result = {}
        for instance_id, blocks in self._blocks_map.items():
            for block in blocks:
                if block.name not in result:
                    result[block.name] = {}
                if instance_id not in result[block.name]:
                    result[block.name][instance_id] = []
                result[block.name][instance_id].extend(block.steps)
        return result

    def _build_tag_registry(
            self,
            block_steps_map: dict[str, dict[str, list[Step]]]
    ) -> tuple[dict, dict]:
        tag_producers = defaultdict(list)
        tag_consumers = defaultdict(list)
        
        for block_name, instance_steps in block_steps_map.items():
            for instance_id, steps in instance_steps.items():
                for step in steps:
                    # outputs
                    for tag in step.get_output_tags():
                        tag_producers[tag].append((instance_id, step, block_name))
                    # inputs
                    for tag in step.get_dependencies():
                        tag_consumers[tag].append((instance_id, step, block_name))
        
        return dict(tag_producers), dict(tag_consumers)

    def _sort_block_steps(
            self,
            block_name: str,
            instance_steps: dict[str, list[Step]]
    ) -> list[PlanItem]:
        """
        Sort steps within a block respecting dependencies and session barriers

        1. identify unique session steps and their order from configs
        2. split each instance's steps into segments by session step barriers
        3. for each segment, perform topological sort considering tag dependencies
        4. interleave session steps between segments in their defined order
        """

        plan = []
        instances_with_block = list(instance_steps.keys())
        seen_session_steps = set()
        all_session_steps = []
        for instance_id in instances_with_block:
            for step in instance_steps[instance_id]:
                if step.is_session_step and step.name not in seen_session_steps:
                    all_session_steps.append((step.name, instance_id, step))
                    seen_session_steps.add(step.name)
        # Use topological sort to determine order
        session_positions = defaultdict(list)  # step_name -> list of (instance_id, position)
        for instance_id, steps in instance_steps.items():
            for pos, step in enumerate(steps):
                if step.is_session_step:
                    session_positions[step.name].append((instance_id, pos))
        session_step_order = sorted(
            [name for name, _, _ in all_session_steps],
            key=lambda name: min(pos_ for _, pos_ in session_positions[name])
        )
        session_steps_map = {}
        for instance_id, steps in instance_steps.items():
            for step in steps:
                if step.is_session_step and step.name not in session_steps_map:
                    session_steps_map[step.name] = step

        # split each instance's steps into segments by session steps
        # segments[instance_id] = [[segment0_steps], [segment1_steps], ..., [segmentN_steps]]
        segments = defaultdict(list)
        num_segments = len(session_step_order) + 1  # +1 for after last session step

        for instance_id, steps in instance_steps.items():
            for _ in range(num_segments):
                segments[instance_id].append([])
            session_step_index = {name: idx for idx, name in enumerate(session_step_order)}
            current_segment_index = 0
            for step in steps:
                if step.is_session_step:
                    if step.name in session_step_index:
                        current_segment_index = session_step_index[step.name] + 1
                    else:
                        current_segment_index += 1
                else:
                    segments[instance_id][current_segment_index].append(step)
            instance_session_steps = [s.name for s in steps if s.is_session_step]
            missing_session_steps = set(session_step_order) - set(instance_session_steps)
            if missing_session_steps:
                all_steps = []
                for seg in segments[instance_id]:
                    all_steps.extend(seg)
                for i in range(len(segments[instance_id])):
                    segments[instance_id][i] = []
                segments[instance_id][num_segments - 1] = all_steps
        for seg_idx in range(num_segments):
            segment_all_steps = []
            for instance_id in instances_with_block:
                if seg_idx < len(segments[instance_id]):
                    for step in segments[instance_id][seg_idx]:
                        segment_all_steps.append((step, instance_id))
            if segment_all_steps:
                sorted_segment = self._topological_sort_segment(
                    segment_all_steps
                )
                for step, instance_id in sorted_segment:
                    block = None
                    for b in self._blocks_map[instance_id]:
                        if b.name == block_name:
                            block = b
                            break
                    if block is None:
                        raise BlockOrderError(f"Block {block_name} not found for instance {instance_id}")
                    instance = next(
                        (inst for inst in self.session.iter_instances()
                         if inst.id == instance_id),
                        None
                    )
                    if instance:
                        plan.append((step, [instance], block))
            if seg_idx < len(session_step_order):
                session_step_name = session_step_order[seg_idx]
                session_step = session_steps_map.get(session_step_name)

                if session_step:
                    session_step_copy = Step(
                        name=session_step.name,
                        step_type=session_step.step_type,
                        options=session_step.options,
                        **{k: v for k, v in session_step._kwargs.items() if k != 'name'}
                    )
                    instances = [
                        inst for inst in self.session.iter_instances()
                        if inst.id in instances_with_block
                    ]
                    block = None
                    for b in self._blocks_map[instances_with_block[0]]:
                        if b.name == block_name:
                            block = b
                            break
                    plan.append((session_step_copy, instances, block))
        return plan

    def _topological_sort_segment(
            self,
            steps_with_instances: list[tuple[Step, str]]
    ) -> list[tuple[Step, str]]:
        """
        Topological sort of steps within a segment.

        - inputs must come after matching outputs
        - steps from same instance maintain relative order
        """
        if not steps_with_instances:
            return []
        
        def make_key(step_, instance_id_):
            return f"{instance_id_}:{step_.name}:{step_.id}"

        graph = defaultdict(list)
        reverse_graph = defaultdict(list)  # For finding dependents
        in_degree = defaultdict(int)
        key_to_step = {}
        for step, instance_id in steps_with_instances:
            key = make_key(step, instance_id)
            key_to_step[key] = (step, instance_id)
            in_degree[key] = 0
        # build edges based on tag dependencies within this segment...
        # collect all output tags in this segment
        segment_output_tags = {}  # tag -> [(step, instance_id), ...]
        for step, instance_id in steps_with_instances:
            for tag in step.get_output_tags():
                if tag not in segment_output_tags:
                    segment_output_tags[tag] = []
                segment_output_tags[tag].append((step, instance_id))
        # build dependency edges
        for step, instance_id in steps_with_instances:
            consumer_key = make_key(step, instance_id)
            # check what tags this step depends on
            for tag in step.get_dependencies():
                # find producers of this tag within the segment
                producers = segment_output_tags.get(tag, [])
                for prod_step, prod_instance_id in producers:
                    # a step cannot depend on itself
                    if prod_step.id == step.id and prod_instance_id == instance_id:
                        continue
                    producer_key = make_key(prod_step, prod_instance_id)
                    # add edge: producer -> consumer
                    if producer_key not in graph[consumer_key]:
                        graph[consumer_key].append(producer_key)
                        reverse_graph[producer_key].append(consumer_key)
                        in_degree[consumer_key] += 1
        queue = deque()
        for key in in_degree:
            if in_degree[key] == 0:
                queue.append(key)
        result = []
        step_name_queues = defaultdict(list)  # step_name -> [keys]
        while queue:
            key = queue.popleft()
            step, instance_id = key_to_step[key]
            step_name_queues[step.name].append(key)
        original_order = {step.name: idx for idx, (step, _) in enumerate(steps_with_instances)}
        ordered_step_names = sorted(step_name_queues.keys(), key=lambda n: original_order.get(n, 999))

        while any(step_name_queues.values()):
            found_work = True
            while found_work:
                found_work = False
                for step_name in ordered_step_names:
                    if step_name_queues[step_name]:
                        key = step_name_queues[step_name].pop(0)
                        found_work = True
                        step, inst_id = key_to_step[key]
                        result.append((step, inst_id))
                        for dependent_key in reverse_graph[key]:
                            in_degree[dependent_key] -= 1
                            if in_degree[dependent_key] == 0:
                                dep_step, dep_instance_id = key_to_step[dependent_key]
                                step_name_queues[dep_step.name].append(dependent_key)
                        break
            # re-sort step names to maintain order as new steps become available
            ordered_step_names = sorted(step_name_queues.keys(), key=lambda n: original_order.get(n, 999))
        
        # check for cycles
        if len(result) != len(steps_with_instances):
            # find nodes involved in cycle
            remaining = [key for key in in_degree if in_degree[key] > 0]
            cycle_info = [key_to_step[key] for key in remaining[:5]]  # Show first 5
            raise CycleDetectedError(
                f"Circular dependency detected in segment with {len(remaining)} steps. "
                f"Example steps in cycle: {cycle_info}"
            )
        
        return result

    def _add_auto_steps_to_plan(self, plan: list[PlanItem], block_name: str) -> list[PlanItem]:
        result = []
        instances = list(self.session.iter_instances())
        block = None
        for inst in instances:
            if inst.id in self._blocks_map:
                for b in self._blocks_map[inst.id]:
                    if b.name == block_name:
                        block = b
                        break
            if block:
                break
        if not block:
            block = Block(name=block_name, steps=[])
        start_step = self._create_auto_step(edge_step.StartBlockStep)
        result.append((start_step, instances, block))
        result.extend(plan)
        end_step = self._create_auto_step(edge_step.EndBlockStep)
        result.append((end_step, instances, block))
        
        return result

    def _validate_global_dependencies(
            self, plan: PlanType,
            tag_producers: dict[str, list],
            tag_consumers: dict[str, list],
    ) -> None:
        # map of (step_name, instance_id) -> position in plan
        step_positions = {}
        for idx, (step, instances, block) in enumerate(plan):
            for inst in instances:
                key = (step.name, inst.id)
                step_positions[key] = idx

        for tag, consumers in tag_consumers.items():
            producers = tag_producers.get(tag, [])

            if not producers:
                consumer_info = consumers[0] if consumers else None
                if consumer_info:
                    instance_id, step, block_name = consumer_info
                    raise DependencyError(
                        f"Step '{step.name}' in block '{block_name}' requires tag '{tag}' "
                        f"but no producer found in any instance"
                    )

            # check ordering: all producers must come before all consumers
            producer_positions = []
            for prod_instance_id, prod_step, prod_block in producers:
                key = (prod_step.name, prod_instance_id)
                if key in step_positions:
                    producer_positions.append(step_positions[key])

            consumer_positions = []
            for cons_instance_id, cons_step, cons_block in consumers:
                key = (cons_step.name, cons_instance_id)
                if key in step_positions:
                    consumer_positions.append(step_positions[key])

            # validate ordering
            if producer_positions and consumer_positions:
                max_producer_pos = max(producer_positions)
                min_consumer_pos = min(consumer_positions)

                if max_producer_pos >= min_consumer_pos:
                    raise DependencyError(
                        f"Dependency violation: tag '{tag}' is consumed before it's produced. "
                        f"Producer at position {max_producer_pos}, consumer at {min_consumer_pos}"
                    )

    def build_execution_plan(self) -> PlanType:
        """
        Build the complete execution plan from all instances.
        """
        # get ordered list of unique block names
        ordered_block_names = self._get_ordered_block_names()
        logger.debug(f"Ordered block names: {ordered_block_names}")
        
        # group steps by block and instance
        block_steps_map = self._group_steps_by_block()
        
        # build global tag registry
        tag_producers, tag_consumers = self._build_tag_registry(block_steps_map)

        # for each block, sort steps respecting dependencies
        full_plan: PlanType = []
        for block_name in ordered_block_names:
            instance_steps = block_steps_map.get(block_name, {})
            block_plan = self._sort_block_steps(
                block_name,
                instance_steps
            )
            # add auto steps (start_block, end_block)
            block_plan_with_autos = self._add_auto_steps_to_plan(
                block_plan,
                block_name
            )
            full_plan.extend(block_plan_with_autos)
        
        # validate global dependencies
        self._validate_global_dependencies(full_plan, tag_producers, tag_consumers)

        # assign order indices
        for idx, (step, instances, block) in enumerate(full_plan, 1):
            step.order = idx
        return full_plan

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
                all_instances = list(self.session.iter_instances())
                for inst in instances:
                    with self.ctx(all_instances, block, step):
                        # Temporarily set current_instance for this iteration
                        self.ctx._current_instance = inst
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
        print("=== EXECUTION PLAN ".ljust(80, '='))

        used_blocks = set()
        max_w = 0
        max_c = 1
        for _, instances, _ in plan:
            max_w = max((max_w, sum((len(i.name) for i in instances))))
            max_c = max((max_c, len(instances)))
        max_w += max_c+5
        for step, instances, block in plan:
            if block.name not in used_blocks:
                print()
                print(f'=== Start block "{block.name}" '.ljust(80, '='))
                used_blocks.add(block.name)

            mode = 'S' if step.is_session_step else 'I'

            dep_info = out_info =""
            deps = step.get_dependencies()
            if deps:
                dep_strs = [str(dep) for dep in deps]
                dep_info = f"|  IN: {', '.join(dep_strs)} "
            output_tags = step.get_output_tags()
            if output_tags:
                out_info = f"| OUT: {', '.join(output_tags)}"
            inst_names = ", ".join(i.name for i in instances)

            status = ''
            if context:
                status = f" [{context.get_step_status(step)}]"

            print(
                f"#{step.order:03d} [{mode}] {step.name:<25} "
                f"[{inst_names:<{max_w}}]{status} {dep_info}"
                f"{out_info}"
            )

        print()
        print(f"{'=' * 80}")
