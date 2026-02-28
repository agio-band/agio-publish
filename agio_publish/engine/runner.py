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
    PublishProcessingError, DependencyError, BlockOrderError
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

    def _get_id_from_plan(self, order: int) -> str:
        """Generate a step ID from order counter."""
        return f"auto_{order}"

    def _get_ordered_block_names(self) -> list[str]:
        """
        Phase 1: Get unique block names using topological sort based on 
        relative block order across all instances.
        
        This ensures that if block A comes before block B in any instance,
        then A will come before B in the final plan.
        
        Raises:
            CycleDetectedError: If circular block dependency detected
        """
        from collections import deque
        
        # Collect all unique block names
        all_blocks = set()
        for instance in self.session.iter_instances():
            for block in self._blocks_map.get(instance.id, []):
                all_blocks.add(block.name)
        
        # Build dependency graph based on immediate predecessor in each instance
        # If block A is immediately before block B, then A -> B (A must come before B)
        graph = defaultdict(set)  # block -> set of blocks that must come after it
        in_degree = defaultdict(int)
        
        # Initialize all blocks
        for block_name in all_blocks:
            in_degree[block_name] = 0
        
        # Build edges from each instance - only immediate predecessors
        for instance in self.session.iter_instances():
            blocks = self._blocks_map.get(instance.id, [])
            prev_block_name = None
            seen = set()
            
            for block in blocks:
                if block.name in seen:
                    continue  # Skip duplicates within same instance
                seen.add(block.name)
                
                if prev_block_name is not None:
                    # prev_block_name must come before block.name
                    if block.name not in graph[prev_block_name]:
                        graph[prev_block_name].add(block.name)
                        in_degree[block.name] += 1
                
                prev_block_name = block.name
        
        # Kahn's algorithm for topological sort
        queue = deque()
        for block_name in all_blocks:
            if in_degree[block_name] == 0:
                queue.append(block_name)
        
        result = []
        while queue:
            # Sort queue alphabetically for deterministic order when multiple blocks have no dependencies
            queue = deque(sorted(queue))
            block_name = queue.popleft()
            result.append(block_name)
            
            for dependent in graph[block_name]:
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)
        
        # Check for cycles
        if len(result) != len(all_blocks):
            remaining = [name for name in all_blocks if in_degree[name] > 0]
            raise CycleDetectedError(
                f"Circular dependency detected in block ordering: {remaining}"
            )
        
        return result

    def _group_steps_by_block(self) -> dict[str, dict[str, list[Step]]]:
        """
        Phase 2: Group steps by block name and instance.
        
        Returns:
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
        """
        Phase 3: Build global tag producer/consumer registry.
        
        Returns:
            tuple of (tag_producers, tag_consumers)
            tag_producers: {tag: [(instance_id, step), ...]}
            tag_consumers: {tag: [(instance_id, step), ...]}
        """
        tag_producers = defaultdict(list)
        tag_consumers = defaultdict(list)
        
        for block_name, instance_steps in block_steps_map.items():
            for instance_id, steps in instance_steps.items():
                for step in steps:
                    # Register outputs
                    for tag in step.get_output_tags():
                        tag_producers[tag].append((instance_id, step, block_name))
                    # Register inputs
                    for tag in step.get_dependencies():
                        tag_consumers[tag].append((instance_id, step, block_name))
        
        return dict(tag_producers), dict(tag_consumers)

    def _sort_block_steps(
            self,
            block_name: str,
            instance_steps: dict[str, list[Step]],
            tag_producers: dict[str, list],
            global_order_counter: itertools.count
    ) -> list[PlanItem]:
        """
        Phase 4: Sort steps within a block respecting dependencies and session barriers.

        Algorithm:
        1. Identify unique session steps and their order from configs
        2. Split each instance's steps into segments by session step barriers
        3. For each segment, perform topological sort considering tag dependencies
        4. Interleave session steps between segments in their defined order

        Args:
            block_name: Name of the block
            instance_steps: {instance_id: [steps]}
            tag_producers: Global tag producer registry
            global_order_counter: Counter for assigning order indices

        Returns:
            List of (step, [instances], block) plan items
        """
        from .block import Block

        plan = []

        # Get all instances that have this block
        instances_with_block = list(instance_steps.keys())

        # Find ALL unique session steps across all instances and determine their global order
        # Session steps act as global barriers for ALL instances in this block
        session_step_order = []
        seen_session_steps = set()
        
        # First pass: collect all session steps from all instances
        all_session_steps = []
        for instance_id in instances_with_block:
            for step in instance_steps[instance_id]:
                if step.is_session_step and step.name not in seen_session_steps:
                    all_session_steps.append((step.name, instance_id, step))
                    seen_session_steps.add(step.name)
        
        # Build session step order based on their relative positions across instances
        # Use topological sort to determine order
        session_positions = defaultdict(list)  # step_name -> list of (instance_id, position)
        for instance_id, steps in instance_steps.items():
            for pos, step in enumerate(steps):
                if step.is_session_step:
                    session_positions[step.name].append((instance_id, pos))
        
        # Sort session steps by their minimum position across all instances
        session_step_order = sorted(
            [name for name, _, _ in all_session_steps],
            key=lambda name: min(pos for _, pos in session_positions[name])
        )

        # Create a map of session step name to step definition
        session_steps_map = {}
        for instance_id, steps in instance_steps.items():
            for step in steps:
                if step.is_session_step and step.name not in session_steps_map:
                    session_steps_map[step.name] = step

        # Split each instance's steps into segments by session steps
        # segments[instance_id] = [[segment0_steps], [segment1_steps], ..., [segmentN_steps]]
        # Session steps act as barriers between segments
        segments = defaultdict(list)
        num_segments = len(session_step_order) + 1  # +1 for after last session step

        for instance_id, steps in instance_steps.items():
            # Initialize empty segments
            for _ in range(num_segments):
                segments[instance_id].append([])
            
            # Build a map of session step name to its global order index
            session_step_index = {name: idx for idx, name in enumerate(session_step_order)}
            
            current_segment_index = 0
            
            for step in steps:
                if step.is_session_step:
                    # Find which session step this is and move to next segment
                    if step.name in session_step_index:
                        current_segment_index = session_step_index[step.name] + 1
                    else:
                        # Unknown session step, just increment
                        current_segment_index += 1
                else:
                    # Instance step - add to current segment
                    segments[instance_id][current_segment_index].append(step)
            
            # If this instance doesn't have ALL global session steps, move all instance steps 
            # to the last segment so they run after all session barriers
            instance_session_steps = [s.name for s in steps if s.is_session_step]
            missing_session_steps = set(session_step_order) - set(instance_session_steps)
            if missing_session_steps:
                # Collect all steps from all segments
                all_steps = []
                for seg in segments[instance_id]:
                    all_steps.extend(seg)
                # Clear all segments
                for i in range(len(segments[instance_id])):
                    segments[instance_id][i] = []
                # Put all steps in the last segment
                segments[instance_id][num_segments - 1] = all_steps

        # Process each segment
        for seg_idx in range(num_segments):
            # Collect all instance steps from all instances in this segment
            # Format: [(step, instance_id), ...]
            segment_all_steps = []
            for instance_id in instances_with_block:
                if seg_idx < len(segments[instance_id]):
                    for step in segments[instance_id][seg_idx]:
                        segment_all_steps.append((step, instance_id))

            if segment_all_steps:
                # Topological sort this segment
                sorted_segment = self._topological_sort_segment(
                    segment_all_steps,
                    tag_producers,
                    global_order_counter,
                    instance_order=instances_with_block
                )

                # Add to plan
                for step, instance_id in sorted_segment:
                    # Find the block for this instance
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

            # Add session step if not the last segment
            if seg_idx < len(session_step_order):
                session_step_name = session_step_order[seg_idx]
                session_step = session_steps_map.get(session_step_name)

                if session_step:
                    # Create a new step instance for the plan
                    session_step_copy = Step(
                        name=session_step.name,
                        step_type=session_step.step_type,
                        options=session_step.options,
                        order=next(global_order_counter),
                        **{k: v for k, v in session_step._kwargs.items() if k != 'name'}
                    )

                    instances = [
                        inst for inst in self.session.iter_instances()
                        if inst.id in instances_with_block
                    ]

                    # Find a block to use (use first instance's block)
                    block = None
                    for b in self._blocks_map[instances_with_block[0]]:
                        if b.name == block_name:
                            block = b
                            break

                    plan.append((session_step_copy, instances, block))

        return plan

    def _topological_sort_segment(
            self,
            steps_with_instances: list[tuple[Step, str]],
            tag_producers: dict[str, list],
            global_order_counter: itertools.count,
            instance_order: list[str] = None
    ) -> list[tuple[Step, str]]:
        """
        Topological sort of steps within a segment.
        
        Considers:
        - Tag dependencies (inputs must come after matching outputs)
        - Instance order (steps from same instance maintain relative order)
        
        Uses Kahn's algorithm for topological sort with cycle detection.
        
        Args:
            steps_with_instances: List of (step, instance_id) tuples to sort
            tag_producers: Global tag producer registry
            global_order_counter: Counter for order indices
            instance_order: Ordered list of instance IDs for round-robin processing
            
        Returns:
            List of (step, instance_id) tuples in sorted order
            
        Raises:
            CycleDetectedError: If circular dependency detected
        """
        if not steps_with_instances:
            return []
        
        # Create a unique key for each (step, instance_id) pair
        def make_key(step, instance_id):
            return f"{instance_id}:{step.name}:{step.id}"
        
        # Build dependency graph
        # graph[key] = [keys of steps this step depends on]
        graph = defaultdict(list)
        reverse_graph = defaultdict(list)  # For finding dependents
        in_degree = defaultdict(int)
        
        # Map keys back to (step, instance_id)
        key_to_step = {}
        
        # Initialize all nodes
        for step, instance_id in steps_with_instances:
            key = make_key(step, instance_id)
            key_to_step[key] = (step, instance_id)
            in_degree[key] = 0
        
        # Build edges based on tag dependencies within this segment
        # First, collect all output tags in this segment
        segment_output_tags = {}  # tag -> [(step, instance_id), ...]
        for step, instance_id in steps_with_instances:
            for tag in step.get_output_tags():
                if tag not in segment_output_tags:
                    segment_output_tags[tag] = []
                segment_output_tags[tag].append((step, instance_id))
        
        # Now build dependency edges
        for step, instance_id in steps_with_instances:
            consumer_key = make_key(step, instance_id)
            
            # Check what tags this step depends on
            for tag in step.get_dependencies():
                # Find producers of this tag within the segment
                producers = segment_output_tags.get(tag, [])
                for prod_step, prod_instance_id in producers:
                    # A step cannot depend on itself
                    if prod_step.id == step.id and prod_instance_id == instance_id:
                        continue
                    
                    producer_key = make_key(prod_step, prod_instance_id)
                    
                    # Add edge: producer -> consumer
                    if producer_key not in graph[consumer_key]:
                        graph[consumer_key].append(producer_key)
                        reverse_graph[producer_key].append(consumer_key)
                        in_degree[consumer_key] += 1
        
        # Kahn's algorithm with grouping by step name
        # Start with nodes that have no dependencies
        queue = deque()
        for key in in_degree:
            if in_degree[key] == 0:
                queue.append(key)

        # Group steps by step name for batching similar steps together
        result = []
        step_name_queues = defaultdict(list)  # step_name -> [keys]

        # Distribute initial nodes to step-name-specific queues
        # Maintain original order within each step name group
        while queue:
            key = queue.popleft()
            step, instance_id = key_to_step[key]
            step_name_queues[step.name].append(key)

        # Get ordered list of step names for processing
        # Sort by first occurrence in the original list for deterministic order
        original_order = {step.name: idx for idx, (step, _) in enumerate(steps_with_instances)}
        ordered_step_names = sorted(step_name_queues.keys(), key=lambda n: original_order.get(n, 999))

        while any(step_name_queues.values()):
            # Process steps by name, grouping same steps together
            found_work = True
            while found_work:
                found_work = False
                for step_name in ordered_step_names:
                    if step_name_queues[step_name]:
                        key = step_name_queues[step_name].pop(0)
                        found_work = True

                        step, inst_id = key_to_step[key]
                        step.order = next(global_order_counter)
                        result.append((step, inst_id))

                        # Reduce in-degree for dependents
                        for dependent_key in reverse_graph[key]:
                            in_degree[dependent_key] -= 1
                            if in_degree[dependent_key] == 0:
                                dep_step, dep_instance_id = key_to_step[dependent_key]
                                # Add to the queue based on step name
                                step_name_queues[dep_step.name].append(dependent_key)
                        break
            
            # Re-sort step names to maintain order as new steps become available
            ordered_step_names = sorted(step_name_queues.keys(), key=lambda n: original_order.get(n, 999))
        
        # Check for cycles
        if len(result) != len(steps_with_instances):
            # Find nodes involved in cycle
            remaining = [key for key in in_degree if in_degree[key] > 0]
            cycle_info = [key_to_step[key] for key in remaining[:5]]  # Show first 5
            raise CycleDetectedError(
                f"Circular dependency detected in segment with {len(remaining)} steps. "
                f"Example steps in cycle: {cycle_info}"
            )
        
        return result

    def _add_auto_steps_to_plan(
            self,
            plan: list[PlanItem],
            block_name: str,
            global_order_counter: itertools.count
    ) -> list[PlanItem]:
        """
        Phase 5: Add start_block and end_block session steps around each block.
        
        Args:
            plan: Current plan items for this block
            block_name: Name of the block
            global_order_counter: Counter for order indices
            
        Returns:
            Plan with auto steps added
        """
        from ..chips.publish_steps.common.edge_step import StartBlockStep, EndBlockStep
        
        result = []
        
        # Get all instances for this block
        instances = list(self.session.iter_instances())
        
        # Find a block to use for context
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
            # Create a synthetic block for auto steps
            block = Block(name=block_name, steps=[])
        
        # Add start_block
        start_step = self._create_auto_step(StartBlockStep, order=next(global_order_counter))
        result.append((start_step, instances, block))
        
        # Add existing plan items
        result.extend(plan)
        
        # Add end_block
        end_step = self._create_auto_step(EndBlockStep, order=next(global_order_counter))
        result.append((end_step, instances, block))
        
        return result

    def _validate_global_dependencies(
            self,
            plan: PlanType,
            tag_producers: dict[str, list],
            tag_consumers: dict[str, list]
    ) -> None:
        """
        Phase 6: Validate that all tag dependencies can be satisfied.

        Checks:
        1. Every consumed tag has at least one producer
        2. All producers come before consumers in the plan

        Args:
            plan: The execution plan
            tag_producers: Tag producer registry
            tag_consumers: Tag consumer registry

        Raises:
            DependencyError: If dependency cannot be satisfied
        """
        # Build a map of (step_name, instance_id) -> position in plan
        step_positions = {}
        for idx, (step, instances, block) in enumerate(plan):
            for inst in instances:
                key = (step.name, inst.id)
                step_positions[key] = idx

        # Check each consumer
        for tag, consumers in tag_consumers.items():
            producers = tag_producers.get(tag, [])

            if not producers:
                # No producer found for this tag
                consumer_info = consumers[0] if consumers else None
                if consumer_info:
                    instance_id, step, block_name = consumer_info
                    raise DependencyError(
                        f"Step '{step.name}' in block '{block_name}' requires tag '{tag}' "
                        f"but no producer found in any instance"
                    )

            # Check ordering: all producers must come before all consumers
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

            # Validate ordering
            if producer_positions and consumer_positions:
                max_producer_pos = max(producer_positions)
                min_consumer_pos = min(consumer_positions)

                if max_producer_pos >= min_consumer_pos:
                    raise DependencyError(
                        f"Dependency violation: tag '{tag}' is consumed before it's produced. "
                        f"Producer at position {max_producer_pos}, consumer at {min_consumer_pos}"
                    )

    def _assign_order_indices(self, plan: PlanType) -> None:
        """
        Phase 7: Assign sequential order indices to all steps in the plan.
        
        Args:
            plan: The execution plan (modified in place)
        """
        for idx, (step, instances, block) in enumerate(plan):
            step.order = idx
            # Also ensure step has an id for state tracking
            if not step.id:
                step.id = f"step_{idx}"

    def build_execution_plan(self) -> PlanType:
        """
        Build the complete execution plan from all instances.
        
        Algorithm:
        1. Get ordered list of unique block names
        2. Group steps by block and instance
        3. Build global tag registry
        4. For each block, sort steps respecting dependencies
        5. Add auto steps (start_block, end_block)
        6. Validate global dependencies
        7. Assign order indices
        
        Returns:
            List of (step, [instances], block) tuples
            
        Raises:
            CycleDetectedError: Circular dependency detected
            DependencyError: Required tag not found or ordering violation
        """
        # Phase 1: Get ordered block names
        ordered_block_names = self._get_ordered_block_names()
        logger.debug(f"Ordered block names: {ordered_block_names}")
        
        # Phase 2: Group steps by block
        block_steps_map = self._group_steps_by_block()
        
        # Phase 3: Build tag registry
        tag_producers, tag_consumers = self._build_tag_registry(block_steps_map)
        logger.debug(f"Tag producers: {dict(tag_producers)}")
        logger.debug(f"Tag consumers: {dict(tag_consumers)}")
        
        # Phase 4-5: Build plan for each block
        full_plan: PlanType = []
        order_counter = itertools.count()
        
        for block_name in ordered_block_names:
            logger.debug(f"Building plan for block: {block_name}")
            
            instance_steps = block_steps_map.get(block_name, {})
            
            # Sort steps within this block
            block_plan = self._sort_block_steps(
                block_name,
                instance_steps,
                tag_producers,
                order_counter
            )
            
            # Add auto steps
            block_plan_with_autos = self._add_auto_steps_to_plan(
                block_plan,
                block_name,
                order_counter
            )
            
            full_plan.extend(block_plan_with_autos)
        
        # Phase 6: Validate dependencies
        self._validate_global_dependencies(full_plan, tag_producers, tag_consumers)
        
        # Phase 7: Assign order indices (already done during construction, but ensure consistency)
        self._assign_order_indices(full_plan)
        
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
        print("=== EXECUTION PLAN ".ljust(80, '='))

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
