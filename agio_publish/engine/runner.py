"""
Runner for engine2.

Main components:
- Runner2: Orchestrates execution, builds the plan
- Execution plan: Flat sequence of (step, instances, block) tuples
"""
from __future__ import annotations

import itertools
import logging
from collections import defaultdict, deque
from functools import cached_property
from typing import TypeAlias

from agio_pipe.publish.instance import PublishInstance
from agio_pipe.publish.publish_session import PublishSession

from .block import Block, SkipStepException
from .context import ExecutionContext
from .step import Step, StepType
from .exceptions import (
    PublishProcessingError,
    CycleDetectedError,
    BlockOrderError,
    StepOrderError,
    RunnerSuspendedError,
)

logger = logging.getLogger(__name__)

# Type aliases
PlanItem: TypeAlias = tuple[Step, list[PublishInstance], Block]
PlanType: TypeAlias = list[PlanItem]
StepKeyItem: TypeAlias = tuple[PublishInstance, Step, Block]
StepsByKey: TypeAlias = dict[str, list[StepKeyItem]]
ConstraintGraph: TypeAlias = dict[str, list[str]]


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

                # Assign IDs to steps
                for i, step in enumerate(block.steps):
                    block_data['steps'][i]['id'] = step.id

                block_map[instance.id].append(block)

        return dict(block_map)

    # ==================== Block Order Resolution ====================

    def _collect_block_constraints(self) -> tuple[set, dict]:
        """
        Collect all blocks and their ordering constraints from all product types.

        Returns:
            Tuple of (all_block_names, constraints_dict)
            constraints_dict maps block_name -> set of blocks that must come after it
        """
        all_blocks = set()
        constraints = defaultdict(set)

        for instance in self.session.iter_instances():
            instance_config = instance.product.type.get_config()
            block_names = [b['name'] for b in instance_config['blocks']]

            # Add all blocks
            for name in block_names:
                all_blocks.add(name)

            # Add ordering constraints: block[i] must come before block[i+1]
            for i in range(len(block_names) - 1):
                before = block_names[i]
                after = block_names[i + 1]
                constraints[before].add(after)

        return all_blocks, constraints

    def _topological_sort_blocks(
            self,
            all_blocks: set,
            constraints: dict
    ) -> list[str]:
        """
        Sort blocks using Kahn's algorithm with alphabetical tie-breaking.

        Args:
            all_blocks: Set of all block names
            constraints: Dict mapping block -> set of blocks that must come after

        Returns:
            List of block names in execution order

        Raises:
            CycleDetectedError: If a cycle is detected in block dependencies
        """
        # Calculate in-degrees
        in_degree = {b: 0 for b in all_blocks}
        for before_list in constraints.values():
            for after in before_list:
                in_degree[after] += 1

        # Start with blocks that have no prerequisites (sorted for determinism)
        queue = deque(sorted([b for b in all_blocks if in_degree[b] == 0]))
        result = []

        while queue:
            current = queue.popleft()
            result.append(current)

            # Process blocks that depend on current
            for after in sorted(constraints[current]):
                in_degree[after] -= 1
                if in_degree[after] == 0:
                    # Insert in sorted position for deterministic order
                    inserted = False
                    for i, item in enumerate(queue):
                        if after < item:
                            queue.insert(i, after)
                            inserted = True
                            break
                    if not inserted:
                        queue.append(after)

        if len(result) != len(all_blocks):
            remaining = all_blocks - set(result)
            raise CycleDetectedError(
                f"Cycle detected in block dependencies. Conflicting blocks: {remaining}"
            )

        return result

    def _get_global_block_order(self) -> list[str]:
        """
        Get the global execution order for all blocks.

        Returns:
            List of block names in execution order
        """
        all_blocks, constraints = self._collect_block_constraints()
        return self._topological_sort_blocks(all_blocks, constraints)

    # ==================== Step Graph Building ====================

    def _get_step_node_id(
            self,
            instance: PublishInstance,
            step: Step,
            block: Block,
            step_index: int
    ) -> str:
        """
        Generate a unique key for a step node.

        Session steps with the same name in the same block share a key.
        Instance steps have unique keys per instance.
        """
        if step.is_session_step:
            # Session steps share a key across instances
            return f"session:{block.name}:{step.name}:{step_index}"
        else:
            # Instance steps are unique per instance
            return f"instance:{instance.name}:{block.name}:{step.name}:{step.id}"

    def _build_step_graph(
            self,
            block_name: str,
            instance_blocks: dict[str, Block]
    ) -> tuple[dict, dict, list]:
        """
        Build a dependency graph for steps within a block.

        Args:
            block_name: Name of the block
            instance_blocks: Dict mapping instance_name to Block

        Returns:
            Tuple of (constraints, steps_by_key, all_keys)
        """
        steps_by_key = defaultdict(list)
        constraints = defaultdict(set)

        # First pass: collect all step nodes
        for inst_name, block in instance_blocks.items():
            instance = self.session.get_instance_by_name(inst_name)

            for step_idx, step in enumerate(block.steps):
                key = self._get_step_node_id(instance, step, block, step_idx)
                steps_by_key[key].append((instance, step, block, step_idx))

        # Second pass: build constraints
        for inst_name, block in instance_blocks.items():
            instance = self.session.get_instance_by_name(inst_name)

            # Constraint 1: Sequential order within block
            prev_key = None
            session_step_keys = []  # Track session steps for synchronization

            for step_idx, step in enumerate(block.steps):
                curr_key = self._get_step_node_id(instance, step, block, step_idx)

                # Add sequential constraint
                if prev_key is not None and prev_key != curr_key:
                    constraints[curr_key].add(prev_key)

                # Session step synchronization:
                # All instance steps before a session step must complete first
                if step.is_session_step:
                    # This session step depends on all previous instance steps
                    for sess_key in session_step_keys:
                        constraints[curr_key].add(sess_key)
                    session_step_keys = []
                else:
                    # Track instance steps until next session step
                    session_step_keys.append(curr_key)

                prev_key = curr_key

            # After last session step, remaining instance steps can continue
            # but they already have sequential constraints

            # Constraint 2: depends_on from step options
            for step_idx, step in enumerate(block.steps):
                deps = step.get_dependencies()
                if deps:
                    logger.debug(f"Step {step.name} has dependencies: {deps}")
                for dep in deps:
                    # Case-insensitive instance lookup
                    dep_inst = self.session.get_instance_by_name(dep.instance)
                    if not dep_inst:
                        # Try case-insensitive search
                        for inst in self.session.iter_instances():
                            if inst.name.lower() == dep.instance.lower():
                                dep_inst = inst
                                break

                    if not dep_inst:
                        logger.warning(f"Dependency instance {dep.instance} not found")
                        continue

                    # Case-insensitive block lookup
                    dep_block_name = None
                    for block_key in instance_blocks:
                        if block_key.lower() == dep_inst.name.lower():
                            dep_block_name = block_key
                            break

                    if dep_block_name:
                        dep_block = instance_blocks[dep_block_name]
                        
                        # Check if label is specified in dependency
                        dep_label = dep.label if hasattr(dep, 'label') else None
                        
                        if dep_label:
                            # Find step by label (label can be in step's labels list)
                            dep_step = None
                            for s in dep_block.steps:
                                if dep_label in (s.labels or []):
                                    dep_step = s
                                    break
                            
                            if not dep_step:
                                from .exceptions import PublishProcessingError
                                raise PublishProcessingError(
                                    f"Dependency label '{dep_label}' not found in block '{dep_block.name}' "
                                    f"(instance: {dep_inst.name}, step name: {dep.step}). "
                                    f"Available labels: {[lbl for s in dep_block.steps for lbl in (s.labels or [])]}"
                                )
                        else:
                            # No label: find all steps by name and check for ambiguity
                            matching_steps = dep_block.find_all_steps(dep.step)
                            
                            if len(matching_steps) == 0:
                                logger.warning(f"Dependency step {dep.step} not found in block {dep_block.name}")
                                continue
                            elif len(matching_steps) > 1:
                                # Multiple steps found - this is an error without label
                                from .exceptions import PublishProcessingError
                                raise PublishProcessingError(
                                    f"Ambiguous dependency: found {len(matching_steps)} steps named '{dep.step}' "
                                    f"in block '{dep_block.name}' (instance: {dep_inst.name}). "
                                    f"Please specify 'label' in depends_on to identify the correct step."
                                )
                            else:
                                dep_step = matching_steps[0]

                        if dep_step:
                            curr_key = self._get_step_node_id(
                                instance, step, block, step_idx
                            )
                            dep_key = self._get_step_node_id(
                                dep_inst, dep_step, dep_block, 0
                            )

                            if dep_key != curr_key:
                                constraints[curr_key].add(dep_key)
                                logger.debug(f"  Added constraint: {curr_key} depends on {dep_key}")
                    else:
                        logger.debug(f"Dependency instance {dep.instance} not in current block {block_name}")

        return dict(constraints), steps_by_key, list(steps_by_key.keys())

    def _topological_sort_steps(
            self,
            constraints: dict,
            steps_by_key: dict,
            all_keys: list
    ) -> list:
        """
        Sort steps using Kahn's algorithm.

        Args:
            constraints: Dict mapping key -> set of keys that must come after
            steps_by_key: Dict mapping key -> list of (instance, step, block, idx)
            all_keys: List of all step keys

        Returns:
            List of step keys in execution order

        Raises:
            StepOrderError: If a cycle is detected
        """
        # Calculate in-degrees properly
        in_degree = {k: 0 for k in all_keys}
        for after, befores in constraints.items():
            if after not in in_degree:
                continue
            for before in befores:
                if before in in_degree:
                    in_degree[after] += 1

        logger.debug(f"Topological sort: {len(all_keys)} keys, constraints: {sum(len(v) for v in constraints.values())}")
        logger.debug(f"Initial in-degrees: {[(k, v) for k, v in in_degree.items() if v > 0]}")

        # Start with keys that have no prerequisites
        queue = deque([k for k in all_keys if in_degree[k] == 0])
        result = []
        processed = set()

        while queue:
            current = queue.popleft()
            if current in processed:
                continue

            processed.add(current)
            result.append(current)

            # Find keys that depend on current (current is in their befores list)
            for after, befores in constraints.items():
                if current in befores and after not in processed:
                    in_degree[after] -= 1
                    if in_degree[after] == 0:
                        queue.append(after)

        if len(result) != len(all_keys):
            unprocessed = set(all_keys) - processed
            
            # Collect conflicting step names
            bad_steps = set()
            for k in unprocessed:
                if k in steps_by_key:
                    for _, step, _, _ in steps_by_key[k]:
                        bad_steps.add(step.name)
            
            sample_key = next(iter(steps_by_key.values()))
            sample_block = sample_key[0][2]
            
            raise PublishProcessingError(
                f"Cycle detected or strict sequence violation in block '{sample_block.name}'. "
                f"Conflicting steps: {list(bad_steps)}. "
                f"Unprocessed keys: {unprocessed}"
            )

        return result

    # ==================== Execution Plan Building ====================

    def _get_instance_blocks(self, block_name: str) -> dict[str, Block]:
        """Get blocks with the given name from all instances."""
        result = {}

        for inst in self.session.iter_instances():
            blocks = self._blocks_map.get(inst.id, [])
            for block in blocks:
                if block.name == block_name:
                    result[inst.name] = block

        return result

    def _create_auto_step(
            self,
            step_class,
            order: int
    ) -> Step:
        """Create or restore an auto-generated step (start/end block)."""
        step_id = self._get_id_from_plan(order)
        step = Step.for_class(step_class, order=order, id=step_id)
        return step

    def _build_block_plan(
            self,
            block_name: str,
            order_counter: itertools.count
    ) -> list[PlanItem]:
        """
        Build the execution plan for a single block.

        Args:
            block_name: Name of the block
            order_counter: Counter for step ordering

        Returns:
            List of (step, instances, block) tuples
        """
        plan_items = []
        instance_blocks = self._get_instance_blocks(block_name)

        if not instance_blocks:
            return plan_items

        # Validate: check for duplicate labels within each instance's block
        for inst_name, block in instance_blocks.items():
            label_to_steps = {}  # label -> list of (step_name, step_index)
            for idx, step in enumerate(block.steps):
                for lbl in (step.labels or []):
                    if lbl not in label_to_steps:
                        label_to_steps[lbl] = []
                    label_to_steps[lbl].append((step.name, idx))
            
            # Check for duplicates
            for lbl, step_list in label_to_steps.items():
                if len(step_list) > 1:
                    from .exceptions import PublishProcessingError
                    step_info = ", ".join([f"'{name}' (index {idx})" for name, idx in step_list])
                    raise PublishProcessingError(
                        f"Duplicate label '{lbl}' found in block '{block_name}' "
                        f"(instance: {inst_name}). Steps with this label: {step_info}. "
                        f"Labels must be unique within an instance's block."
                    )

        ref_block = next(iter(instance_blocks.values()))
        all_instances = list(self.session.iter_instances())

        # Add start block step
        start_step = self._create_auto_step(
            self._get_edge_step_class('StartBlockStep'),
            next(order_counter)
        )
        plan_items.append((start_step, all_instances, ref_block))

        # Build step graph and sort
        constraints, steps_by_key, all_keys = self._build_step_graph(
            block_name, instance_blocks
        )
        sorted_keys = self._topological_sort_steps(
            constraints, steps_by_key, all_keys
        )

        # Convert to plan items
        for key in sorted_keys:
            step_data = steps_by_key[key]
            if not step_data:
                continue

            # Get step info from first entry
            instance, step, block, step_idx = step_data[0]

            # Determine which instances have this step
            if step.is_session_step:
                # Session step: all instances that have this block
                step_instances = [
                    self.session.get_instance_by_name(inst_name)
                    for inst_name in instance_blocks.keys()
                ]
            else:
                # Instance step: only the specific instance
                step_instances = [instance]

            # Set order
            step.order = next(order_counter)
            step.block_order = step_idx

            plan_items.append((step, step_instances, block))

        # Add end block step
        end_step = self._create_auto_step(
            self._get_edge_step_class('EndBlockStep'),
            next(order_counter)
        )
        plan_items.append((end_step, all_instances, ref_block))

        return plan_items

    def _get_edge_step_class(self, name: str):
        """Get edge step class by name."""
        from ..chips.publish_steps.common import edge_step
        return getattr(edge_step, name)

    def _store_plan_order(self, plan: PlanType) -> None:
        """Store plan order in context for resumption support."""
        for step, instances, block in plan:
            step_data = {
                'id': step.id,
                'name': step.name,
            }
            self.ctx.set_step_value(step, **step_data)

    def _get_id_from_plan(self, step_order: int) -> str | None:
        """Restore step ID from saved plan if available."""
        saved_step = self.session.get_value('running_plan', {}).get(str(step_order))
        if saved_step:
            return saved_step['id']
        return None

    def build_execution_plan(self) -> PlanType:
        """
        Build the complete execution plan.

        Returns:
            List of (step, instances, block) tuples in execution order
        """
        plan: PlanType = []
        order_counter = itertools.count(1)

        # Get global block order
        block_order = self._get_global_block_order()

        for block_name in block_order:
            block_plan = self._build_block_plan(block_name, order_counter)
            plan.extend(block_plan)

        # Store order metadata
        self._store_plan_order(plan)

        return plan

    # ==================== Execution ====================

    def run(self, dry_run: bool = False, reset: bool = False, **kwargs) -> None:
        """
        Execute the plan.

        Args:
            dry_run: If True, only print the plan without executing
            reset: If True, reset step statuses before running
            **kwargs: Additional arguments passed to step executors
        """
        plan = self.build_execution_plan()

        if dry_run:
            self.session.set_dry_run(True)
            self._print_execution_plan(plan, self.ctx)
            return

        if reset:
            self.ctx.reset()

        for step, instances, block in plan:
            # Skip completed steps
            if self.ctx.is_step_success(step):
                logger.debug('Skip done step #%s %s', step.order, step)
                continue

            logger.debug('Run step #%s %s', step.order, step)

            if step.is_session_step:
                # Session step: execute once for all instances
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
                # Instance step: execute per instance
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

    # ==================== Visualization ====================

    def _print_execution_plan(
            self,
            plan: PlanType,
            context: ExecutionContext = None
    ) -> None:
        """Print the execution plan to stdout."""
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
                dep_strs = [f"{dep.instance}.{dep.step}" for dep in deps]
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

    def find_step_for_instance(
            self,
            instance: PublishInstance,
            block_name: str,
            step_name: str
    ) -> tuple[Block, Step] | tuple[None, None]:
        """Find a step for a specific instance."""
        for block in self._blocks_map.get(instance.id, []):
            if block.name == block_name:
                step = block.find_step(step_name)
                if step is not None:
                    return block, step
        raise NameError(
            f"Step '{step_name}' not found in block '{block_name}'"
        )
