"""
Graph visualization for engine2.

Provides functions to visualize:
- Block execution order
- Step dependencies within blocks
- Instance vs Session step flow
"""
from __future__ import annotations

import logging
from collections import defaultdict
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .runner import Runner2, PlanType
    from .block import Block

logger = logging.getLogger(__name__)


class GraphVisualizer:
    """
    Visualizes execution plans as text-based or image graphs.
    
    Supports:
    - ASCII/Unicode text graphs for terminal output
    - Graphviz DOT format for image generation
    """
    
    # Unicode box-drawing characters
    BOX = {
        'h': '─',
        'v': '│',
        'tl': '┌',
        'tr': '┐',
        'bl': '└',
        'br': '┘',
        'lt': '├',
        'rt': '┤',
        'tt': '┬',
        'bt': '┴',
        'cross': '┼',
        'arrow': '→',
    }
    
    # ASCII fallback
    BOX_ASCII = {
        'h': '-',
        'v': '|',
        'tl': '+',
        'tr': '+',
        'bl': '+',
        'br': '+',
        'lt': '+',
        'rt': '+',
        'tt': '+',
        'bt': '+',
        'cross': '+',
        'arrow': '->',
    }

    def __init__(self, use_unicode: bool = True):
        """
        Initialize visualizer.
        
        Args:
            use_unicode: Use Unicode box-drawing characters (or ASCII fallback)
        """
        self.box = self.BOX if use_unicode else self.BOX_ASCII

    def visualize_plan(self, plan: PlanType, title: str = "Execution Plan") -> str:
        """
        Create a text visualization of the execution plan.
        
        Args:
            plan: Execution plan (list of (step, instances, block) tuples)
            title: Title for the visualization
            
        Returns:
            String representation of the graph
        """
        lines = []
        lines.append(f"╔{'═' * 78}╗")
        lines.append(f"║ {title.center(76)} ║")
        lines.append(f"╚{'═' * 78}╝")
        lines.append("")
        
        current_block = None
        step_num = 0
        
        for step, instances, block in plan:
            if block.name != current_block:
                if current_block is not None:
                    lines.append("")
                current_block = block.name
                lines.append(f"┌{'─' * 76}┐")
                lines.append(f"│ BLOCK: {block.name.center(66)} │")
                lines.append(f"└{'─' * 76}┘")
            
            step_num += 1
            step_type = "SESSION" if step.is_session_step else "INSTANCE"
            inst_list = ", ".join(i.name for i in instances)
            
            # Format step line
            step_line = f"  [{step_num:03d}] {step.name:<20} ({step_type:<8})"
            lines.append(f"│ {step_line:<76} │")
            
            # Format instances
            inst_line = f"        └─> Instances: {inst_list}"
            if len(inst_line) > 76:
                inst_line = inst_line[:73] + "..."
            lines.append(f"│ {inst_line:<76} │")
            
            # Show dependencies
            deps = step.get_dependencies()
            if deps:
                dep_strs = [str(d) for d in deps]
                dep_line = f"        └─> Depends: {', '.join(dep_strs)}"
                if len(dep_line) > 76:
                    dep_line = dep_line[:73] + "..."
                lines.append(f"│ {dep_line:<76} │")
        
        lines.append("")
        lines.append(f"Total steps: {step_num}")
        
        return "\n".join(lines)

    def visualize_block_flow(
        self,
        block: Block,
        block_name: str = None
    ) -> str:
        """
        Visualize the flow of steps within a block.
        
        Shows how instance steps and session steps are interleaved.
        
        Args:
            block: Block to visualize
            block_name: Optional override for block name
            
        Returns:
            String representation of the flow
        """
        lines = []
        name = block_name or block.name
        
        lines.append(f"╔{'═' * 60}╗")
        lines.append(f"║ BLOCK FLOW: {name.center(45)} ║")
        lines.append(f"╚{'═' * 60}╝")
        lines.append("")
        
        # Group steps by type
        session_steps = []
        instance_steps = []
        
        for i, step in enumerate(block.steps):
            if step.is_session_step:
                session_steps.append((i, step))
            else:
                instance_steps.append((i, step))
        
        # Draw flow
        lines.append("Execution Flow:")
        lines.append("")
        
        prev_was_session = False
        
        for i, step in enumerate(block.steps):
            step_type = "S" if step.is_session_step else "I"
            
            # Draw connector
            if i > 0:
                if step.is_session_step and not prev_was_session:
                    # Session step after instance steps - synchronization point
                    lines.append(f"    {self.box['v']}")
                    lines.append(f"    {self.box['lt']}{self.box['h'] * 10} SYNC POINT {self.box['h'] * 10}{self.box['rt']}")
                    lines.append(f"    {self.box['v']}")
                else:
                    lines.append(f"    {self.box['v']}")
            
            # Draw step box
            step_box = f"[{step_type}] {step.name}"
            lines.append(f"    {self.box['tl']}{self.box['h'] * (len(step_box) + 2)}{self.box['tr']}")
            lines.append(f"    {self.box['v']} {step_box} {self.box['v']}")
            lines.append(f"    {self.box['bl']}{self.box['h'] * (len(step_box) + 2)}{self.box['br']}")
            
            prev_was_session = step.is_session_step
        
        lines.append("")
        lines.append(f"Legend: [S] = Session Step, [I] = Instance Step")
        lines.append(f"Total: {len(block.steps)} steps ({len(session_steps)} session, {len(instance_steps)} instance)")
        
        return "\n".join(lines)

    def visualize_dependencies(
        self,
        plan: PlanType,
        show_instances: bool = True
    ) -> str:
        """
        Visualize step dependencies as a directed graph.
        
        Args:
            plan: Execution plan
            show_instances: Whether to show instance information
            
        Returns:
            String representation of the dependency graph
        """
        lines = []
        lines.append("Dependency Graph:")
        lines.append("")
        
        # Build dependency map
        step_deps = {}
        step_info = {}
        
        for step, instances, block in plan:
            key = f"{block.name}.{step.name}"
            step_info[key] = {
                'step': step,
                'instances': instances,
                'block': block,
            }
            deps = step.get_dependencies()
            if deps:
                step_deps[key] = [f"{d.instance}.{d.step}" for d in deps]
        
        # Print nodes with dependencies
        for key, info in step_info.items():
            step = info['step']
            step_type = "S" if step.is_session_step else "I"
            
            node_line = f"  ○ {key} [{step_type}]"
            lines.append(node_line)
            
            if key in step_deps:
                for dep in step_deps[key]:
                    lines.append(f"      ↑")
                    lines.append(f"      └── {dep}")
            
            if show_instances:
                inst_names = [i.name for i in info['instances']]
                lines.append(f"      Instances: {', '.join(inst_names)}")
            
            lines.append("")
        
        return "\n".join(lines)

    def generate_dot(
        self,
        plan: PlanType,
        output_path: str = None
    ) -> str:
        """
        Generate Graphviz DOT format for the execution plan.
        
        Args:
            plan: Execution plan
            output_path: Optional path to write the DOT file
            
        Returns:
            DOT format string
        """
        lines = []
        lines.append("digraph ExecutionPlan {")
        lines.append("  rankdir=TB;")
        lines.append("  node [shape=box, style=filled];")
        lines.append("")
        
        # Track blocks for subgraphs
        blocks = defaultdict(list)
        for step, instances, block in plan:
            blocks[block.name].append((step, instances))
        
        # Create subgraphs for each block
        for block_name, steps in blocks.items():
            safe_name = block_name.replace("-", "_")
            lines.append(f"  subgraph cluster_{safe_name} {{")
            lines.append(f'    label="{block_name}";')
            lines.append("    style=filled;")
            lines.append("    color=lightgrey;")
            lines.append("")
            
            prev_node = None
            for step, instances in steps:
                node_id = f"{safe_name}_{step.name}_{step.order}"
                step_type = "session" if step.is_session_step else "instance"
                color = "lightblue" if step.is_session_step else "lightgreen"
                inst_names = ", ".join(i.name for i in instances)
                label = f"{step.name}\\n({step_type})\\n[{inst_names}]"
                
                lines.append(f'    {node_id} [label="{label}", fillcolor={color}];')
                
                if prev_node:
                    lines.append(f"    {prev_node} -> {node_id};")
                
                prev_node = node_id
            
            lines.append("  }")
            lines.append("")
        
        # Add cross-block dependencies
        for step, instances, block in plan:
            deps = step.get_dependencies()
            if deps:
                safe_block = block.name.replace("-", "_")
                node_id = f"{safe_block}_{step.name}_{step.order}"

                for dep in deps:
                    # Find the source node
                    # Support both: by step name or by label
                    for s, _, b in plan:
                        if b.name != dep.instance:
                            continue
                        
                        # Match by step name or by label
                        matched = False
                        if dep.step and s.name == dep.step:
                            # If label is also specified, check it matches
                            if dep.label:
                                if dep.label in (s.labels or []):
                                    matched = True
                            else:
                                matched = True
                        elif dep.label and dep.label in (s.labels or []):
                            # Label-only match: take the last matching step
                            matched = True
                        
                        if matched:
                            safe_src_block = b.name.replace("-", "_")
                            src_id = f"{safe_src_block}_{s.name}_{s.order}"
                            lines.append(f"  {src_id} -> {node_id} [style=dashed, color=red];")
                            break
        
        lines.append("}")
        
        dot_content = "\n".join(lines)
        
        if output_path:
            with open(output_path, 'w') as f:
                f.write(dot_content)
            logger.info(f"DOT file written to {output_path}")
        
        return dot_content

    def visualize_merge_points(
        self,
        plan: PlanType
    ) -> str:
        """
        Visualize where execution paths merge (session steps) and diverge.
        
        Args:
            plan: Execution plan
            
        Returns:
            String visualization showing merge/diverge points
        """
        lines = []
        lines.append("Execution Path Merge/Diverge Analysis:")
        lines.append("=" * 60)
        lines.append("")
        
        current_block = None
        instance_paths = defaultdict(list)  # Track per-instance execution
        
        for step, instances, block in plan:
            if block.name != current_block:
                if current_block is not None:
                    lines.append("")
                current_block = block.name
                lines.append(f"Block: {block.name}")
                lines.append("-" * 40)
            
            if step.is_session_step:
                # Merge point
                inst_names = [i.name for i in instances]
                lines.append(f"  [MERGE] {step.name}")
                lines.append(f"          Instances: {', '.join(inst_names)}")
                lines.append(f"          ↓ All instances synchronize here")
            else:
                # Diverge point (instance step)
                for inst in instances:
                    lines.append(f"  [{inst.name}] {step.name}")
        
        lines.append("")
        lines.append("=" * 60)
        lines.append("Legend:")
        lines.append("  [MERGE] = Session step (all instances execute together)")
        lines.append("  [name]  = Instance step (executed per instance)")
        
        return "\n".join(lines)


def visualize_plan(plan: PlanType, title: str = "Execution Plan") -> str:
    """Convenience function to visualize a plan."""
    visualizer = GraphVisualizer()
    return visualizer.visualize_plan(plan, title)


def visualize_block_flow(block: Block, block_name: str = None) -> str:
    """Convenience function to visualize block flow."""
    visualizer = GraphVisualizer()
    return visualizer.visualize_block_flow(block, block_name)


def generate_dot(plan: PlanType, output_path: str = None) -> str:
    """Convenience function to generate DOT format."""
    visualizer = GraphVisualizer()
    return visualizer.generate_dot(plan, output_path)
