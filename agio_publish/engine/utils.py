from dataclasses import dataclass, field
from typing import Any


@dataclass
class StepOutput:
    step_name: str
    step_id: str
    data: list[Any]
    tags: list[str] = field(default_factory=list)

    def __eq__(self, other):
        return (self.step_name == other.step_name
                and self.step_id == other.step_id
                and self.tags == other.tags)

    def __hash__(self):
        return hash((self.step_name, self.step_id, str(tuple(sorted(self.tags)))))

    def to_dict(self):
        return {
            'step_name': self.step_name,
            'step_id': self.step_id,
            'data': self.data,
            'tags': self.tags
        }