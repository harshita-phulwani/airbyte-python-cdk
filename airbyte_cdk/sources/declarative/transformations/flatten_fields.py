#
# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
#

from dataclasses import dataclass
from typing import Any, Dict, Optional

from airbyte_cdk.sources.declarative.transformations import RecordTransformation
from airbyte_cdk.sources.types import Config, StreamSlice, StreamState


@dataclass
class FlattenFields(RecordTransformation):
    flatten_lists: bool = True

    def transform(
        self,
        record: Dict[str, Any],
        config: Optional[Config] = None,
        stream_state: Optional[StreamState] = None,
        stream_slice: Optional[StreamSlice] = None,
    ) -> None:
        transformed_record = self.flatten_record(record)
        record.clear()
        record.update(transformed_record)

    def flatten_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        stack: list[tuple[Any, str, tuple[str, ...]]] = [(record, "_", ())]
        # Root leaves keep their original names even when they are visited last.
        root_keys = {
            key
            for key, value in record.items()
            if not isinstance(value, dict) and not (self.flatten_lists and isinstance(value, list))
        }
        transformed_record: Dict[str, Any] = {}
        force_with_parent_name = False

        while stack:
            current_record, parent_key, path = stack.pop()

            if isinstance(current_record, dict):
                for current_key, value in current_record.items():
                    new_key = (
                        f"{parent_key}.{current_key}"
                        if (current_key in transformed_record or force_with_parent_name)
                        else current_key
                    )
                    stack.append((value, new_key, (*path, current_key)))

            elif isinstance(current_record, list) and self.flatten_lists:
                for i, item in enumerate(current_record):
                    force_with_parent_name = True
                    stack.append((item, f"{parent_key}.{i}", (*path, str(i))))

            else:
                if len(path) > 1 and (
                    parent_key in transformed_record or parent_key in root_keys
                ):
                    # A name can become occupied between pushing and popping a
                    # leaf. Qualify it with progressively more of its path.
                    for depth in range(2, len(path) + 1):
                        parent_key = ".".join(path[-depth:])
                        if parent_key not in transformed_record and parent_key not in root_keys:
                            break
                    else:
                        # Literal dotted keys can collide even with a full path.
                        # Do not silently overwrite a value in that case.
                        raise ValueError(
                            f"Cannot flatten record without a key collision: {parent_key}"
                        )
                transformed_record[parent_key] = current_record

        return transformed_record
