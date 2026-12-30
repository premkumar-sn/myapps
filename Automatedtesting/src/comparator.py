import json
import csv
from typing import Any, Dict, List, Tuple, Union

class SourceTargetComparator:
    """
    Comparator utility to validate source versus target datasets/files,
    handling differences, nested structures, legacy/blank optional fields,
    and matching criteria.
    """

    def __init__(self, tolerance: float = 1e-9):
        self.tolerance = tolerance

    def compare_dicts(self, source: Dict[str, Any], target: Dict[str, Any]) -> Dict[str, Any]:
        """
        Compare two dictionaries, reporting discrepancies, missing keys, and value mismatches.
        Treats blank/none/empty string appropriately for optional legacy fields.
        """
        differences = {}
        all_keys = set(source.keys()).union(set(target.keys()))

        for key in all_keys:
            s_val = source.get(key)
            t_val = target.get(key)

            # Normalize legacy/blank optional fields (e.g. None vs "" vs whitespace)
            if self._is_empty_equivalent(s_val) and self._is_empty_equivalent(t_val):
                continue

            if s_val != t_val:
                # Check if numeric comparison within tolerance
                if isinstance(s_val, (int, float)) and isinstance(t_val, (int, float)):
                    if abs(s_val - t_val) <= self.tolerance:
                        continue
                differences[key] = {
                    "source": s_val,
                    "target": t_val
                }

        return differences

    def compare_lists(self, source_list: List[Any], target_list: List[Any], key_field: str = None) -> Dict[str, Any]:
        """
        Compare two lists of records/dictionaries. If key_field is provided, matches items by key.
        Otherwise compares positionally.
        """
        result = {
            "mismatches": [],
            "source_only": [],
            "target_only": []
        }

        if key_field:
            source_map = {item.get(key_field): item for item in source_list if isinstance(item, dict) and key_field in item}
            target_map = {item.get(key_field): item for item in target_list if isinstance(item, dict) and key_field in item}

            common_keys = set(source_map.keys()).intersection(set(target_map.keys()))
            for k in common_keys:
                diffs = self.compare_dicts(source_map[k], target_map[k])
                if diffs:
                    result["mismatches"].append({key_field: k, "differences": diffs})

            for k in set(source_map.keys()) - set(target_map.keys()):
                result["source_only"].append(source_map[k])

            for k in set(target_map.keys()) - set(source_map.keys()):
                result["target_only"].append(target_map[k])
        else:
            for idx, (s_item, t_item) in enumerate(zip(source_list, target_list)):
                if isinstance(s_item, dict) and isinstance(t_item, dict):
                    diffs = self.compare_dicts(s_item, t_item)
                    if diffs:
                        result["mismatches"].append({"index": idx, "differences": diffs})
                elif s_item != t_item:
                    result["mismatches"].append({"index": idx, "source": s_item, "target": t_item})

            if len(source_list) > len(target_list):
                result["source_only"].extend(source_list[len(target_list):])
            elif len(target_list) > len(source_list):
                result["target_only"].extend(target_list[len(source_list):])

        return result

    def _is_empty_equivalent(self, val: Any) -> bool:
        """Check if a value is considered empty or a blank legacy equivalent."""
        if val is None:
            return True
        if isinstance(val, str) and val.strip() == "":
            return True
        return False
