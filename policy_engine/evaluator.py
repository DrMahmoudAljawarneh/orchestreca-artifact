import functools
import operator
import re
from typing import Any, Dict, List, Optional, Tuple
from .schema import OperatorEnum

MAX_REGEX_INPUT_LEN = 256


@functools.lru_cache(maxsize=512)
def _compile_regex(pattern: str) -> re.Pattern:
    return re.compile(pattern)


class SafeEvaluator:
    def __init__(self):
        self.ops = {
            OperatorEnum.EQ: operator.eq,
            OperatorEnum.NEQ: operator.ne,
            OperatorEnum.LT: operator.lt,
            OperatorEnum.LTE: operator.le,
            OperatorEnum.GT: operator.gt,
            OperatorEnum.GTE: operator.ge,
        }

    def _lookup_key(self, target: str, state: Dict[str, Any]) -> Tuple[bool, Any]:
        parts = target.split('.')
        current = state
        try:
            for part in parts:
                if not isinstance(current, dict) or part not in current:
                    return False, None
                current = current[part]
            return (current is not None), current
        except (KeyError, TypeError):
            return False, None

    def _get_value_from_state(self, target: str, state: Dict[str, Any]) -> Any:
        found, val = self._lookup_key(target, state)
        return val if found else None

    def evaluate_predicate_tri(self, predicate: dict, state: Dict[str, Any]) -> Optional[bool]:
        """Three-valued (Kleene) predicate evaluation: True, False, or None (Unknown)."""
        op = predicate["operator"]
        found, target_val = self._lookup_key(predicate["target"], state)
        if op == OperatorEnum.EXISTS:
            return True if found else False
        if not found:
            return None

        expected_val = predicate.get("value")
        try:
            if op in self.ops:
                return bool(self.ops[op](target_val, expected_val))
            elif op == OperatorEnum.IN:
                return bool(target_val in expected_val)
            elif op == OperatorEnum.REGEX:
                s_val = str(target_val)
                if len(s_val) > MAX_REGEX_INPUT_LEN:
                    return False
                return bool(_compile_regex(str(expected_val)).match(s_val))
        except TypeError:
            return None
        return False

    def evaluate_predicate(self, predicate: dict, state: Dict[str, Any]) -> bool:
        res = self.evaluate_predicate_tri(predicate, state)
        return bool(res) if res is not None else False

    def evaluate_condition_tri(self, condition: dict, state: Dict[str, Any]) -> Optional[bool]:
        """Three-valued (Kleene) condition evaluation with short-circuiting."""
        op = condition.get("operator", OperatorEnum.AND)
        predicates = condition.get("predicates", [])

        if not predicates:
            return True

        if op == OperatorEnum.AND:
            saw_unknown = False
            for p in predicates:
                val = self.evaluate_predicate_tri(p, state)
                if val is False:
                    return False
                if val is None:
                    saw_unknown = True
            return None if saw_unknown else True
        elif op == OperatorEnum.OR:
            saw_unknown = False
            for p in predicates:
                val = self.evaluate_predicate_tri(p, state)
                if val is True:
                    return True
                if val is None:
                    saw_unknown = True
            return None if saw_unknown else False
        elif op == OperatorEnum.NOT:
            # Kleene negation of the conjunction of child predicates
            saw_unknown = False
            for p in predicates:
                val = self.evaluate_predicate_tri(p, state)
                if val is False:
                    return True
                if val is None:
                    saw_unknown = True
            return None if saw_unknown else False

        return False

    def evaluate_condition(self, condition: dict, state: Dict[str, Any]) -> bool:
        res = self.evaluate_condition_tri(condition, state)
        return bool(res) if res is not None else False

    def evaluate_conditions_tri(self, conditions: List[dict], state: Dict[str, Any]) -> Optional[bool]:
        """Implicit Kleene AND across multiple condition blocks."""
        saw_unknown = False
        for c in conditions:
            val = self.evaluate_condition_tri(c, state)
            if val is False:
                return False
            if val is None:
                saw_unknown = True
        return None if saw_unknown else True

    def evaluate_conditions(self, conditions: List[dict], state: Dict[str, Any]) -> bool:
        # Implicit AND between multiple condition blocks
        res = self.evaluate_conditions_tri(conditions, state)
        return bool(res) if res is not None else False

evaluator = SafeEvaluator()
