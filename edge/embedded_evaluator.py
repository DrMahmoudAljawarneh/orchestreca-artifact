import logging
from typing import Dict, Any, List

logger = logging.getLogger(__name__)

class EmbeddedEvaluator:
    """
    A lightweight, disconnected ECA evaluator designed to run on the Edge device itself.
    """
    def __init__(self, policy_bundle: Dict[str, Any]):
        self.device_id = policy_bundle.get("device_id")
        self.policies = policy_bundle.get("policies", [])
        
    def _evaluate_predicate(self, predicate: dict, state: dict) -> bool:
        # Simplistic edge evaluator logic
        target = predicate.get("target")
        op = predicate.get("operator")
        val = predicate.get("value")
        
        actual_val = state.get(target)
        if actual_val is None:
            return False
            
        if op == "==": return actual_val == val
        if op == "<": return actual_val < val
        if op == ">": return actual_val > val
        return False

    def process_local_event(self, event_type: str, state: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Offline evaluation logic.
        """
        logger.info(f"[Edge {self.device_id}] Processing local event: {event_type}")
        actions_to_fire = []
        
        for policy in self.policies:
            trigger = policy.get("event_trigger", {})
            if trigger.get("type") == "device_event" and trigger.get("spec", {}).get("type") == event_type:
                
                conditions_met = True
                for condition in policy.get("conditions", []):
                    for predicate in condition.get("predicates", []):
                        if not self._evaluate_predicate(predicate, state):
                            conditions_met = False
                            break
                    if not conditions_met:
                        break
                        
                if conditions_met:
                    logger.info(f"[Edge {self.device_id}] Policy '{policy['name']}' triggered offline.")
                    actions_to_fire.extend(policy.get("actions", []))
                    
        return actions_to_fire
