from typing import List, Dict, Any
from .core import PolicyEngineCore

class PolicySimulator:
    """
    Simulates the ECA execution without firing actual actions.
    """
    def __init__(self, core: PolicyEngineCore):
        self.core = core

    async def dry_run_event(self, event: dict) -> Dict[str, Any]:
        event_type = event.get("type")
        policies = await self.core.get_active_policies_for_event(event_type)
        
        state = {"event": event, "payload": event.get("payload", {})}
        state.update(event.get("payload", {}))
        
        results = []
        
        from .evaluator import evaluator
        
        for policy in policies:
            if evaluator.evaluate_conditions(policy.conditions, state):
                results.append({
                    "policy_id": policy.id,
                    "policy_name": policy.name,
                    "priority": policy.priority,
                    "would_execute": policy.actions
                })
                
        return {"processed": len(policies), "fired_policies": results}
