import logging
from typing import List, Dict, Any
from policy_engine.models import PolicyModel

logger = logging.getLogger(__name__)

class AuthorizationEnforcer:
    """
    Enforces Authorization policies (Access Control).
    Evaluates whether a Subject is allowed to perform an Action on a Target based on the context.
    Mimics original Ponder2 Authorization behavior with a 'Deny-Overrides' strategy.
    """
    def __init__(self, policies: List[PolicyModel]):
        # Filter only active authorization policies
        self.auth_policies = [p for p in policies if p.type == "authorization" and p.enabled]
        
    def _evaluate_conditions(self, conditions: List[Dict[str, Any]], context: Dict[str, Any]) -> bool:
        if not conditions:
            return True
            
        for condition in conditions:
            op = condition.get("operator", "AND")
            preds = condition.get("predicates", [])
            
            preds_met = True
            for pred in preds:
                target_val = context.get(pred.get("target"))
                req_val = pred.get("value")
                pred_op = pred.get("operator")
                
                if target_val is None:
                    preds_met = False
                    break
                    
                if pred_op == "==" and target_val != req_val: preds_met = False
                elif pred_op == "!=" and target_val == req_val: preds_met = False
                elif pred_op == "<" and not (float(target_val) < float(req_val)): preds_met = False
                elif pred_op == ">" and not (float(target_val) > float(req_val)): preds_met = False
                
            if op == "AND" and not preds_met:
                return False
            
        return True

    def check_permission(self, subject: str, action: str, target: str, context: Dict[str, Any] = None) -> bool:
        """
        Evaluates the request against all authorization policies.
        Returns True if permitted, False if denied.
        """
        context = context or {}
        context.update({"subject": subject, "action": action, "target": target})
        
        permitted = False
        
        for policy in self.auth_policies:
            trigger = policy.event_trigger or {}
            spec = trigger.get("spec", {})
            
            # Match Subject (allow wildcard "*")
            p_sub = spec.get("subject", "*")
            if p_sub != "*" and p_sub != subject: continue
            
            # Match Action
            p_act = spec.get("action", "*")
            if p_act != "*" and p_act != action: continue
            
            # Match Target
            p_tgt = spec.get("target", "*")
            if p_tgt != "*" and p_tgt != target: continue
            
            # Match Conditions
            if not self._evaluate_conditions(policy.conditions, context):
                continue
                
            # If it matches, check the effect (Permit vs Deny)
            effect = "deny"
            if policy.actions and len(policy.actions) > 0:
                effect = policy.actions[0].get("effect", "deny").lower()
                
            if effect == "deny":
                logger.warning(f"Access DENIED by policy '{policy.name}' for {subject} -> {action} on {target}")
                return False # Deny overrides immediately
            elif effect == "permit":
                permitted = True
                logger.info(f"Access PERMITTED by policy '{policy.name}' for {subject} -> {action} on {target}")
                
        # If no policy permitted, default is Deny (Closed system)
        if not permitted:
            logger.warning(f"Access DENIED (Default-Deny) for {subject} -> {action} on {target}")
            
        return permitted
