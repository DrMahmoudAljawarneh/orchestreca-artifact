from policy_engine.authorization import AuthorizationEnforcer
from policy_engine.models import PolicyModel

def test_authorization():
    # Mocking two authorization policies
    permit_policy = PolicyModel(
        id="p1",
        name="Permit Guest Heating",
        type="authorization",
        enabled=True,
        event_trigger={"type": "access_request", "spec": {"subject": "guest_user", "action": "set_temp", "target": "hvac.floor_1"}},
        conditions=[{"operator": "AND", "predicates": [{"target": "time_hour", "operator": "<", "value": 18}]}],
        actions=[{"effect": "permit"}]
    )
    
    deny_policy = PolicyModel(
        id="p2",
        name="Deny Admin Cooling",
        type="authorization",
        enabled=True,
        event_trigger={"type": "access_request", "spec": {"subject": "admin", "action": "set_cooling", "target": "hvac.floor_1"}},
        conditions=[],
        actions=[{"effect": "deny"}]
    )

    enforcer = AuthorizationEnforcer([permit_policy, deny_policy])

    # 1. Guest tries to heat at 14:00 (Should Permit)
    assert enforcer.check_permission("guest_user", "set_temp", "hvac.floor_1", {"time_hour": 14}) == True
    
    # 2. Guest tries to heat at 20:00 (Should Deny - outside condition window)
    assert enforcer.check_permission("guest_user", "set_temp", "hvac.floor_1", {"time_hour": 20}) == False
    
    # 3. Admin tries to cool (Explicitly Denied by p2)
    assert enforcer.check_permission("admin", "set_cooling", "hvac.floor_1", {}) == False
    
    # 4. Unknown user tries unknown action (Should Deny - Default Deny rule)
    assert enforcer.check_permission("hacker", "reboot", "hvac.floor_1", {}) == False
    
    print("All authorization tests passed!")

if __name__ == "__main__":
    test_authorization()
