import pytest
from policy_engine.yaml_parser import YAMLParser
from policy_engine.schema import PolicyCreate, PolicyType
from policy_engine.conflict_analyzer import ConflictAnalyzer
from policy_engine.models import PolicyModel

def test_yaml_parser():
    yaml_content = """
name: "Auto Climate - Occupied"
type: "obligation"
priority: 50
scope:
  - domain: "building"
    tenant: "acme_corp"
event_trigger:
  type: "device_event"
  spec:
    type: "occupancy.detected"
    zone_id: "floor_2"
conditions:
  - operator: "AND"
    predicates:
      - target: "zone.floor_2.occupancy"
        operator: "=="
        value: true
actions:
  - type: "device_command"
    target: "hvac.floor_2"
    params:
      temperature: 21.0
    """
    
    policy_data = YAMLParser.parse(yaml_content)
    assert isinstance(policy_data, PolicyCreate)
    assert policy_data.name == "Auto Climate - Occupied"
    assert policy_data.type == PolicyType.obligation
    assert policy_data.actions[0].target == "hvac.floor_2"


def test_conflict_analyzer():
    p1 = PolicyModel(
        id="1",
        name="Turn On Heater",
        type="obligation",
        actions=[{"type": "device_command", "target": "heater_1", "params": {"power": "on"}}]
    )
    p2 = PolicyModel(
        id="2",
        name="Turn Off Heater",
        type="obligation",
        actions=[{"type": "device_command", "target": "heater_1", "params": {"power": "off"}}]
    )
    
    analyzer = ConflictAnalyzer()
    conflicts = analyzer.analyze_conflicts([p1, p2])
    
    assert len(conflicts) == 1
    assert conflicts[0]["severity"] == "high"
    assert conflicts[0]["type"] == "obligation_conflict"


def test_cross_event_hold_blocks_lower_priority_override():
    p_low = PolicyModel(
        id="pol_co2_02",
        name="CO2 Ventilation Open",
        type="obligation",
        priority=50,
        actions=[{"type": "device_command", "target": "hvac.damper_main", "params": {"state": "open"}}],
    )
    admitted, suppressed = ConflictAnalyzer.resolve_runtime_conflicts(
        [p_low],
        active_holds={"hvac.damper_main": (100, "pol_fire_01")},
    )
    assert len(admitted) == 0
    assert len(suppressed) == 1
    assert suppressed[0]["winner_policy_id"] == "pol_fire_01"


def test_atomic_multi_action_manifest_suppression():
    # Policy P_high claims damper_main. Policy P_mid has a 2-action manifest
    # targeting [damper_main, fan_aux]. Under atomic_manifest=True, because
    # damper_main is blocked by P_high, P_mid's entire manifest is suppressed
    # (so fan_aux is NOT partially actuated, and remains available for P_low).
    p_high = PolicyModel(
        id="pol_01_high",
        name="High Priority Damper Close",
        type="obligation",
        priority=100,
        actions=[{"type": "device_command", "target": "hvac.damper_main", "params": {"state": "closed"}}],
    )
    p_mid = PolicyModel(
        id="pol_02_mid",
        name="Mid Priority Combined Ventilation",
        type="obligation",
        priority=70,
        actions=[
            {"type": "device_command", "target": "hvac.damper_main", "params": {"state": "open"}},
            {"type": "device_command", "target": "hvac.fan_aux", "params": {"speed": "high"}},
        ],
    )
    p_low = PolicyModel(
        id="pol_03_low",
        name="Low Priority Aux Fan Eco",
        type="obligation",
        priority=40,
        actions=[{"type": "device_command", "target": "hvac.fan_aux", "params": {"speed": "low"}}],
    )

    admitted, suppressed = ConflictAnalyzer.resolve_runtime_conflicts(
        [p_low, p_mid, p_high], atomic_manifest=True
    )
    admitted_ids = [p.id for p, _ in admitted]
    assert admitted_ids == ["pol_01_high", "pol_03_low"]
    assert len(suppressed) == 1
    assert suppressed[0]["suppressed_policy_id"] == "pol_02_mid"
    assert suppressed[0]["winner_policy_id"] == "pol_01_high"


