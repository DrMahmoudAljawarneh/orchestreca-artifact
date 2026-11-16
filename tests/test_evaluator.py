import pytest
from policy_engine.evaluator import evaluator
from policy_engine.schema import OperatorEnum

def test_evaluate_predicate_eq():
    state = {"temperature": 25}
    predicate = {"target": "temperature", "operator": OperatorEnum.EQ, "value": 25}
    assert evaluator.evaluate_predicate(predicate, state) == True
    
    predicate["value"] = 20
    assert evaluator.evaluate_predicate(predicate, state) == False

def test_evaluate_predicate_nested_state():
    state = {"sensor": {"zone1": {"temperature": 18}}}
    predicate = {"target": "sensor.zone1.temperature", "operator": OperatorEnum.LT, "value": 20}
    assert evaluator.evaluate_predicate(predicate, state) == True

def test_evaluate_condition_and():
    state = {"temp": 15, "occupancy": True}
    condition = {
        "operator": OperatorEnum.AND,
        "predicates": [
            {"target": "temp", "operator": OperatorEnum.LT, "value": 20},
            {"target": "occupancy", "operator": OperatorEnum.EQ, "value": True}
        ]
    }
    assert evaluator.evaluate_condition(condition, state) == True

def test_evaluate_condition_or():
    state = {"temp": 25, "occupancy": False}
    condition = {
        "operator": OperatorEnum.OR,
        "predicates": [
            {"target": "temp", "operator": OperatorEnum.LT, "value": 20},
            {"target": "occupancy", "operator": OperatorEnum.EQ, "value": True}
        ]
    }
    assert evaluator.evaluate_condition(condition, state) == False
    
    state["occupancy"] = True
    assert evaluator.evaluate_condition(condition, state) == True
