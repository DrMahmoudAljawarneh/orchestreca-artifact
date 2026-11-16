import pytest
import pytest_asyncio
from unittest.mock import patch, AsyncMock
from executor.action_executor import ActionExecutorService
from executor.state_sync import StateSynchronizer

@pytest.mark.asyncio
async def test_action_executor():
    executor = ActionExecutorService()
    
    action = {
        "type": "webhook",
        "target": "https://httpbin.org/post",
        "params": {"test": "data"},
        "timeout": 5000,
        "retry": {"max_attempts": 2, "backoff_ms": 100}
    }
    
    with patch('httpx.AsyncClient.post', new_callable=AsyncMock) as mock_post:
        # Mock a successful response
        mock_post.return_value.raise_for_status = lambda: None
        
        success = await executor.execute_action(action, {})
        assert success == True
        mock_post.assert_called_once()
    
    action_fail = {
        "type": "webhook",
        "target": "http://invalid.target.local",
        "timeout": 1000,
        "retry": {"max_attempts": 1, "backoff_ms": 100}
    }
    
    with patch('httpx.AsyncClient.post', new_callable=AsyncMock) as mock_post_fail:
        # Mock a failure
        mock_post_fail.side_effect = Exception("Network Error")
        
        success_fail = await executor.execute_action(action_fail, {})
        assert success_fail == False
        mock_post_fail.assert_called_once()

@pytest.mark.asyncio
async def test_state_synchronizer():
    sync = StateSynchronizer()
    verified = await sync.verify_state("device_1", {"power": "on"})
    assert verified == True
