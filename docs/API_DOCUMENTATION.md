# OrchestrECA API Documentation

OrchestrECA is a distributed, polyglot policy evaluation and authorization engine. This document details the REST API endpoints provided by the Core Engine, as well as the internal event-driven messaging contracts used between the microservices.

---

## 1. Core Engine REST API (FastAPI)

The Core Engine exposes a RESTful API on port `8000` (by default) for policy management and audit log retrieval.

> **Note:** Because the Core Engine is built with FastAPI, an interactive Swagger UI is automatically generated and available at `http://localhost:8000/docs`.

### 1.1 Policy Management

#### `POST /policies/`
Creates a new policy rule in the system.

**Request Body:**
```json
{
  "name": "High Temp Cooling",
  "description": "Turn on AC when temperature exceeds 24 degrees",
  "type": "obligation",
  "priority": 100,
  "enabled": true,
  "scope": [
    {
      "type": "domain",
      "value": "smart_building"
    }
  ],
  "event_trigger": {
    "type": "device_event",
    "spec": {
      "type": "mqtt_device_event"
    }
  },
  "conditions": [
    {
      "attribute": "temperature",
      "operator": ">",
      "value": 24
    }
  ],
  "actions": [
    {
      "type": "set_temperature",
      "target": "hvac.floor_1",
      "parameters": {
        "value": 20
      }
    }
  ]
}
```

**Response (200 OK):**
```json
{
  "id": 1,
  "name": "High Temp Cooling",
  "priority": 100,
  ...
}
```

#### `GET /policies/`
Retrieves a list of all active policies in the system.

**Response (200 OK):**
```json
[
  {
    "id": 1,
    "name": "High Temp Cooling",
    "type": "obligation",
    "enabled": true
  }
]
```

#### `GET /policies/{policy_id}`
Retrieves the full details of a specific policy by its ID.

#### `DELETE /policies/{policy_id}`
Deletes a policy from the system.

---

### 1.2 Audit and Logs

#### `GET /audit-logs/`
Retrieves the execution history of policies. Whenever a policy is successfully evaluated and an action is triggered, an audit log is generated.

**Query Parameters:**
- `skip` (int): Number of records to skip (default: 0)
- `limit` (int): Maximum number of records to return (default: 100)

**Response (200 OK):**
```json
[
  {
    "id": 1,
    "timestamp": "2026-06-29T09:30:00Z",
    "policy_id": 1,
    "event_context": {
      "temperature": 25.5
    },
    "actions_taken": [
      {
        "type": "set_temperature",
        "target": "hvac.floor_1"
      }
    ],
    "status": "success"
  }
]
```

---

## 2. Event-Driven Messaging Contracts (Redis)

OrchestrECA relies on asynchronous, event-driven communication to achieve high throughput. Microservices communicate via **Redis**.

### 2.1 Ingestion Stream: `orchestreca_events`

- **Publisher:** Go MQTT Adapter
- **Subscriber:** Python Core Engine
- **Format:** JSON

When the Go Adapter receives telemetry from a physical device, it normalizes it and publishes it to this Redis channel.

**Payload Structure:**
```json
{
  "id": "evt_1782714412000198200",
  "source": "sensor_42",
  "type": "mqtt_device_event",
  "timestamp": 1782714412,
  "payload": {
    "temperature": 25.5
  }
}
```

### 2.2 Action Stream: `orchestreca_actions`

- **Publisher:** Python Core Engine
- **Subscriber:** TypeScript Action Executor
- **Format:** JSON

When the Python Core Engine evaluates an event and finds a matching policy whose conditions are met, it delegates the physical execution of the required action to the TypeScript microservice by publishing to this Redis channel.

**Payload Structure:**
```json
{
  "type": "set_temperature",
  "target": "hvac.floor_1",
  "parameters": {
    "value": 20
  }
}
```

---

## 3. External Ingestion (MQTT)

- **Broker:** Mosquitto (Port `1883`)
- **Subscribed by:** Go MQTT Adapter

External physical IoT devices send their raw data via standard MQTT. The Go Adapter subscribes to `#` (all topics) by default.

**Example Input via Mosquitto:**
```bash
mosquitto_pub -t "smart_building/sensor_42" -m '{"temperature": 26.5}'
```

The Go adapter extracts the `source` from the topic name (`smart_building/sensor_42`) and the payload from the message body, wraps it in the OrchestrECA standard format, and pushes it to Redis.
