import asyncio
import json
import time
import requests
import statistics
import paho.mqtt.client as mqtt
import matplotlib.pyplot as plt

BROKER = "localhost"
PORT = 1883
NUM_EVENTS = 1000
EVENTS_PER_SEC = 100

# Node-RED API
NODE_RED_URL = "http://localhost:1880/flows"

# OrchestrECA Topics
ORCH_SENSOR = "smart_building/sensor_benchmark"
ORCH_CMD = "smart_building/commands/benchmark_hvac"

# Node-RED Topics
NR_SENSOR = "smart_building/sensor_benchmark_nr"
NR_CMD = "smart_building/commands/benchmark_hvac_nr"

def deploy_nodered_flow():
    flow = [
        {
            "id": "mqtt_in",
            "type": "mqtt in",
            "topic": NR_SENSOR,
            "qos": "0",
            "datatype": "json",
            "broker": "mqtt_broker",
            "wires": [["switch_node"]]
        },
        {
            "id": "switch_node",
            "type": "switch",
            "property": "payload.temperature",
            "propertyType": "msg",
            "rules": [{"t": "gt", "v": "100", "vt": "num"}],
            "checkall": "true",
            "repair": False,
            "outputs": 1,
            "wires": [["mqtt_out"]]
        },
        {
            "id": "mqtt_out",
            "type": "mqtt out",
            "topic": NR_CMD,
            "qos": "0",
            "retain": "false",
            "broker": "mqtt_broker",
            "wires": []
        },
        {
            "id": "mqtt_broker",
            "type": "mqtt-broker",
            "name": "Local MQTT",
            "broker": "mosquitto",
            "port": "1883",
            "clientid": "nodered_bench",
            "autoConnect": True,
            "usetls": False,
            "protocolVersion": "4"
        }
    ]
    
    print("Deploying Node-RED flow via API...")
    try:
        response = requests.post(NODE_RED_URL, json=flow, headers={"Content-Type": "application/json"})
        response.raise_for_status()
        print("Node-RED flow deployed successfully.")
        time.sleep(2) # Give it time to connect to Mosquitto
    except Exception as e:
        print(f"Failed to deploy Node-RED flow: {e}")

class BenchmarkRunner:
    def __init__(self, system_name, sensor_topic, cmd_topic):
        self.system_name = system_name
        self.sensor_topic = sensor_topic
        self.cmd_topic = cmd_topic
        
        self.client = mqtt.Client(client_id=f"bench_{system_name}")
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        
        self.send_times = []
        self.latencies = []
        self.received_count = 0

    def on_connect(self, client, userdata, flags, rc):
        self.client.subscribe(self.cmd_topic)

    def on_message(self, client, userdata, msg):
        receive_ts = time.time()
        if self.received_count < len(self.send_times):
            send_ts = self.send_times[self.received_count]
            latency = (receive_ts - send_ts) * 1000  # ms
            self.latencies.append(latency)
            self.received_count += 1

    async def run(self):
        print(f"\n--- Starting benchmark for {self.system_name} ---")
        self.client.connect(BROKER, PORT, 60)
        self.client.loop_start()
        await asyncio.sleep(1)
        
        print(f"Publishing {NUM_EVENTS} events at {EVENTS_PER_SEC} events/sec...")
        sleep_interval = 1.0 / EVENTS_PER_SEC
        
        for i in range(NUM_EVENTS):
            self.send_times.append(time.time())
            payload = {"temperature": 105.0}
            self.client.publish(self.sensor_topic, json.dumps(payload))
            await asyncio.sleep(sleep_interval)
            
        print("Finished publishing. Waiting 10s for backlog...")
        timeout = 10
        while self.received_count < NUM_EVENTS and timeout > 0:
            await asyncio.sleep(1)
            timeout -= 1
            
        self.client.loop_stop()
        self.client.disconnect()
        
        if self.latencies:
            avg = statistics.mean(self.latencies)
            print(f"{self.system_name} Result -> Actions Fired: {self.received_count}/{NUM_EVENTS}, Avg Latency: {avg:.2f} ms")
        else:
            print(f"{self.system_name} Result -> 0 actions fired!")
            
        return self.latencies

async def main():
    print("Waiting for Node-RED to initialize...")
    await asyncio.sleep(5)
    deploy_nodered_flow()
    
    # Run OrchestrECA test
    orch = BenchmarkRunner("OrchestrECA", ORCH_SENSOR, ORCH_CMD)
    orch_latencies = await orch.run()
    
    # Run Node-RED test
    nr = BenchmarkRunner("Node-RED", NR_SENSOR, NR_CMD)
    nr_latencies = await nr.run()
    
    # Generate combined plot
    plt.figure(figsize=(12, 6))
    
    if orch_latencies:
        plt.plot(orch_latencies, marker='.', linestyle='none', color='blue', alpha=0.5, label='OrchestrECA')
        orch_avg = statistics.mean(orch_latencies)
        plt.axhline(y=orch_avg, color='blue', linestyle='--', alpha=0.7, label=f'OrchestrECA Avg: {orch_avg:.1f}ms')
        
    if nr_latencies:
        plt.plot(nr_latencies, marker='.', linestyle='none', color='orange', alpha=0.5, label='Node-RED')
        nr_avg = statistics.mean(nr_latencies)
        plt.axhline(y=nr_avg, color='orange', linestyle='--', alpha=0.7, label=f'Node-RED Avg: {nr_avg:.1f}ms')
        
    plt.title('End-to-End Latency Comparison: OrchestrECA vs Node-RED')
    plt.xlabel('Event Sequence')
    plt.ylabel('Latency (ms)')
    plt.legend()
    plt.grid(True, linestyle='--', alpha=0.7)
    plt.tight_layout()
    plt.savefig('D:/PhD/modren/paper/comparison_latency.png')
    print("\nComparison graph saved to D:/PhD/modren/paper/comparison_latency.png")

if __name__ == "__main__":
    asyncio.run(main())
