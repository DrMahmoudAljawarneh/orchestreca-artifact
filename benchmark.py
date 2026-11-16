import asyncio
import json
import time
import statistics
import paho.mqtt.client as mqtt
import matplotlib.pyplot as plt

BROKER = "localhost"
PORT = 1883
SENSOR_TOPIC = "smart_building/sensor_benchmark"
COMMAND_TOPIC = "smart_building/commands/benchmark_hvac"

NUM_EVENTS = 1000
EVENTS_PER_SEC = 100

class BenchmarkRunner:
    def __init__(self):
        self.client = mqtt.Client(client_id="benchmark_runner")
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        
        self.send_times = []
        self.latencies = []
        self.received_count = 0
        self.start_time = 0
        self.end_time = 0

    def on_connect(self, client, userdata, flags, rc):
        print(f"Connected to MQTT Broker with result code {rc}")
        self.client.subscribe(COMMAND_TOPIC)

    def on_message(self, client, userdata, msg):
        receive_ts = time.time()
        if self.received_count < len(self.send_times):
            # FIFO latency calculation
            send_ts = self.send_times[self.received_count]
            latency = (receive_ts - send_ts) * 1000  # ms
            self.latencies.append(latency)
            self.received_count += 1
            
            if self.received_count == NUM_EVENTS:
                self.end_time = time.time()

    async def run_test(self):
        print("Starting Benchmark...")
        self.client.connect(BROKER, PORT, 60)
        self.client.loop_start()
        await asyncio.sleep(1)
        
        print(f"Publishing {NUM_EVENTS} events at {EVENTS_PER_SEC} events/sec...")
        self.start_time = time.time()
        sleep_interval = 1.0 / EVENTS_PER_SEC
        
        for i in range(NUM_EVENTS):
            self.send_times.append(time.time())
            payload = {"temperature": 105.0}
            self.client.publish(SENSOR_TOPIC, json.dumps(payload))
            await asyncio.sleep(sleep_interval)
            
            if i > 0 and i % 200 == 0:
                print(f"  Published {i} events...")
                
        print("Finished publishing. Waiting for all responses...")
        
        timeout = 10
        while self.received_count < NUM_EVENTS and timeout > 0:
            await asyncio.sleep(1)
            timeout -= 1
            
        self.client.loop_stop()
        self.client.disconnect()
        self.generate_report()

    def generate_report(self):
        if not self.latencies:
            print("No events processed. Check if benchmark policy is seeded!")
            return
            
        avg_latency = statistics.mean(self.latencies)
        p95_latency = statistics.quantiles(self.latencies, n=100)[94] if len(self.latencies) >= 100 else max(self.latencies)
        min_latency = min(self.latencies)
        max_latency = max(self.latencies)
        
        duration = self.end_time - self.start_time
        actual_throughput = NUM_EVENTS / duration if duration > 0 else 0
        
        print("\n" + "="*50)
        print(" ORCHESTRECA BENCHMARK RESULTS ")
        print("="*50)
        print(f"Total Events Sent:     {NUM_EVENTS}")
        print(f"Total Actions Fired:   {self.received_count}")
        print(f"Success Rate:          {(self.received_count/NUM_EVENTS)*100:.1f}%")
        print(f"Actual Throughput:     {actual_throughput:.2f} events/sec")
        print("-" * 50)
        print(f"Average Latency:       {avg_latency:.2f} ms")
        print(f"Min Latency:           {min_latency:.2f} ms")
        print(f"Max Latency:           {max_latency:.2f} ms")
        print(f"95th Percentile:       {p95_latency:.2f} ms")
        print("="*50)
        
        plt.figure(figsize=(10, 5))
        plt.plot(self.latencies, marker='.', linestyle='none', color='blue', alpha=0.5)
        plt.title('End-to-End Edge Processing Latency')
        plt.xlabel('Event Sequence')
        plt.ylabel('Latency (ms)')
        plt.axhline(y=avg_latency, color='r', linestyle='-', label=f'Avg: {avg_latency:.1f}ms')
        plt.legend()
        plt.grid(True, linestyle='--', alpha=0.7)
        plt.tight_layout()
        plt.savefig('benchmark_latency.png')
        print(" Latency graph saved to benchmark_latency.png")

if __name__ == "__main__":
    runner = BenchmarkRunner()
    asyncio.run(runner.run_test())
