import asyncio
import json
import time
import statistics
import paho.mqtt.client as mqtt
import matplotlib.pyplot as plt
import subprocess

BROKER = "localhost"
PORT = 1883
NUM_EVENTS = 1000
EVENTS_PER_SEC = 50
SENSOR_TOPIC = "smart_building/sensor_scalability"

cpu_data = []
mem_data = []
time_data = []

def get_docker_stats():
    try:
        result = subprocess.run(
            ["docker", "stats", "modren-core_engine-1", "--no-stream", "--format", "{{.CPUPerc}}|{{.MemUsage}}"],
            capture_output=True, text=True
        )
        out = result.stdout.strip()
        if out:
            # Example output: "0.15%|45.2MiB / 15.5GiB"
            parts = out.split('|')
            cpu = float(parts[0].replace('%', ''))
            mem_str = parts[1].split('/')[0].strip()
            if 'MiB' in mem_str:
                mem = float(mem_str.replace('MiB', ''))
            elif 'GiB' in mem_str:
                mem = float(mem_str.replace('GiB', '')) * 1024
            elif 'KiB' in mem_str:
                mem = float(mem_str.replace('KiB', '')) / 1024
            elif 'B' in mem_str:
                mem = float(mem_str.replace('B', '')) / (1024 * 1024)
            else:
                mem = 0.0
            return cpu, mem
    except Exception as e:
        print(f"Error getting stats: {e}")
    return 0.0, 0.0

async def monitor_stats(duration):
    start_time = time.time()
    while time.time() - start_time < duration:
        cpu, mem = get_docker_stats()
        cpu_data.append(cpu)
        mem_data.append(mem)
        time_data.append(time.time() - start_time)
        await asyncio.sleep(1)

async def run_traffic():
    client = mqtt.Client(client_id="util_bench")
    client.connect(BROKER, PORT, 60)
    client.loop_start()
    
    await asyncio.sleep(2) # baseline
    
    sleep_interval = 1.0 / EVENTS_PER_SEC
    for i in range(NUM_EVENTS):
        payload = {"temperature": 105.0} 
        client.publish(SENSOR_TOPIC, json.dumps(payload))
        await asyncio.sleep(sleep_interval)
        
    await asyncio.sleep(5) # cooldown
    client.loop_stop()
    client.disconnect()

async def main():
    print("Starting utilization benchmark...")
    # Traffic takes (1000 / 50) = 20s + 2s baseline + 5s cooldown = 27s
    monitor_task = asyncio.create_task(monitor_stats(30))
    traffic_task = asyncio.create_task(run_traffic())
    
    await asyncio.gather(monitor_task, traffic_task)
    
    # Plot
    fig, ax1 = plt.subplots(figsize=(10, 5))

    color = 'tab:red'
    ax1.set_xlabel('Time (s)')
    ax1.set_ylabel('CPU Utilization (%)', color=color)
    ax1.plot(time_data, cpu_data, color=color, linewidth=2, label='CPU %')
    ax1.tick_params(axis='y', labelcolor=color)

    ax2 = ax1.twinx()  
    color = 'tab:blue'
    ax2.set_ylabel('Memory Usage (MiB)', color=color)  
    ax2.plot(time_data, mem_data, color=color, linewidth=2, label='Memory (MiB)')
    ax2.tick_params(axis='y', labelcolor=color)

    fig.tight_layout()  
    plt.title('Edge Gateway Resource Utilization under 50 RPS Load')
    plt.grid(True, alpha=0.3)
    plt.savefig('D:/PhD/modren/paper/utilization.png')
    print("Saved utilization.png to paper directory.")

if __name__ == "__main__":
    asyncio.run(main())
