import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

def generate_architecture_diagram(output_path: str = "architecture.png"):
    plt.rcParams['font.family'] = 'sans-serif'
    plt.rcParams['font.sans-serif'] = ['DejaVu Sans', 'Arial', 'Helvetica']

    fig, ax = plt.subplots(figsize=(13.5, 8.2), dpi=300)
    ax.set_xlim(0, 13.5)
    ax.set_ylim(0, 8.2)
    ax.axis('off')

    def draw_box(x, y, w, h, title, subtitle="", facecolor="#f8f9fa", edgecolor="#2b2d42",
                 title_size=10.5, sub_size=8.5, lw=1.8, linestyle='-', alpha=1.0, title_color="#1a1a2e"):
        box = FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.06,rounding_size=0.12",
            linewidth=lw, edgecolor=edgecolor, facecolor=facecolor,
            linestyle=linestyle, alpha=alpha, zorder=2
        )
        ax.add_patch(box)
        if subtitle:
            ax.text(x + w / 2, y + h * 0.66, title, ha='center', va='center',
                    fontsize=title_size, fontweight='bold', color=title_color, zorder=3)
            ax.text(x + w / 2, y + h * 0.30, subtitle, ha='center', va='center',
                    fontsize=sub_size, color="#333333", zorder=3)
        else:
            ax.text(x + w / 2, y + h / 2, title, ha='center', va='center',
                    fontsize=title_size, fontweight='bold', color=title_color, zorder=3)

    def draw_arrow(x1, y1, x2, y2, label="", color="#1d3557", lw=1.8, style="-|>",
                   linestyle="-", rad=0.0, label_offset=(0, 0.16), fontsize=8.2):
        arrow = FancyArrowPatch(
            (x1, y1), (x2, y2),
            connectionstyle=f"arc3,rad={rad}",
            arrowstyle=style, mutation_scale=14,
            linewidth=lw, color=color, linestyle=linestyle, zorder=4
        )
        ax.add_patch(arrow)
        if label:
            mx = (x1 + x2) / 2 + label_offset[0]
            my = (y1 + y2) / 2 + label_offset[1]
            ax.text(mx, my, label, ha='center', va='center', fontsize=fontsize,
                    fontweight='semibold', color=color,
                    bbox=dict(boxstyle="round,pad=0.15", facecolor="white", edgecolor="none", alpha=0.85),
                    zorder=5)

    # 1. Outer Edge Gateway Boundary
    gateway_bg = FancyBboxPatch(
        (2.55, 0.35), 10.65, 7.35,
        boxstyle="round,pad=0.08,rounding_size=0.18",
        linewidth=2.2, edgecolor="#457b9d", facecolor="#f4f8fb",
        linestyle="--", zorder=1
    )
    ax.add_patch(gateway_bg)
    ax.text(7.88, 7.92, "Local Edge Gateway Node (OrchestrECA Runtime & Security Architecture)",
            ha='center', va='center', fontsize=12.5, fontweight='bold', color="#1d3557")

    # 2. Left Column: Physical Cyber-Physical Environment
    physical_bg = FancyBboxPatch(
        (0.20, 0.35), 2.05, 7.35,
        boxstyle="round,pad=0.08,rounding_size=0.15",
        linewidth=1.6, edgecolor="#6c757d", facecolor="#f1f3f5",
        linestyle=":", zorder=1
    )
    ax.add_patch(physical_bg)
    ax.text(1.22, 7.45, "Physical IoT Layer", ha='center', va='center',
            fontsize=10.5, fontweight='bold', style='italic', color="#495057")

    draw_box(0.35, 5.15, 1.75, 1.75,
             "Heterogeneous\nIoT Sensors",
             "Vibration, Temp,\nMoisture, PM2.5\n(MQTT / CoAP / BLE)",
             facecolor="#e9ecef", edgecolor="#495057", title_size=10, sub_size=8)

    draw_box(0.35, 1.05, 1.75, 1.75,
             "Physical\nActuators",
             "CNC Stop, HVAC,\nIrrigation Pump,\nSmart Signage",
             facecolor="#e9ecef", edgecolor="#495057", title_size=10, sub_size=8)

    # 3. Ingress & DMZ Isolation Zone
    dmz_bg = FancyBboxPatch(
        (2.75, 4.45), 2.55, 3.00,
        boxstyle="round,pad=0.05,rounding_size=0.12",
        linewidth=1.5, edgecolor="#2a9d8f", facecolor="#eafaf1",
        linestyle="-.", zorder=1
    )
    ax.add_patch(dmz_bg)
    ax.text(4.02, 7.25, "Ingress DMZ & Isolation", ha='center', va='center',
            fontsize=9.2, fontweight='bold', color="#1b786c")

    draw_box(2.92, 4.62, 2.20, 1.05,
             "Mosquitto Broker",
             "MQTT Ingress (:1883)",
             facecolor="#d8f3dc", edgecolor="#2d6a4f", title_size=9.8, sub_size=8.2)

    draw_box(2.92, 6.00, 2.20, 1.02,
             "Go Ingress Adapter",
             "JSON Parsing &\nMetadata Normalization",
             facecolor="#b7e4c7", edgecolor="#1b4332", title_size=9.8, sub_size=8.0)

    # 4. Redis In-Memory Data Plane (Split into Event Stream vs State Store)
    redis_bg = FancyBboxPatch(
        (5.65, 4.45), 2.75, 3.00,
        boxstyle="round,pad=0.05,rounding_size=0.12",
        linewidth=1.5, edgecolor="#e63946", facecolor="#fff0f3",
        linestyle="-", zorder=1
    )
    ax.add_patch(redis_bg)
    ax.text(7.02, 7.25, "Redis In-Memory Layer (AOF)", ha='center', va='center',
            fontsize=9.2, fontweight='bold', color="#a4161a")

    draw_box(5.82, 6.00, 2.40, 1.02,
             "Redis Event Stream",
             "Backpressure Queue\n(orchestreca_events)",
             facecolor="#ffccd5", edgecolor="#c9184a", title_size=9.6, sub_size=8.0)

    draw_box(5.82, 4.62, 2.40, 1.05,
             "Temporal State Store",
             "S(d_i, P_k) -> τ_0\nO(1) Lookup + AOF Disk Sync",
             facecolor="#ffb3c1", edgecolor="#a4161a", title_size=9.6, sub_size=8.0)

    # 5. Policy Management & Active Policy Store (Top Right)
    draw_box(8.75, 6.00, 4.20, 1.25,
             "Policy Management API & Repository",
             "REST/YAML Ingestion • Static Conflict Analyzer\nSQLite Policy Table -> In-Memory Active Policy Set (P_active)",
             facecolor="#e0fbfc", edgecolor="#0077b6", title_size=9.8, sub_size=8.0)

    # 6. Python Core Engine (Detailed Internal Pipeline)
    core_bg = FancyBboxPatch(
        (8.75, 2.25), 4.20, 3.35,
        boxstyle="round,pad=0.06,rounding_size=0.14",
        linewidth=2.0, edgecolor="#b5838d", facecolor="#fffbea",
        linestyle="-", zorder=2
    )
    ax.add_patch(core_bg)
    ax.text(10.85, 5.38, "Python Asynchronous Stateful ECA Core Engine",
            ha='center', va='center', fontsize=10.2, fontweight='bold', color="#5c3c00", zorder=3)

    draw_box(8.95, 4.30, 3.80, 0.82,
             "1. Trigger & Condition Tree Evaluator",
             "Scope/Type Filter • Boolean Predicate Tree C_k(V_i) in O(N·V_max)",
             facecolor="#fef3c7", edgecolor="#d97706", title_size=9.2, sub_size=7.8)

    draw_box(8.95, 3.32, 3.80, 0.82,
             "2. Stateful Temporal Evaluator (Δt)",
             "Continuous Satisfaction Check: (τ_i - τ_0) ≥ Δt_k | Reset on C_k=0",
             facecolor="#fde68a", edgecolor="#b45309", title_size=9.2, sub_size=7.8)

    draw_box(8.95, 2.38, 3.80, 0.78,
             "3. Deterministic Priority Conflict Resolver",
             "Total Order (π_k, id_k) • Target Suppression Φ(P_trig)",
             facecolor="#fcd34d", edgecolor="#92400e", title_size=9.2, sub_size=7.8)

    # 7. Bottom Row: Action Manifest Interface, Action Executor & Async Audit Log
    draw_box(5.65, 1.05, 2.75, 1.35,
             "Action Manifest Bus",
             "Redis Channel (orchestreca_actions)\nTransactional Rollback Context",
             facecolor="#dee2ff", edgecolor="#3f37c9", title_size=9.5, sub_size=8.0)

    draw_box(2.75, 1.05, 2.55, 1.35,
             "Action Executor",
             "TypeScript Microservice\nMQTT / REST / Webhook Dispatch",
             facecolor="#caf0f8", edgecolor="#0077b6", title_size=9.6, sub_size=8.0)

    draw_box(8.75, 0.55, 4.20, 1.15,
             "SQLite Audit & Compliance Store",
             "Decoupled Asynchronous Side-Path (Non-Blocking Task Queue)\nLogs Triggered Actions & Suppressed Conflicts",
             facecolor="#e9ecef", edgecolor="#495057", linestyle="--", title_size=9.5, sub_size=7.8)

    # 8. Arrows & Data Flows
    # Sensors -> MQTT
    draw_arrow(2.10, 5.15, 2.92, 5.15, "Raw Telemetry", color="#2d6a4f", label_offset=(0, 0.22))
    # MQTT -> Go Adapter
    draw_arrow(4.02, 5.67, 4.02, 6.00, "Sub (#)", color="#1b4332", label_offset=(0.42, 0.0))
    # Go Adapter -> Redis Stream
    draw_arrow(5.12, 6.51, 5.82, 6.51, "Normalized\nJSON", color="#c9184a", label_offset=(0.0, 0.28))
    # Redis Stream -> Core Step 1
    draw_arrow(8.22, 6.45, 8.95, 4.85, "Async\nConsume", color="#c9184a", rad=-0.15, label_offset=(-0.05, 0.25))
    # Policy Store -> Core Step 1
    draw_arrow(10.85, 6.00, 10.85, 5.12, "Load / Cache P_active", color="#0077b6", label_offset=(0.82, 0.02))
    # Core Step 1 -> Core Step 2
    draw_arrow(10.85, 4.30, 10.85, 4.14, "", color="#92400e", lw=1.5)
    # Core Step 2 <-> Temporal State Store
    draw_arrow(8.95, 3.75, 8.22, 5.05, "Get/Set/Del τ_0\nO(1) State", color="#a4161a", style="<|-|>", rad=0.12, label_offset=(-0.12, -0.28))
    # Core Step 2 -> Core Step 3
    draw_arrow(10.85, 3.32, 10.85, 3.16, "", color="#92400e", lw=1.5)
    # Core Step 3 -> Action Manifest Bus
    draw_arrow(8.95, 2.65, 8.40, 1.85, "Admitted\nManifests A*", color="#3f37c9", rad=-0.12, label_offset=(-0.15, 0.28))
    # Action Manifest Bus -> Action Executor
    draw_arrow(5.65, 1.72, 5.30, 1.72, "Pub/Sub", color="#3f37c9", label_offset=(0.0, 0.22))
    # Action Executor -> Physical Actuators
    draw_arrow(2.75, 1.72, 2.10, 1.72, "Actuator\nCmds", color="#0077b6", label_offset=(0.0, 0.24))
    # Core Step 3 -> Async Audit Log (Dashed Side-Path)
    draw_arrow(10.85, 2.38, 10.85, 1.70, "Async Side-Path\n(Non-Blocking)", color="#495057", linestyle="--", label_offset=(0.88, 0.0))

    plt.tight_layout()
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"Saved publication-grade architecture diagram to {output_path}")

if __name__ == "__main__":
    from pathlib import Path

    generate_architecture_diagram(str(Path(__file__).resolve().parent / "architecture.png"))
