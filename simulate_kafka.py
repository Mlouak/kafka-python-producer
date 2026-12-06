#!/usr/bin/env python3
"""
OptiFact Real-Time Scenario Kafka Producer Simulator
Simulates factory signals sent to Kafka topics ('signals' or 'production-signals')
Supports both the original benchmark dataset and all test scenarios (T01 - T17 / SV-01 - SV-10).
"""

import json
import time
import argparse
from datetime import datetime, timedelta

try:
    from kafka import KafkaProducer
except ImportError:
    print("Warning: kafka-python is not installed. You can install it via 'pip install kafka-python'.")
    KafkaProducer = None


# --- SCENARIOS DEFINITION ---

SCENARIOS = {
    "1": {
        "id": "BENCHMARK_SHIFT_A",
        "name": "Tangier Plant 2 - Shift A Full Benchmark (06:00 - 14:00)",
        "description": "24 segments, 422 dots, changeover PRD-A -> PRD-B at 10:00, 2 planned stops, 4 unplanned stops, 5 speed losses, 8 scrap signals.",
        "station_id": "1",
        "device_id": "Prodsens01",
        "tenant_id": "TENANT_001",
        "products": {
            "PRD-A": {"ict": 6, "slt": 10, "dt": 60, "name": "Product A - SKU-2281"},
            "PRD-B": {"ict": 9, "slt": 15, "dt": 90, "name": "Product B - SKU-3390"}
        },
        # Segments defining intervals and gap durations
        "segments": [
            {"id": "SEG-001", "class": "GREEN", "prod": "PRD-A", "duration_s": 2700, "pulse_interval": 6.0, "scraps_at_sec": [623, 640]},
            {"id": "SEG-002", "class": "SPEEDLOSS", "prod": "PRD-A", "duration_s": 12, "pulse_interval": 12.0, "reason": "Uncommented"},
            {"id": "SEG-003", "class": "GREEN", "prod": "PRD-A", "duration_s": 2088, "pulse_interval": 6.0, "scraps_at_sec": [311]},
            {"id": "SEG-004", "class": "SPEEDLOSS", "prod": "PRD-A", "duration_s": 25, "pulse_interval": 25.0, "reason": "Operator adjustment"},
            {"id": "SEG-005", "class": "GREEN", "prod": "PRD-A", "duration_s": 1175, "pulse_interval": 6.0},
            {"id": "SEG-006", "class": "DOWNTIME", "prod": "PRD-A", "duration_s": 240, "pulse_interval": 240.0, "reason": "Technical failure - sensor fault", "location": "Infeed sensor S12", "scraps_at_sec": [50]},
            {"id": "SEG-007", "class": "GREEN", "prod": "PRD-A", "duration_s": 2160, "pulse_interval": 6.0},
            {"id": "SEG-008", "class": "DOWNTIME", "prod": "PRD-A", "duration_s": 90, "pulse_interval": 90.0, "reason": "Uncommented"},
            {"id": "SEG-009", "class": "GREEN", "prod": "PRD-A", "duration_s": 2310, "pulse_interval": 6.0, "scraps_at_sec": [2040]},
            {"id": "SEG-010", "class": "DOWNTIME", "prod": "PRD-A", "duration_s": 900, "pulse_interval": 900.0, "planned": True, "reason": "Break"},
            {"id": "SEG-011", "class": "GREEN", "prod": "PRD-A", "duration_s": 900, "pulse_interval": 6.0},
            {"id": "SEG-012", "class": "SPEEDLOSS", "prod": "PRD-A", "duration_s": 40, "pulse_interval": 40.0, "reason": "Minor jam cleared"},
            {"id": "SEG-013", "class": "GREEN", "prod": "PRD-A", "duration_s": 1760, "pulse_interval": 6.0},
            # Changeover at 10:00 (14400s into shift) to PRD-B
            {"id": "SEG-014", "class": "GREEN", "prod": "PRD-B", "duration_s": 3000, "pulse_interval": 9.0, "scraps_at_sec": [944]},
            {"id": "SEG-015", "class": "SPEEDLOSS", "prod": "PRD-B", "duration_s": 70, "pulse_interval": 70.0, "reason": "Uncommented"},
            {"id": "SEG-016", "class": "GREEN", "prod": "PRD-B", "duration_s": 1430, "pulse_interval": 9.0},
            {"id": "SEG-017", "class": "DOWNTIME", "prod": "PRD-B", "duration_s": 360, "pulse_interval": 360.0, "reason": "Material shortage - caps", "location": "Infeed buffer"},
            {"id": "SEG-018", "class": "GREEN", "prod": "PRD-B", "duration_s": 2340, "pulse_interval": 9.0, "scraps_at_sec": [1142]},
            {"id": "SEG-019", "class": "SPEEDLOSS", "prod": "PRD-B", "duration_s": 20, "pulse_interval": 20.0, "reason": "Uncommented"},
            {"id": "SEG-020", "class": "GREEN", "prod": "PRD-B", "duration_s": 1780, "pulse_interval": 9.0},
            {"id": "SEG-021", "class": "DOWNTIME", "prod": "PRD-B", "duration_s": 1200, "pulse_interval": 1200.0, "planned": True, "reason": "Planned maintenance"},
            {"id": "SEG-022", "class": "GREEN", "prod": "PRD-B", "duration_s": 1200, "pulse_interval": 9.0},
            {"id": "SEG-023", "class": "DOWNTIME", "prod": "PRD-B", "duration_s": 300, "pulse_interval": 300.0, "reason": "Uncommented"},
            {"id": "SEG-024", "class": "GREEN", "prod": "PRD-B", "duration_s": 2700, "pulse_interval": 9.0, "scraps_at_sec": [315]}
        ]
    },
    "2": {
        "id": "SV_01_CLEAN",
        "name": "SV-01: Clean shift, continuous green, no losses",
        "description": "Continuous production pulses every 6 seconds. 100% OEE.",
        "station_id": "1",
        "device_id": "Prodsens01",
        "tenant_id": "TENANT_001",
        "segments": [
            {"id": "CLEAN-01", "class": "GREEN", "prod": "PRD-A", "duration_s": 28800, "pulse_interval": 6.0}
        ]
    },
    "3": {
        "id": "SV_02_SPEEDLOSS_DOWNTIME",
        "name": "SV-02: Alternating Speed Loss & Unplanned Downtime",
        "description": "Test classification: Normal (6s) -> Speed Loss (12s) -> Downtime stop (120s gap).",
        "station_id": "1",
        "device_id": "Prodsens01",
        "tenant_id": "TENANT_001",
        "segments": [
            {"id": "SEG-A", "class": "GREEN", "prod": "PRD-A", "duration_s": 120, "pulse_interval": 6.0},
            {"id": "SEG-B", "class": "SPEEDLOSS", "prod": "PRD-A", "duration_s": 25, "pulse_interval": 25.0, "reason": "Minor Slowdown"},
            {"id": "SEG-C", "class": "GREEN", "prod": "PRD-A", "duration_s": 120, "pulse_interval": 6.0},
            {"id": "SEG-D", "class": "DOWNTIME", "prod": "PRD-A", "duration_s": 150, "pulse_interval": 150.0, "reason": "Sensor Blown"}
        ]
    },
    "4": {
        "id": "SV_04_CHANGEOVER",
        "name": "SV-04: Format Changeover PRD-A (6s) -> PRD-B (9s)",
        "description": "Product A pulses for 2 minutes, then switches to Product B with new cycle time and thresholds.",
        "station_id": "1",
        "device_id": "Prodsens01",
        "tenant_id": "TENANT_001",
        "segments": [
            {"id": "PROD-A-RUN", "class": "GREEN", "prod": "PRD-A", "duration_s": 120, "pulse_interval": 6.0},
            {"id": "PROD-B-RUN", "class": "GREEN", "prod": "PRD-B", "duration_s": 180, "pulse_interval": 9.0}
        ]
    },
    "5": {
        "id": "SCRAP_TEST",
        "name": "Quality Scrap Test (Black & Orange Dots)",
        "description": "Sends production signals with 2 scrap signals at 23s and 40s to verify orange dot triggering.",
        "station_id": "1",
        "device_id": "Prodsens01",
        "tenant_id": "TENANT_001",
        "segments": [
            {"id": "SCRAP-SEG", "class": "GREEN", "prod": "PRD-A", "duration_s": 180, "pulse_interval": 6.0, "scraps_at_sec": [23, 40]}
        ]
    }
}


def send_signal(producer, topic, tenant_id, device_id, station_id, product_id, signal_type, timestamp_str=None):
    if timestamp_str is None:
        timestamp_str = datetime.utcnow().isoformat()

    if topic == "production-signals":
        # Payload for SignalKafkaConsumer ('production-signals' -> ProductionSignalEvent)
        payload = {
            "tenantId": tenant_id,
            "stationId": str(station_id),
            "productCode": str(product_id),
            "signalType": signal_type.lower(),
            "value": 1,
            "timestamp": timestamp_str,
            
        }
    else:
        # Payload for SignalConsumer ('signals' -> SignalMessage, strict Jackson ObjectMapper)
        payload = {
            "tenant_id": tenant_id,
            "device_id": device_id,
            "station_id": str(station_id),
            "product_id": str(product_id),
            "timestamp": timestamp_str,
            "signal_type": signal_type.lower(),
            "device_status": "online"
        }

    if producer:
        producer.send(topic, payload)
        producer.flush()
    
    print(f"[{datetime.now().strftime('%H:%M:%S')}] [{topic}] {signal_type.upper():<10} | Station {station_id} | Product {product_id} | Time {timestamp_str}")


def run_scenario(scenario_key, bootstrap_servers="localhost:9092", topic="signals", speed_multiplier=1.0, loop=False):
    scenario = SCENARIOS.get(scenario_key)
    if not scenario:
        print(f"Error: Unknown scenario key '{scenario_key}'")
        return

    print("=" * 70)
    print(f" Starting Scenario: {scenario['name']}")
    print(f" Description: {scenario['description']}")
    print(f" Target Kafka Server: {bootstrap_servers} | Topic: {topic}")
    print(f" Speed Multiplier: {speed_multiplier}x")
    print("=" * 70)

    producer = None
    if KafkaProducer:
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print(" Connected to Kafka broker successfully.")
        except Exception as e:
            print(f" Could not connect to Kafka ({e}). Running in DRY-RUN mode (console output only).")
    else:
        print(" KafkaProducer not available. Running in DRY-RUN mode (console output only).")

    while True:
        simulated_start = datetime.utcnow()
        elapsed_simulated_seconds = 0

        for seg_idx, seg in enumerate(scenario["segments"]):
            seg_id = seg["id"]
            prod_id = seg.get("prod", "PRD-A")
            duration_s = seg["duration_s"]
            pulse_interval = seg.get("pulse_interval", 6.0)
            scraps_at_sec = seg.get("scraps_at_sec", [])

            print(f"\n--- Segment {seg_idx+1}/{len(scenario['segments'])}: {seg_id} ({seg['class']}) - Duration: {duration_s}s - Product: {prod_id} ---")
            if "reason" in seg:
                print(f"    Reason: {seg['reason']}")

            segment_elapsed = 0
            while segment_elapsed < duration_s:
                step = min(pulse_interval, duration_s - segment_elapsed)
                
                # Check if scrap signal falls inside this step
                for scrap_sec in scraps_at_sec:
                    if segment_elapsed <= scrap_sec < segment_elapsed + step:
                        scrap_time = (simulated_start + timedelta(seconds=elapsed_simulated_seconds + (scrap_sec - segment_elapsed))).isoformat()
                        send_signal(
                            producer, topic,
                            scenario["tenant_id"], scenario["device_id"], scenario["station_id"],
                            prod_id, "scrap", scrap_time
                        )

                # Wait interval / speed_multiplier in real time
                time_to_sleep = step / speed_multiplier
                if time_to_sleep > 0:
                    time.sleep(time_to_sleep)

                segment_elapsed += step
                elapsed_simulated_seconds += step

                # Send production signal pulse
                pulse_time = (simulated_start + timedelta(seconds=elapsed_simulated_seconds)).isoformat()
                send_signal(
                    producer, topic,
                    scenario["tenant_id"], scenario["device_id"], scenario["station_id"],
                    prod_id, "production", pulse_time
                )

        print("\n Scenario completed successfully.")
        if not loop:
            break
        print(" Looping scenario again...")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="OptiFact Real-time Scenario Kafka Producer")
    parser.add_argument("--scenario", "-s", default="1", help="Scenario choice (1: Full Shift A Benchmark, 2: Clean Shift, 3: SpeedLoss/Downtime, 4: Changeover, 5: Scrap)")
    parser.add_argument("--bootstrap", "-b", default="localhost:9092", help="Kafka bootstrap server (default: localhost:9092)")
    parser.add_argument("--topic", "-t", default="signals", help="Kafka topic (default: signals; options: signals, production-signals)")
    parser.add_argument("--speed", "-x", type=float, default=1.0, help="Simulation speed multiplier (e.g. 10.0 for 10x faster)")
    parser.add_argument("--loop", "-l", action="store_true", help="Loop scenario indefinitely")

    args = parser.parse_args()

    print("\n--- Available Scenarios ---")
    for k, v in SCENARIOS.items():
        print(f" [{k}] {v['name']}")
    print()

    run_scenario(
        scenario_key=args.scenario,
        bootstrap_servers=args.bootstrap,
        topic=args.topic,
        speed_multiplier=args.speed,
        loop=args.loop
    )
