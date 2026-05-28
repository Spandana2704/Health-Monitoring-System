from flask import Flask, render_template, jsonify
from kafka import KafkaConsumer, TopicPartition
import json
import threading
from collections import deque
from datetime import datetime
import time

app = Flask(__name__)

alerts_history = deque(maxlen=50)
current_vitals = {}
latest_vitals = None
consumer_status = "starting"  # NEW: track consumer state

def kafka_consumer_thread():
    global latest_vitals, consumer_status
    print("🔵 Thread started!")  # If you don't see this, thread isn't launching
    try:
        consumer_status = "connecting"
        print("🔵 Trying to import KafkaConsumer...")
        
        from kafka import KafkaConsumer
        print("🔵 Import OK")
        
        print("🔵 Connecting to Kafka...")
        consumer = KafkaConsumer(
            'health_vitals',
            bootstrap_servers='127.0.0.1:9092',
            group_id=None,
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            request_timeout_ms=30000,
            connections_max_idle_ms=60000,
        )
        print("🔵 Consumer created!")
        
        consumer_status = "connected"
        print("✅ Connected! Starting poll loop...")
        
        while True:
            print("🔵 Polling...")  # You should see this every 2 seconds
            records = consumer.poll(timeout_ms=2000)
            print(f"🔵 Poll returned {sum(len(v) for v in records.values())} messages")
            for tp, messages in records.items():
                for msg in messages:
                    print(f"📨 Got message: {msg.value}")
                    _process_message(msg.value)
                    
    except Exception as e:
        consumer_status = "error"
        print(f"❌ CRASH: {e}")
        import traceback
        traceback.print_exc()  # This will show the FULL error with line numbers


def _process_message(vitals):
    """Separated from the thread loop so it can be called from both places."""
    global latest_vitals
    latest_vitals = vitals
    patient_id = vitals['patient_id']
    current_vitals[patient_id] = vitals

    print(f"📊 RECEIVED: {patient_id} - HR:{vitals['heart_rate']} Temp:{vitals['temperature']}C")

    alert = None
    severity = "low"

    if vitals['heart_rate'] > 100:
        alert = f"HIGH HEART RATE: {vitals['heart_rate']} bpm"
        severity = "high"
    elif vitals['heart_rate'] < 60:
        alert = f"LOW HEART RATE: {vitals['heart_rate']} bpm"
        severity = "high"
    elif vitals['temperature'] > 38.5:
        alert = f"FEVER: {vitals['temperature']}C"
        severity = "high"
    elif vitals['temperature'] < 36.0:
        alert = f"HYPOTHERMIA: {vitals['temperature']}C"
        severity = "medium"
    elif vitals['systolic_bp'] < 90:
        alert = f"LOW BP: {vitals['systolic_bp']} mmHg"
        severity = "medium"
    elif vitals['systolic_bp'] > 140:
        alert = f"HIGH BP: {vitals['systolic_bp']} mmHg"
        severity = "high"

    if alert:
        alert_data = {
            'patient_id': patient_id,
            'alert': alert,
            'severity': severity,
            'timestamp': datetime.now().strftime('%H:%M:%S')
        }
        alerts_history.appendleft(alert_data)
        print(f"🚨 ALERT: {alert}")


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route('/')
def index():
    # Serve dashboard.html from the same directory as app.py
    return render_template('dashboard.html')

@app.route('/api/vitals')
def get_vitals():
    if latest_vitals:
        return jsonify({
            'patient_id': latest_vitals['patient_id'],
            'vitals': latest_vitals,
            'timestamp': datetime.now().strftime('%H:%M:%S')
        })
    # FIX 4: Return an empty vitals key so the JS `data.vitals` check works
    # correctly and shows the "waiting" message rather than silently failing.
    return jsonify({'vitals': None, 'status': 'waiting', 'consumer': consumer_status})

@app.route('/api/alerts')
def get_alerts():
    return jsonify(list(alerts_history))

@app.route('/api/status')
def get_status():
    return jsonify({
        'latest_vitals': latest_vitals is not None,
        'alerts_count': len(alerts_history),
        'consumer_status': consumer_status,         # more useful than True/False
    })


if __name__ == '__main__':
    print("🔵 Main starting...")
    thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    thread.start()
    print(f"🔵 Thread alive: {thread.is_alive()}")  # Must print True
    app.run(debug=False, port=5000, threaded=True)