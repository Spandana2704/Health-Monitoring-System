from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='127.0.0.1:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

patients = ['P001', 'P002', 'P003', 'P004', 'P005']

print("🚀 Starting Patient Health Simulator...")
print("Sending vitals to Kafka topic: health_vitals\n")

while True:
    vitals = {
        'patient_id': random.choice(patients),
        'heart_rate': random.randint(55, 130),
        'temperature': round(random.uniform(36.0, 40.0), 1),
        'systolic_bp': random.randint(80, 160),
        'diastolic_bp': random.randint(60, 100),
        'oxygen_saturation': random.randint(88, 100),
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    }
    
    producer.send('health_vitals', value=vitals)
    producer.flush()
    
    print(f"[{vitals['timestamp']}] {vitals['patient_id']} - "
          f"HR:{vitals['heart_rate']} Temp:{vitals['temperature']}°C "
          f"BP:{vitals['systolic_bp']}/{vitals['diastolic_bp']} SpO2:{vitals['oxygen_saturation']}%")
    
    time.sleep(2)