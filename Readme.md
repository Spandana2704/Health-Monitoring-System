# 🏥 Real-Time Health Monitoring System

## 📁 Project Folder Structure
D:\health_monitoring_system
│
├── producer/
│ └── patient_simulator.py
│
├── consumer/
│ └── spark_consumer.py
│
├── dashboard/
│ ├── app.py
│ └── templates/
│ └── dashboard.html
│
├── venv/
└── README.md

text

## 🚀 How to Execute (Step by Step)

### Step 1: Start Kafka (2 Terminals)

**Terminal 1 - Zookeeper:**
```bash
cd D:\kafka
bin\windows\zookeeper-server-start.bat config\zookeeper.properties

Terminal 2 - Kafka Broker:
bash
cd D:\kafka
bin\windows\kafka-server-start.bat config\server.properties

Step 2: Create Kafka Topic (Run Once)
Terminal 3:
bash
cd D:\kafka
bin\windows\kafka-topics.bat --create --topic health_vitals --bootstrap-server 127.0.0.1:9092 --partitions 3 --replication-factor 1

Step 3: Run Producer (Generate Patient Data)
Terminal 4:
bash
cd D:\health_monitoring_system
venv\Scripts\activate
python producer\patient_simulator.py

Step 4: Run Dashboard (Web UI)
Terminal 5:
bash
cd D:\health_monitoring_system
venv\Scripts\activate
python dashboard\app.py

Step 5: Open Browser
Go to: http://localhost:5000

Step 6: (Optional) Run Spark Analytics
Terminal 6:
bash
cd D:\health_monitoring_system
venv\Scripts\activate
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 consumer\spark_consumer.py

⚡ What You'll See
Producer Terminal: Patient vitals being generated every 2 seconds

Dashboard Browser: Live patient data + alerts + charts

Spark Terminal: Advanced analytics output (if running)

📝 Files Overview
File	Purpose
producer/patient_simulator.py	Generates fake patient vitals
dashboard/app.py	Flask web server
dashboard/templates/dashboard.html	Web UI with charts
consumer/spark_consumer.py	Spark analytics (optional)

