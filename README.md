<div align="center">

# 🏥 Predictive Maintenance of Medical Equipment
## 🔬 Real-Time Failure Detection Using Machine Learning

[![Python](https://img.shields.io/badge/Python-3.8+-blue.svg?style=for-the-badge&logo=python)](https://www.python.org/downloads/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-orange.svg?style=for-the-badge&logo=apache-kafka)](https://kafka.apache.org/)
[![TensorFlow](https://img.shields.io/badge/TensorFlow-ML-FF6F00.svg?style=for-the-badge&logo=tensorflow)](https://www.tensorflow.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg?style=for-the-badge)](LICENSE)

### *Empowering Healthcare Through Predictive Intelligence*

</div>

---

## 📋 Overview

An intelligent predictive maintenance system for medical equipment that leverages real-time data streaming, machine learning, and automated anomaly detection to predict equipment failures before they occur. This system minimizes unplanned downtime, reduces maintenance costs, and ensures continuous medical services for improved patient safety.

---

## 🎯 Key Features

<table>
<tr>
<td width="50%">

### 🔄 Real-Time Data Streaming
Apache Kafka-based continuous data ingestion from medical equipment sensors

</td>
<td width="50%">

### 🤖 Machine Learning Models
SVM and ANN for accurate failure prediction with 86-90% accuracy

</td>
</tr>
<tr>
<td width="50%">

### 🚨 Automated Alerts
Instant notifications when anomalies or potential failures are detected

</td>
<td width="50%">

### 📊 Interactive Dashboard
Real-time monitoring with visual analytics and equipment health status

</td>
</tr>
<tr>
<td width="50%">

### 🧬 Synthetic Data Generation
MedGAN-based realistic medical equipment dataset creation

</td>
<td width="50%">

### 🎯 Multi-Class Classification
Predicts failure types and severity levels (Low/Medium/High)

</td>
</tr>
</table>

---

## 🏗️ System Architecture

<div align="center">

```mermaid
graph LR
    A[📡 Sensors] --> B[🔄 Data Collection]
    B --> C[🧹 Preprocessing]
    C --> D[💾 File Storage]
    D --> E[📨 Kafka Streaming]
    E --> F[🤖 ML Models]
    F --> G{⚠️ Failure?}
    G -->|Yes| H[🚨 Alert System]
    G -->|No| I[✅ Continue Monitoring]
    H --> J[👨‍🔧 Technicians]
    J --> K[🔧 Maintenance]
    K --> A
```

</div>

### 🔧 Component Breakdown

| Layer | Component | Technology | Function |
|-------|-----------|------------|----------|
| 1️⃣ | **Data Acquisition** | IoT Sensors, Python | Continuous collection of operational data |
| 2️⃣ | **Data Preprocessing** | Pandas, NumPy, Scikit-learn | Cleaning, normalization, feature engineering |
| 3️⃣ | **Streaming Engine** | Apache Kafka | Real-time data streaming and message processing |
| 4️⃣ | **ML Prediction** | SVM, ANN | Failure prediction (86.43% & 90.67% accuracy) |
| 5️⃣ | **Monitoring Dashboard** | Plotly, Dash/Flask | Real-time visualization with alerts |

---

## 🛠️ Technology Stack

<div align="center">

| Category | Technologies |
|----------|-------------|
| **💻 Programming** | ![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white) |
| **🤖 Machine Learning** | ![Scikit-learn](https://img.shields.io/badge/Scikit--learn-F7931E?style=for-the-badge&logo=scikit-learn&logoColor=white) ![TensorFlow](https://img.shields.io/badge/TensorFlow-FF6F00?style=for-the-badge&logo=tensorflow&logoColor=white) ![Keras](https://img.shields.io/badge/Keras-D00000?style=for-the-badge&logo=keras&logoColor=white) |
| **📊 Data Processing** | ![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white) ![NumPy](https://img.shields.io/badge/NumPy-013243?style=for-the-badge&logo=numpy&logoColor=white) |
| **🔄 Streaming** | ![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white) |
| **📈 Visualization** | ![Plotly](https://img.shields.io/badge/Plotly-3F4F75?style=for-the-badge&logo=plotly&logoColor=white) ![Dash](https://img.shields.io/badge/Dash-008DE4?style=for-the-badge&logo=plotly&logoColor=white) |
| **🔧 Development Tools** | ![Jupyter](https://img.shields.io/badge/Jupyter-F37626?style=for-the-badge&logo=jupyter&logoColor=white) ![VS Code](https://img.shields.io/badge/VS%20Code-007ACC?style=for-the-badge&logo=visual-studio-code&logoColor=white) |

</div>

---

## 📦 Installation

### ⚙️ Prerequisites

<div align="center">

| Requirement | Version | Download Link |
|------------|---------|---------------|
| 🐍 Python | 3.8+ | [Download](https://www.python.org/downloads/) |
| 🔄 Apache Kafka | 2.8+ | [Download](https://kafka.apache.org/downloads) |
| 📦 pip | Latest | [Documentation](https://pip.pypa.io/en/stable/) |

</div>

### 🚀 Setup Instructions

#### **1️⃣ Clone the repository**
```bash
git clone https://github.com/dishaskotian/Predictive-Maintenance-of-medical-equipment-failure-using-real-time-data.git
cd Predictive-Maintenance-of-medical-equipment-failure-using-real-time-data
```

#### **2️⃣ Create virtual environment**
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

#### **3️⃣ Install dependencies**
```bash
pip install -r requirements.txt
```

#### **4️⃣ Configure Kafka**
```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka Server
bin/kafka-server-start.sh config/server.properties

# Create topics
bin/kafka-topics.sh --create --topic equipment-readings --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic equipment-predictions --bootstrap-server localhost:9092
```

---

## 🚀 Usage

### 📝 Quick Start Guide

#### **1️⃣ Generate Synthetic Data**

```bash
python medgan.py
```
> 📄 Creates `synthetic_medical_equipment.csv` with realistic equipment operational data.

#### **2️⃣ Train Machine Learning Models**

```bash
python train_models.py
```
> 🎯 Trains SVM and ANN models and saves them as `svm_model.pkl` and `ann_model.h5`.

#### **3️⃣ Start Kafka Producer**

```bash
python kafka_producer.py
```
> 📨 Streams equipment data to Kafka topics.

#### **4️⃣ Start Kafka Consumer & Prediction Engine**

```bash
python kafka_consumer.py
```
> 🤖 Consumes data from Kafka and performs real-time predictions.

#### **5️⃣ Launch Dashboard**

```bash
python dashboard.py
```
> 🌐 Access the monitoring dashboard at `http://localhost:8050`

---

## 📊 Data Features

<div align="center">

### 🔍 Monitored Equipment Parameters

| Parameter | Description | Unit |
|-----------|-------------|------|
| 🆔 **Equipment ID** | Unique identifier for each device | - |
| 🏥 **Equipment Type** | Category (VITROS 5600, ECG, MRI Scanner, etc.) | - |
| 📅 **DaysCount** | Total operational days | days |
| ⏰ **DaySince** | Days since last maintenance | days |
| ⚙️ **Mechanical Performance** | Current performance level | % |
| 🌡️ **Temperature** | Operating temperature | °C |
| ⏱️ **MTBF** | Mean Time Between Failures | hours |
| ⚠️ **Critical Codes** | Error/warning codes | - |
| 🕐 **Timestamp** | Data collection time | datetime |

</div>

---

## 🎯 Model Performance

<div align="center">

### 🏆 Accuracy Metrics

| Model | Task | Accuracy | Precision | Recall |
|-------|------|----------|-----------|--------|
| 🔵 **SVM** | Binary Classification (Failure/No Failure) | **86.43%** | 85.2% | 87.1% |
| 🟢 **ANN** | Multi-Class (Failure Type) | **89.00%** | 88.5% | 89.3% |
| 🟣 **ANN** | Multi-Class (Severity Level) | **90.67%** | 90.1% | 91.2% |
| 🟡 **Random Forest** | Binary Classification | **84.50%** | 83.8% | 85.0% |
| 🔴 **XGBoost** | Binary Classification | **85.20%** | 84.5% | 85.8% |

</div>

---

## 📈 Dashboard Features

<table>
<tr>
<td width="33%" align="center">

### 📊 Real-Time Status
Live equipment health monitoring with instant updates

</td>
<td width="33%" align="center">

### 🎮 Simulation Controls
Sequential, Real-time, Gradual/Sudden Failure modes

</td>
<td width="33%" align="center">

### 🌡️ Temperature Monitoring
Time-series temperature tracking with alerts

</td>
</tr>
<tr>
<td width="33%" align="center">

### 📉 Failure Distribution
Visual breakdown of failure categories

</td>
<td width="33%" align="center">

### 🚨 Active Alerts
High-priority notifications with severity labels

</td>
<td width="33%" align="center">

### 📝 Recent Predictions
Historical prediction logs with timestamps

</td>
</tr>
</table>

---

## 🔧 Configuration

Edit `config.yaml` to customize system parameters:

```yaml
# Kafka Configuration
kafka:
  bootstrap_servers: localhost:9092
  topics:
    readings: equipment-readings
    predictions: equipment-predictions

# Model Paths
models:
  svm_path: models/svm_model.pkl
  ann_path: models/ann_model.h5

# Alert Thresholds
thresholds:
  temperature_max: 50        # °C
  mechanical_performance_min: 70  # %
  mtbf_min: 50              # hours
```

---

## 📖 Project Structure

```
📦 Predictive-Maintenance-of-medical-equipment
├── 📁 bin/                    # Shell scripts for Kafka
├── 📁 config/                 # Configuration files
├── 📁 data/                   # Datasets
│   └── 📄 synthetic_medical_equipment.csv
├── 📁 models/                 # Trained ML models
│   ├── 🤖 svm_model.pkl
│   └── 🧠 ann_model.h5
├── 📁 src/
│   ├── 🧬 medgan.py          # Synthetic data generation
│   ├── 🎯 train_models.py    # Model training scripts
│   ├── 📨 kafka_producer.py  # Data streaming
│   ├── 🔄 kafka_consumer.py  # Real-time prediction
│   └── 📊 dashboard.py       # Visualization interface
├── 📄 requirements.txt       # Python dependencies
├── 📖 README.md             # This file
└── 📜 LICENSE               # MIT License
```

---

## 👥 Team

<div align="center">

### 🎓 **PES University, Bangalore**
**Department of Computer Science and Engineering**

<table>
<tr>
<td align="center" width="25%">
<img src="https://github.com/identicons/team1.png" width="100px;" alt=""/><br />
<sub><b>Chinmayi C H</b></sub><br />
<sub>PES2UG22CS149</sub>
</td>
<td align="center" width="25%">
<img src="https://github.com/identicons/team2.png" width="100px;" alt=""/><br />
<sub><b>Disha S Kotian</b></sub><br />
<sub>PES2UG22CS185</sub>
</td>
<td align="center" width="25%">
<img src="https://github.com/identicons/team3.png" width="100px;" alt=""/><br />
<sub><b>Durgadeepa P</b></sub><br />
<sub>PES2UG22CS189</sub>
</td>
<td align="center" width="25%">
<img src="https://github.com/identicons/team4.png" width="100px;" alt=""/><br />
<sub><b>Chetan Donawadi</b></sub><br />
<sub>PES2UG23CS809</sub>
</td>
</tr>
</table>

### 👨‍🏫 **Supervisor**
**Prof. Nivedita Kasturi** - *Assistant Professor*

</div>

---

## 📄 Publication

<div align="center">

### 📝 **Research Paper Status**

**Status**: 🟡 Paper Drafted (In Progress)

*Chetan Donawadi, Chinmayi C H, Disha S Kotian, Durgadeepa P.*  
**"Predictive Maintenance of Medical Equipment Failure Through Real Time Data"**  
*2025*

</div>

---

## 🎓 Academic Information

<div align="center">

| Field | Details |
|-------|---------|
| 📚 **Course** | UE22CS441A – Capstone Project Phase - 3 |
| 🎯 **Program** | Bachelor of Technology in Computer Science & Engineering |
| 📅 **Period** | Aug - Nov 2025 |
| 🏛️ **Institution** | PES University, Electronic City, Bengaluru – 560 100 |

</div>

---

## 🤝 Contributing

We welcome contributions! Here's how you can help:

<div align="center">

### 🔄 **Contribution Process**

</div>

1️⃣ **Fork** the repository  
2️⃣ **Create** a feature branch
```bash
git checkout -b feature/AmazingFeature
```
3️⃣ **Commit** your changes
```bash
git commit -m 'Add some AmazingFeature'
```
4️⃣ **Push** to the branch
```bash
git push origin feature/AmazingFeature
```
5️⃣ **Open** a Pull Request

---

## 📝 License

<div align="center">

This project is licensed under the **MIT License**

See the [LICENSE](LICENSE) file for details

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://opensource.org/licenses/MIT)

</div>

---

## 🙏 Acknowledgments

<div align="center">

### 🌟 **Special Thanks To**

</div>

- 👨‍🏫 **Prof. Nivedita Kasturi** - Continuous guidance and support
- 👩‍⚕️ **Dr. Supriya** (Department of Biochemistry) - Medical equipment insights
- 👩‍💼 **Dr. Vandana M. Ladwani** - Capstone Project Coordinator
- 👨‍💼 **Dr. Sandesh B J** - Chairperson, CSE Department
- 🏛️ **PES University** - Resources and infrastructure

---

## 📧 Contact

<div align="center">

### 💬 **Get in Touch**

[![GitHub](https://img.shields.io/badge/GitHub-Repository-181717?style=for-the-badge&logo=github)](https://github.com/dishaskotian/Predictive-Maintenance-of-medical-equipment-failure-using-real-time-data.)
[![Email](https://img.shields.io/badge/Contact-Issues-EA4335?style=for-the-badge&logo=gmail)](https://github.com/dishaskotian/Predictive-Maintenance-of-medical-equipment-failure-using-real-time-data./issues)

</div>

---

## 🔮 Future Work

<div align="center">

### 🚀 **Planned Enhancements**

</div>

<table>
<tr>
<td width="50%">

#### ☁️ **Cloud Deployment**
- AWS/Google Cloud/Azure integration
- Multi-region scalability
- Serverless architecture

</td>
<td width="50%">

#### 🧠 **Advanced Models**
- LSTM networks for time-series
- CNN for complex patterns
- Ensemble learning methods

</td>
</tr>
<tr>
<td width="50%">

#### 🏥 **Real IoT Integration**
- Partnership with hospitals
- Authentic sensor datasets
- Live equipment monitoring

</td>
<td width="50%">

#### 🔄 **Continuous Learning**
- Automated model retraining
- Feedback loop integration
- Adaptive threshold tuning

</td>
</tr>
</table>

---

<div align="center">


### ⚕️ **Built with ❤️ for Safer Healthcare Through Predictive Intelligence**

![Made with Love](https://img.shields.io/badge/Made%20with-❤️-red?style=for-the-badge)
![Python](https://img.shields.io/badge/Python-Power-blue?style=for-the-badge&logo=python)
![AI](https://img.shields.io/badge/AI-Driven-green?style=for-the-badge)

**⭐ If you find this project helpful, please consider giving it a star!**

</div>
