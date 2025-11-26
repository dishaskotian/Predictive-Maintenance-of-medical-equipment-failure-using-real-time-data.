from kafka import KafkaConsumer, KafkaProducer
import json
import joblib
import numpy as np
import pandas as pd
from tensorflow.keras.models import load_model
import logging
import time
from datetime import datetime
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class MLModelLoader:
    """Class to load and manage ML models"""
    def __init__(self, model_dir='models'):
        self.model_dir = model_dir
        self.load_models()
    
    def load_models(self):
        """Load all saved models and preprocessing objects"""
        try:
            self.svm_model = joblib.load(f'{self.model_dir}/svm_model.pkl')
            self.ann_model = load_model(f'{self.model_dir}/ann_model.h5')
            self.scaler = joblib.load(f'{self.model_dir}/scaler.pkl')
            self.label_encoder_type = joblib.load(f'{self.model_dir}/label_encoder_type.pkl')
            self.label_encoder_sev = joblib.load(f'{self.model_dir}/label_encoder_sev.pkl')
            self.thresholds = joblib.load(f'{self.model_dir}/thresholds.pkl')
            
            self.features = ['Critical Modes', 'DaysCount', 'DaySince', '% Mech', 
                           'Temperature', 'Time', 'MTBF_CriticalCodes']
            
            logger.info("Models loaded successfully")
        except Exception as e:
            logger.error(f"Error loading models: {e}")
            raise
    
    def predict(self, features_dict):
        """Make predictions on incoming data"""
        try:
            
            df_input = pd.DataFrame([features_dict])
            
           
            missing_features = [f for f in self.features if f not in df_input.columns]
            if missing_features:
                logger.warning(f"Missing features: {missing_features}")
                return None
            
            
            X_scaled = self.scaler.transform(df_input[self.features])
            
            
            failure_prob = self.svm_model.predict_proba(X_scaled)[0]
            failure_status = self.svm_model.predict(X_scaled)[0]
            
            
            type_pred = self.ann_model.predict(X_scaled, verbose=0)
            failure_type_encoded = np.argmax(type_pred, axis=1)[0]
            failure_type = self.label_encoder_type.inverse_transform([failure_type_encoded])[0]
            
            
            severity = self._calculate_severity(features_dict, failure_prob[1])
            
            prediction_result = {
                'timestamp': datetime.now().isoformat(),
                'equipment_data': features_dict,
                'predictions': {
                    'failure_status': int(failure_status),
                    'failure_probability': float(failure_prob[1]),
                    'failure_type': failure_type,
                    'failure_severity': severity,
                    'confidence': float(np.max(type_pred))
                }
            }
            
            return prediction_result
            
        except Exception as e:
            logger.error(f"Error making prediction: {e}")
            return None
    
    def _calculate_severity(self, features_dict, failure_probability):
        """Calculate failure severity based on both feature values AND ML prediction"""
        mech_pct = features_dict.get('% Mech', 0)
        temp = features_dict.get('Temperature', 0)
        
    
        threshold_severity = self._get_threshold_severity(mech_pct, temp)
        
     
        if failure_probability < 0.7: 
            if threshold_severity == 'High':
                return 'Medium'  
            else:
                return 'Low'     
                
        elif failure_probability > 0.99:  
            return 'High'
            
        elif failure_probability > 0.9:
            return 'Medium'
        else:
            return 'Low'
    
    def _get_threshold_severity(self, mech_pct, temp):
        """Original threshold-based severity calculation"""
        if mech_pct > 0.8 or temp > 50:
            return 'High'
        elif mech_pct > 0.6 or temp > 40:
            return 'Medium'
        else:
            return 'Low'

class AlertSystem:
    """Class to handle failure alerts"""
    def __init__(self):
        
        self.smtp_server = "smtp.gmail.com"
        self.smtp_port = 587
        self.email_user = "your_email@gmail.com"
        self.email_password = "your_password"
        self.alert_recipients = ["admin@company.com", "maintenance@company.com"]
        
    def send_alert(self, prediction_result):
        """Send failure alert via email"""
        try:
            predictions = prediction_result['predictions']
            
            
            if predictions['failure_status'] == 1 and predictions['failure_probability'] > 0.7:
                subject = f"EQUIPMENT FAILURE ALERT - {predictions['failure_severity']} Severity"
                
                body = f"""
                EQUIPMENT FAILURE PREDICTION ALERT
                
                Timestamp: {prediction_result['timestamp']}
                
                Prediction Details:
                - Failure Status: {'FAILURE DETECTED' if predictions['failure_status'] else 'NORMAL'}
                - Failure Probability: {predictions['failure_probability']:.2%}
                - Failure Type: {predictions['failure_type']}
                - Failure Severity: {predictions['failure_severity']}
                - Confidence: {predictions['confidence']:.2%}
                
                Equipment Data:
                {json.dumps(prediction_result['equipment_data'], indent=2)}
                
                Please take immediate action for maintenance.
                """
                
                self._send_email(subject, body)
                logger.info(f"Alert sent for high failure probability: {predictions['failure_probability']:.2%}")
                
        except Exception as e:
            logger.error(f"Error sending alert: {e}")
    
    def _send_email(self, subject, body):
        """Send email notification"""
        try:
            msg = MIMEMultipart()
            msg['From'] = self.email_user
            msg['To'] = ", ".join(self.alert_recipients)
            msg['Subject'] = subject
            
            msg.attach(MIMEText(body, 'plain'))
            
            server = smtplib.SMTP(self.smtp_server, self.smtp_port)
            server.starttls()
            server.login(self.email_user, self.email_password)
            text = msg.as_string()
            server.sendmail(self.email_user, self.alert_recipients, text)
            server.quit()
            
        except Exception :
           pass

class KafkaMLConsumer:
    """Main Kafka consumer with ML model integration"""
    def __init__(self):
        self.ml_loader = MLModelLoader()
        self.alert_system = AlertSystem()
        
        
        self.consumer = KafkaConsumer(
            'equipment-readings',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id="ml-consumer-group",
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
       
        self.producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        logger.info("Kafka ML Consumer initialized")
    
    def process_message(self, message_value):
        """Process incoming Kafka message with ML prediction"""
        try:
            logger.info(f"Processing message: {message_value}")
            
            
            prediction_result = self.ml_loader.predict(message_value)
            
            if prediction_result:
                
                self.producer.send('equipment-predictions', value=prediction_result)
                
                
                self.alert_system.send_alert(prediction_result)
                
               
                predictions = prediction_result['predictions']
                logger.info(
                    f"Prediction - Status: {predictions['failure_status']}, "
                    f"Probability: {predictions['failure_probability']:.3f}, "
                    f"Type: {predictions['failure_type']}, "
                    f"Severity: {predictions['failure_severity']}"
                )
                
                return prediction_result
            else:
                logger.warning("Failed to make prediction")
                return None
                
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            return None
    
    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logger.info("Starting Kafka consumer for ML predictions...")
        
        try:
            for message in self.consumer:
                self.process_message(message.value)
                
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()
            self.producer.close()
            logger.info("Consumer and producer closed")


class DashboardMonitor:
    """Simple dashboard for monitoring predictions"""
    def __init__(self):
        self.consumer = KafkaConsumer(
            'equipment-predictions',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='latest',
            group_id="dashboard-group",
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
    
    def start_monitoring(self):
        """Start monitoring predictions for dashboard"""
        print("\n=== EQUIPMENT FAILURE PREDICTION DASHBOARD ===")
        print("Monitoring real-time predictions...\n")
        
        try:
            for message in self.consumer:
                prediction = message.value
                self._display_prediction(prediction)
                
        except KeyboardInterrupt:
            print("\nDashboard stopped")
        finally:
            self.consumer.close()
    
    def _display_prediction(self, prediction):
        """Display prediction on dashboard"""
        timestamp = prediction['timestamp']
        preds = prediction['predictions']
        
        status_icon = "🔴" if  preds['failure_probability'] > 0.99 else "🟢"
        severity_color = {
            'High': '🔴',
            'Medium': '🟡', 
            'Low': '🟢'
        }
        
        print(f"{status_icon} [{timestamp[:19]}] | "
              f"Failure: {abs(preds['failure_probability'] - 0.5):.1%} | "
              f"Type: {preds['failure_type']} | "
              f"Severity: {severity_color.get(preds['failure_severity'], '⚪')} {preds['failure_severity']}")

if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "dashboard":
       
        dashboard = DashboardMonitor()
        dashboard.start_monitoring()
    else:
        
        consumer = KafkaMLConsumer()
        consumer.start_consuming()