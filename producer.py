import pandas as pd
from kafka import KafkaProducer
import json
import time
import random
import logging
from datetime import datetime


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class EnhancedKafkaProducer:
    def __init__(self, csv_file, bootstrap_servers=['localhost:9092']):
        self.csv_file = csv_file
       
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            retries=3,
            acks='all' 
        )
        
       
        self.df = pd.read_csv(csv_file)
        logger.info(f"Loaded {len(self.df)} records from {csv_file}")
        
    def send_sequential_data(self, topic='equipment-readings', delay=1.0):
        """Send data sequentially from CSV"""
        logger.info(f"Starting sequential data transmission to topic '{topic}'")
        
        try:
            for i, row in self.df.iterrows():
               
                msg = row.to_dict()
                msg['record_id'] = i
                msg['timestamp'] = datetime.now().isoformat()
                msg['source'] = 'vitros_5600'
                
                
                future = self.producer.send(topic, value=msg)
                
               
                logger.info(f"Sent record {i+1}/{len(self.df)}: {msg}")
               
                time.sleep(delay)
                
        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        except Exception as e:
            logger.error(f"Error in sequential transmission: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            
    def send_simulated_real_time(self, topic='equipment-readings', 
                                duration_minutes=30, base_delay=2.0):
        """Simulate real-time equipment data with variations"""
        logger.info(f"Starting real-time simulation for {duration_minutes} minutes")
        
        start_time = time.time()
        end_time = start_time + (duration_minutes * 60)
        record_count = 0
        
        try:
            while time.time() < end_time:
               
                base_row = self.df.sample(n=1).iloc[0]
                
               
                simulated_data = self._add_realistic_variations(base_row)
                
               
                simulated_data['record_id'] = record_count
                simulated_data['timestamp'] = datetime.now().isoformat()
                simulated_data['source'] = 'vitros_5600_live'
                simulated_data['simulation_mode'] = True
                
               
                self.producer.send(topic, value=simulated_data)
                
                logger.info(f"Sent simulated record {record_count}: "
                          f"Temp={simulated_data['Temperature']:.1f}°C, "
                          f"Mech={simulated_data['% Mech']:.2f}")
                
                record_count += 1
                
                
                delay = base_delay + random.uniform(-0.5, 1.0)
                time.sleep(max(0.1, delay))
                
        except KeyboardInterrupt:
            logger.info("Real-time simulation stopped by user")
        except Exception as e:
            logger.error(f"Error in real-time simulation: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(f"Simulation completed. Sent {record_count} records")
    
    def _add_realistic_variations(self, base_row):
        """Add realistic variations to base data"""
        data = base_row.to_dict()
        
        
        data['Temperature'] = max(20, min(60, 
            data['Temperature'] + random.uniform(-2, 2)))
        
       
        data['% Mech'] = max(0, min(1, 
            data['% Mech'] + random.uniform(-0.05, 0.05)))
        
       
        if data['Temperature'] > 45 or data['% Mech'] > 0.8:
            data['Critical Modes'] = min(10, 
                data['Critical Modes'] + random.randint(0, 2))
        
       
        data['Time'] = max(0, 
            data['Time'] + random.uniform(-1, 1))
        
        
        data['MTBF_CriticalCodes'] = max(100, 
            data['MTBF_CriticalCodes'] + random.uniform(-50, 20))
        
       
        data['DaySince'] = data['DaySince'] + random.uniform(0, 0.1)
        
        return data
    
    def send_failure_scenario(self, topic='equipment-readings', scenario='gradual'):
        """Send data simulating equipment failure scenarios"""
        logger.info(f"Starting failure scenario simulation: {scenario}")
        
        base_row = self.df.sample(n=1).iloc[0].to_dict()
        
        if scenario == 'gradual':
            self._simulate_gradual_failure(base_row, topic)
        elif scenario == 'sudden':
            self._simulate_sudden_failure(base_row, topic)
        elif scenario == 'recovery':
            self._simulate_failure_recovery(base_row, topic)
    
    def _simulate_gradual_failure(self, base_data, topic, steps=20):
        """Simulate gradual equipment deterioration"""
        logger.info("Simulating gradual failure scenario")
        
        for step in range(steps):
            data = base_data.copy()
            
           
            progress = step / steps
            
            data['Temperature'] = base_data['Temperature'] + (progress * 15)
            data['% Mech'] = base_data['% Mech'] + (progress * 0.3)
            data['Critical Modes'] = base_data['Critical Modes'] + int(progress * 5)
            data['MTBF_CriticalCodes'] = base_data['MTBF_CriticalCodes'] * (1 - progress * 0.4)
            
            
            data['record_id'] = f"gradual_failure_{step}"
            data['timestamp'] = datetime.now().isoformat()
            data['scenario'] = 'gradual_failure'
            
            self.producer.send(topic, value=data)
            logger.info(f"Gradual failure step {step+1}/{steps}: Temp={data['Temperature']:.1f}°C")
            
            time.sleep(2)
    
    def _simulate_sudden_failure(self, base_data, topic):
        """Simulate sudden equipment failure"""
        logger.info("Simulating sudden failure scenario")
        
       
        data = base_data.copy()
        data['timestamp'] = datetime.now().isoformat()
        data['scenario'] = 'before_sudden_failure'
        self.producer.send(topic, value=data)
        time.sleep(1)
        
       
        data['Temperature'] = min(80, data['Temperature'] + 25)
        data['% Mech'] = min(1.0, data['% Mech'] + 0.5)
        data['Critical Modes'] = min(10, data['Critical Modes'] + 8)
        data['MTBF_CriticalCodes'] = data['MTBF_CriticalCodes'] * 0.1
        
        data['timestamp'] = datetime.now().isoformat()
        data['scenario'] = 'sudden_failure'
        
        self.producer.send(topic, value=data)
        logger.info(f"Sudden failure triggered: Temp={data['Temperature']:.1f}°C")
    
    def _simulate_failure_recovery(self, base_data, topic):
        """Simulate equipment recovery after maintenance"""
        logger.info("Simulating failure recovery scenario")
        
       
        data = base_data.copy()
        data['Temperature'] = data['Temperature'] + 20
        data['% Mech'] = min(1.0, data['% Mech'] + 0.4)
        data['Critical Modes'] = data['Critical Modes'] + 6
        
      
        for step in range(10):
            recovery_progress = step / 10
            
            
            data['Temperature'] = (data['Temperature'] - 20) + (20 * (1 - recovery_progress))
            data['% Mech'] = (base_data['% Mech'] + 0.4) - (0.4 * recovery_progress)
            data['Critical Modes'] = int((base_data['Critical Modes'] + 6) - (6 * recovery_progress))
            
            data['record_id'] = f"recovery_{step}"
            data['timestamp'] = datetime.now().isoformat()
            data['scenario'] = 'recovery'
            
            self.producer.send(topic, value=data)
            logger.info(f"Recovery step {step+1}/10: Temp={data['Temperature']:.1f}°C")
            
            time.sleep(1.5)

def main():
    import sys
    
    
    CSV_FILE = "dataset.csv"  
    TOPIC = "equipment-readings"
    
    producer = EnhancedKafkaProducer(CSV_FILE)
    
    if len(sys.argv) > 1:
        mode = sys.argv[1].lower()
        
        if mode == "sequential":
            delay = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
            producer.send_sequential_data(TOPIC, delay)
            
        elif mode == "realtime":
            duration = int(sys.argv[2]) if len(sys.argv) > 2 else 30
            producer.send_simulated_real_time(TOPIC, duration)
            
        elif mode == "failure":
            scenario = sys.argv[2] if len(sys.argv) > 2 else 'gradual'
            producer.send_failure_scenario(TOPIC, scenario)
            
        else:
            print("Usage: python enhanced_producer.py <mode> [options]")
            print("Modes:")
            print("  sequential <delay>     - Send CSV data sequentially (delay in seconds)")
            print("  realtime <minutes>     - Simulate real-time data (duration in minutes)")
            print("  failure <scenario>     - Simulate failure (gradual/sudden/recovery)")
            print("\nExamples:")
            print("  python enhanced_producer.py sequential 2")
            print("  python enhanced_producer.py realtime 10")
            print("  python enhanced_producer.py failure gradual")
    else:
        
        print("No mode specified, running sequential mode with 1s delay")
        producer.send_sequential_data(TOPIC, 1.0)

if __name__ == "__main__":
    main()