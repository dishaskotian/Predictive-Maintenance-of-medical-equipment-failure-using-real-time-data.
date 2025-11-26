import pandas as pd
import numpy as np
import joblib
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import LabelEncoder, StandardScaler
from sklearn.svm import SVC
from sklearn.metrics import classification_report, accuracy_score
from tensorflow.keras.models import Sequential
from tensorflow.keras.layers import Dense, Dropout
from tensorflow.keras.utils import to_categorical
from imblearn.over_sampling import SMOTE
from collections import Counter
import os

class EquipmentFailureMLPipeline:
    def __init__(self, csv_path):
        self.csv_path = csv_path
        self.features = ['Critical Modes', 'DaysCount', 'DaySince', '% Mech', 
                         'Temperature', 'Time', 'MTBF_CriticalCodes']
        self.scaler = StandardScaler()
        self.label_encoder_crit = LabelEncoder()  
        self.label_encoder_type = LabelEncoder()
        self.label_encoder_sev = LabelEncoder()
        self.svm_model = None
        self.ann_model = None
        
    def load_and_preprocess_data(self):
        """Load and preprocess the dataset"""
        print("Loading and preprocessing data...")
        df = pd.read_csv(self.csv_path)
        df = df[self.features].copy()
        df.dropna(inplace=True)

       
        if df['Critical Modes'].dtype == object or isinstance(df['Critical Modes'].iloc[0], str):
            df['Critical Modes'] = self.label_encoder_crit.fit_transform(df['Critical Modes'].astype(str))

        
        if df['Time'].dtype == object:
            df['Time'] = pd.to_datetime(df['Time'], errors='coerce').astype(np.int64) // 10**9

        
        self.thresholds = {
            '% Mech': df['% Mech'].mean(),
            'Temperature': 26,
            'MTBF_CriticalCodes': df['MTBF_CriticalCodes'].mean()
        }

        # Generate labels
        df['failure_status'] = (
            (df['% Mech'] > self.thresholds['% Mech']) |
            (df['Temperature'] > self.thresholds['Temperature']) |
            (df['MTBF_CriticalCodes'] < self.thresholds['MTBF_CriticalCodes'])
        ).astype(int)

        df['failure_type'] = df.apply(
            lambda row: 'Mechanical' if row['% Mech'] > self.thresholds['% Mech'] else 'Operational',
            axis=1
        )

        def classify_severity(row):
            if row['% Mech'] > 0.8 or row['Temperature'] > 50:
                return 'High'
            elif row['% Mech'] > 0.6 or row['Temperature'] > 40:
                return 'Medium'
            else:
                return 'Low'

        df['failure_severity'] = df.apply(classify_severity, axis=1)

       
        df['failure_type_encoded'] = self.label_encoder_type.fit_transform(df['failure_type'])
        df['failure_severity_encoded'] = self.label_encoder_sev.fit_transform(df['failure_severity'])

        print("✅ Data preprocessing complete. Sample:")
        print(df.head(5))

        return df

    def train_svm_model(self, df):
        """Train SVM model for failure status prediction"""
        print("Training SVM model for failure status...")
        
        X = df[self.features]
        y = df['failure_status']

        X_scaled = self.scaler.fit_transform(X)

        X_train, X_test, y_train, y_test = train_test_split(
            X_scaled, y, test_size=0.3, stratify=y, random_state=42
        )

     
        imbalance_ratio = min(Counter(y_train).values()) / max(Counter(y_train).values())
        if imbalance_ratio < 0.5:
            smote = SMOTE(random_state=42)
            X_train, y_train = smote.fit_resample(X_train, y_train)

        
        self.svm_model = SVC(kernel="linear", C=0.5, probability=True)
        self.svm_model.fit(X_train, y_train)

      
        y_pred = self.svm_model.predict(X_test)
        accuracy = accuracy_score(y_test, y_pred)
        print(f"SVM Model Accuracy: {accuracy:.4f}")
        print("Classification Report:")
        print(classification_report(y_test, y_pred))

        return self.svm_model

    def train_ann_model(self, df):
        """Train ANN model for failure type prediction"""
        print("Training ANN model for failure type...")
        
        X = df[self.features]
        y = df['failure_type_encoded']

        
        X_scaled = self.scaler.transform(X)

        
        X_train, X_test, y_train, y_test = train_test_split(
            X_scaled, y, test_size=0.3, random_state=42
        )

        
        y_train_cat = to_categorical(y_train)
        y_test_cat = to_categorical(y_test)

      
        self.ann_model = Sequential([
            Dense(16, input_dim=X_train.shape[1], activation='relu'),
            Dropout(0.2),
            Dense(y_train_cat.shape[1], activation='softmax')
        ])

        self.ann_model.compile(
            optimizer='adam',
            loss='categorical_crossentropy',
            metrics=['accuracy']
        )

      
        self.ann_model.fit(
            X_train, y_train_cat,
            epochs=10, batch_size=32,
            validation_split=0.2,
            verbose=1
        )

    
        pred = self.ann_model.predict(X_test)
        pred_labels = np.argmax(pred, axis=1)
        accuracy = accuracy_score(y_test, pred_labels)
        print(f"ANN Model Accuracy: {accuracy:.4f}")

        return self.ann_model

    def save_models(self, model_dir='models'):
        """Save trained models and preprocessing objects"""
        os.makedirs(model_dir, exist_ok=True)
        
       
        joblib.dump(self.svm_model, f'{model_dir}/svm_model.pkl')

        self.ann_model.save(f'{model_dir}/ann_model.h5')

        
        joblib.dump(self.scaler, f'{model_dir}/scaler.pkl')
        joblib.dump(self.label_encoder_crit, f'{model_dir}/label_encoder_crit.pkl')
        joblib.dump(self.label_encoder_type, f'{model_dir}/label_encoder_type.pkl')
        joblib.dump(self.label_encoder_sev, f'{model_dir}/label_encoder_sev.pkl')
        joblib.dump(self.thresholds, f'{model_dir}/thresholds.pkl')

        print(f"✅ Models saved successfully to '{model_dir}/'")

    def predict(self, features_dict):
        """Make predictions on new data"""
        df_input = pd.DataFrame([features_dict])

      
        if 'Critical Modes' in df_input.columns and isinstance(df_input['Critical Modes'][0], str):
            df_input['Critical Modes'] = self.label_encoder_crit.transform(df_input['Critical Modes'].astype(str))

      
        if 'Time' in df_input.columns and isinstance(df_input['Time'][0], str):
            df_input['Time'] = pd.to_datetime(df_input['Time'], errors='coerce').astype(np.int64) // 10**9

       
        X_scaled = self.scaler.transform(df_input[self.features])

    
        failure_prob = self.svm_model.predict_proba(X_scaled)[0]
        failure_status = self.svm_model.predict(X_scaled)[0]

       
        type_pred = self.ann_model.predict(X_scaled)
        failure_type_encoded = np.argmax(type_pred, axis=1)[0]
        failure_type = self.label_encoder_type.inverse_transform([failure_type_encoded])[0]

        return {
            'failure_status': int(failure_status),
            'failure_probability': float(failure_prob[1]),
            'failure_type': failure_type,
            'confidence': float(np.max(type_pred))
        }


if __name__ == "__main__":
 
    pipeline = EquipmentFailureMLPipeline("dataset.csv")

    
    df = pipeline.load_and_preprocess_data()

    pipeline.train_svm_model(df)
    pipeline.train_ann_model(df)

 
    pipeline.save_models()

    print("✅ ML Pipeline training completed and models saved!")
