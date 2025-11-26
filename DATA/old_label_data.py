import pandas as pd
import numpy as np

# --- LOAD DATASET ---
df = pd.read_csv("synthetic_medical_equipment.csv")

# --- FIXED THRESHOLDS (same as previous ML code) ---
thresholds = {
    '% Mech': df['% Mech'].mean(),
    'Temperature': 26,  # fixed constant
    'MTBF_CriticalCodes': df['MTBF_CriticalCodes'].mean()
}

print("🔹 Thresholds being used:")
for k, v in thresholds.items():
    print(f"   {k}: {v:.4f}")

# --- LABELING FUNCTIONS ---

def determine_failure_status(row):
    """Binary failure status"""
    if (
        row['% Mech'] > thresholds['% Mech'] or
        row['Temperature'] > thresholds['Temperature'] or
        row['MTBF_CriticalCodes'] < thresholds['MTBF_CriticalCodes']
    ):
        return 1
    return 0

def determine_failure_type(row):
    """Mechanical or Operational"""
    if row['% Mech'] > thresholds['% Mech']:
        return 'Mechanical'
    else:
        return 'Operational'

def determine_severity(row):
    """Severity classification"""
    mech = row['% Mech']
    temp = row['Temperature']

    if mech > 0.8 or temp > 50:
        return 'High'
    elif mech > 0.6 or temp > 40:
        return 'Medium'
    else:
        return 'Low'

# --- APPLY LABELS ---
df['Failure_Status'] = df.apply(determine_failure_status, axis=1)
df['Failure_Type'] = df.apply(determine_failure_type, axis=1)
df['Failure_Severity'] = df.apply(determine_severity, axis=1)

# --- SAVE & SUMMARIZE ---
df.to_csv("labeled_data_l.csv", index=False)

print("\n✅ Dataset labeled using fixed thresholds (consistent with ML pipeline).")

print("\n🔹 Failure Status Distribution (%):")
print((df["Failure_Status"].value_counts(normalize=True) * 100).round(2))

print("\n🔹 Failure Severity Distribution (%):")
print((df["Failure_Severity"].value_counts(normalize=True) * 100).round(2))

print("\n🔹 Failure Type Distribution:")
print(df["Failure_Type"].value_counts())

print("\nSample rows:")
print(df.head(10))
