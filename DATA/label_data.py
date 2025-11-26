import pandas as pd
import numpy as np

# --- LOAD DATASET ---
df = pd.read_csv("new_dataset.csv")

# --- CALCULATED THRESHOLDS ---
thresholds = {
    '% Mech': 6.68,                 # Mean % Mech from dataset
    'Temperature_High': 26,         # Operational critical temperature
    'Temperature_Low': 15,          # Expanded acceptable low temp range (customized)
    'MTBF_CriticalCodes': 211.07,  # Mean MTBF from dataset
    'DaysCount': df['DaysCount'].quantile(0.95),  # Extreme wear threshold retained
    'DaySince': df['DaySince'].mean() + 1.5 * df['DaySince'].std()  # More tolerance retained
}

print("\n🔹 Thresholds Being Used:")
for k, v in thresholds.items():
    print(f"   {k}: {v:.4f}")


# --- LABELING FUNCTIONS ---

def determine_failure_status(row):
    """Failure if ANY threshold is violated."""
    if (
        row['% Mech'] > thresholds['% Mech'] or
        row['Temperature'] > thresholds['Temperature_High'] or
        row['Temperature'] < thresholds['Temperature_Low'] or
        row['MTBF_CriticalCodes'] < thresholds['MTBF_CriticalCodes'] or
        row['DaysCount'] > thresholds['DaysCount'] or
        row['DaySince'] > thresholds['DaySince']
    ):
        return 1
    return 0


def determine_failure_type(row):
    """Categorize based on dominant cause."""
    if row['% Mech'] > thresholds['% Mech']:
        return "Mechanical"
    elif row['Temperature'] > thresholds['Temperature_High'] or row['Temperature'] < thresholds['Temperature_Low']:
        return "Thermal"
    elif row['DaysCount'] > thresholds['DaysCount']:
        return "Wear & Tear"
    elif row['DaySince'] > thresholds['DaySince']:
        return "Maintenance Due"
    elif row['MTBF_CriticalCodes'] < thresholds['MTBF_CriticalCodes']:
        return "MTBF Issue"
    else:
        return "Normal"


def determine_severity(row):
    """Severity Levels"""
    if row['% Mech'] > 7.0 or row['Temperature'] > 40:
        return 'High'
    elif row['% Mech'] > 6.6 or row['Temperature'] > 19:
        return 'Medium'
    else:
        return 'Low'


# --- APPLY LABELS ---
df['Failure_Status'] = df.apply(determine_failure_status, axis=1)
df['Failure_Type'] = df.apply(determine_failure_type, axis=1)
df['Failure_Severity'] = df.apply(determine_severity, axis=1)

# --- SAVE RESULTS ---
df.to_csv("data.csv", index=False)

print("\n✅ Dataset labeled using updated engineering thresholds.")

print("\n🔹 Failure Status Distribution (%):")
print((df["Failure_Status"].value_counts(normalize=True) * 100).round(2))

print("\n🔹 Failure Type Distribution:")
print(df["Failure_Type"].value_counts())

print("\nSample rows:")
print(df.head(10))
