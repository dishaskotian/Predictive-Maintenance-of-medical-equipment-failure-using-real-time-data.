import pandas as pd

# Read the CSV file
df = pd.read_csv("dataset.csv")

# Write to Excel
df.to_excel("dataset.xlsx", index=False)
print("Data converted to Excel and saved as dataset.xlsx")