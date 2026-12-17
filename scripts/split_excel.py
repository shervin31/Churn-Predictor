from pathlib import Path

import pandas as pd

# The data folder, found from where this script is saved
DATA = Path(__file__).resolve().parents[1] / "data"

# Read both sheets from the messy Excel file
customers = pd.read_excel(DATA / "Bank_Churn_Messy.xlsx", sheet_name="Customer_Info")
accounts = pd.read_excel(DATA / "Bank_Churn_Messy.xlsx", sheet_name="Account_Info")

# Save each sheet as its own CSV
customers.to_csv(DATA / "customers.csv", index=False)
accounts.to_csv(DATA / "accounts.csv", index=False)

print("customers.csv:", customers.shape)
print("accounts.csv:", accounts.shape)