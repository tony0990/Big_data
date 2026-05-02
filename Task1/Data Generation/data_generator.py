import pandas as pd
import random
import os
from datetime import datetime, timedelta
import warnings

warnings.filterwarnings('ignore')

# ========================= CONFIG =========================
NUM_ACTIVITY_ROWS = 52_000_000
OUTPUT_DIR = "."

LOOKUP_FILE   = os.path.join(OUTPUT_DIR, "dept_lookup.txt")
ACTIVITY_FILE = os.path.join(OUTPUT_DIR, "employee_activity.log")

START_DATE = datetime(2023, 1, 1)
DAYS_RANGE = 1095
INTEGER_RATIO = 0.40   # 40% integers, 60% decimals — adjust as needed
# =========================================================

print("Loading HR Dataset...")
df = pd.read_csv('C:\\BigData_Project\\Data\\HRDataset_v14.csv')

df['EmpID'] = df['EmpID'].astype(str).str.zfill(5)
df['Department'] = df['Department'].str.strip()

employee_dept = dict(zip(df['EmpID'], df['Department']))
dept_counts = df['Department'].value_counts()
departments = dept_counts.index.tolist()

print(f"Loaded {len(employee_dept)} real employees across {len(departments)} departments")
print("Department distribution:")
print(dept_counts)

# ====================== 1. Generate Lookup File ======================
print("\nGenerating dept_lookup.txt...")
with open(LOOKUP_FILE, "w") as f:
    for emp_id, dept in employee_dept.items():
        f.write(f"E{emp_id},{dept}\n")

print(f"Lookup file created: {LOOKUP_FILE} ({os.path.getsize(LOOKUP_FILE)/1024:.1f} KB)")

# ====================== 2. Generate Large Activity Log ======================
print(f"\nGenerating activity log with {NUM_ACTIVITY_ROWS:,} rows...")
print(f"Mix: {int(INTEGER_RATIO*100)}% integers / {int((1-INTEGER_RATIO)*100)}% decimals")

emp_list = list(employee_dept.keys())

integer_count = 0
decimal_count = 0

with open(ACTIVITY_FILE, "w") as f:
    for i in range(NUM_ACTIVITY_ROWS):

        # Employee ID
        if random.random() < 0.90:
            emp_id = random.choice(emp_list)
        else:
            emp_id = f"E{random.randint(900000, 999999)}"

        # ✅ Mixed hours: INTEGER_RATIO chance of whole number
        raw_hours = random.gauss(8.0, 2.0)
        raw_hours = max(4.0, min(12.0, raw_hours))

        if random.random() < INTEGER_RATIO:
            hours = int(round(raw_hours))      # e.g. 8
            integer_count += 1
        else:
            hours = round(raw_hours, 1)        # e.g. 7.3
            decimal_count += 1

        # Date
        date = START_DATE + timedelta(days=random.randint(0, DAYS_RANGE))

        f.write(f"E{emp_id},{hours},{date.strftime('%Y-%m-%d')}\n")

        if (i + 1) % 5_000_000 == 0:
            print(f"   Progress: {(i+1):,} / {NUM_ACTIVITY_ROWS:,} rows generated...")

print("\n Generation completed successfully!")
print(f"   Activity file  : {ACTIVITY_FILE}")
print(f"   File size      : {os.path.getsize(ACTIVITY_FILE) / (1024**3):.3f} GB")
print(f"   Total rows     : {NUM_ACTIVITY_ROWS:,}")
print(f"   Integer hours  : {integer_count:,} ({integer_count/NUM_ACTIVITY_ROWS*100:.1f}%)")
print(f"   Decimal hours  : {decimal_count:,} ({decimal_count/NUM_ACTIVITY_ROWS*100:.1f}%)")
print(f"   Lookup entries : {len(employee_dept)}")

print("\nSample of activity log:")
with open(ACTIVITY_FILE) as f:
    for _ in range(10):
        print(f.readline().strip())