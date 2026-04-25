import pandas as pd
from pathlib import Path

DATA_PATH = Path("data/raw/tracking.csv")
SAMPLE_PATH = Path("data/sample/tracking_sample.csv")

def main():
    if not DATA_PATH.exists():
        print(f"[ERROR] Không tìm thấy file: {DATA_PATH}")
        return

    print("===== 1. BASIC INFO =====")
    df = pd.read_csv(DATA_PATH)

    print(f"Rows: {len(df)}")
    print(f"Columns: {len(df.columns)}")

    print("\nColumn names:")
    print(list(df.columns))

    print("\n===== 2. FIRST 5 ROWS =====")
    print(df.head())

    print("\n===== 3. DATA TYPES =====")
    print(df.dtypes)

    print("\n===== 4. NULL VALUES =====")
    print(df.isnull().sum().sort_values(ascending=False).head(20))

    print("\n===== 5. DUPLICATE ID CHECK =====")
    if "id" in df.columns:
        duplicate_ids = df["id"].duplicated().sum()
        print(f"Duplicate id count: {duplicate_ids}")
    else:
        print("Column 'id' not found")

    print("\n===== 6. CUSTOM_TRACK DISTRIBUTION =====")
    if "custom_track" in df.columns:
        print(df["custom_track"].value_counts(dropna=False).head(20))
    else:
        print("Column 'custom_track' not found")

    print("\n===== 7. TIME RANGE =====")
    for col in ["ts", "create_time", "event_time"]:
        if col in df.columns:
            print(f"\nColumn: {col}")
            print("Min:", df[col].min())
            print("Max:", df[col].max())

    print("\n===== 8. CREATE SAMPLE FILE =====")
    SAMPLE_PATH.parent.mkdir(parents=True, exist_ok=True)
    sample_df = df.head(1000)
    sample_df.to_csv(SAMPLE_PATH, index=False)
    print(f"Created sample file: {SAMPLE_PATH}")
    print(f"Sample rows: {len(sample_df)}")

if __name__ == "__main__":
    main()