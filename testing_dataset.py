import pandas as pd

df = pd.read_csv("indexProcessed.csv")

print("Sample records:")
print(df.head())

print("\nDataset shape:")
print(df.shape)

print("\nData types:")
print(df.dtypes)

print("\nMissing values:")
print(df.isna().sum())

print("\nAvailable market indices:")
print(df["Index"].unique())

print("\nDuplicate rows:")
print(df.duplicated().sum())

