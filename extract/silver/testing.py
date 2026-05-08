from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AFE_Silver_Validation")
    .getOrCreate()
)


df_dna = spark.read.parquet("data/silver/categorized_values/DNA/")

df_dna.show(5, truncate=True)

print(f"Number of columns in DNA DataFrame: {len(df_dna.columns)}")

print("\n___DNA done___\n")

df_hqa = spark.read.parquet("data/silver/categorized_values/HQA/")
df_hqa.show(5, truncate=True)

print(f"Number of columns in HQA DataFrame: {len(df_hqa.columns)}")
print("\n___HQA done___\n")
df_hrp = spark.read.parquet("data/silver/categorized_values/HRP/")
df_hrp.show(5, truncate=True)

print(f"Number of columns in HRP DataFrame: {len(df_hrp.columns)}")
print("\n___HRP done___\n")
df_afh = spark.read.parquet("data/silver/categorized_values/AFH/")
df_afh.show(5, truncate=True)

print(f"Number of columns in AFH DataFrame: {len(df_afh.columns)}")
print("\n___AFH done___\n")
df_spi = spark.read.parquet("data/silver/categorized_values/SPI/")
df_spi.show(5, truncate=True)

print(f"Number of columns in SPI DataFrame: {len(df_spi.columns)}")
print("\n___SPI done___\n")
df_sph = spark.read.parquet("data/silver/categorized_values/SPH/")
df_sph.show(5, truncate=True)

print(f"Number of columns in SPH DataFrame: {len(df_sph.columns)}")
print("\n___SPH done___\n")
df_spl = spark.read.parquet("data/silver/categorized_values/SPL/")
df_spl.show(5, truncate=True)

print(f"Number of columns in SPL DataFrame: {len(df_spl.columns)}")
print("\n___SPL done___\n")
