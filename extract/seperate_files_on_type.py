import os
import shutil
from pathlib import Path

RAW_DIR = Path("data/raw")

# destination folders
FOLDERS = {
    "hierarchical_sc": [],
    "loan_level": [],
    "aggregate": [],
    "eu_format": [],
    "unknown": []
}

for file_path in RAW_DIR.glob("*.txt"):

    filename = file_path.name

    # ===== AGGREGATE FILES =====
    if "agg_zipcode" in filename:
        target = RAW_DIR / "aggregate"

    # ===== EU FORMAT FILES =====
    elif "lld_eu" in filename:
        target = RAW_DIR / "eu_format"

    # ===== OLD HIERARCHICAL SC FILES =====
    elif "SC" in filename:
        target = RAW_DIR / "hierarchical_sc"

    # ===== NEW LOAN LEVEL FILES =====
    elif any(x in filename for x in ["DNA", "HQA", "SPH", "SPL", "HRP", "SPI", "AFH"]):
        target = RAW_DIR / "loan_level"

    else:
        target = RAW_DIR / "unknown"

    target.mkdir(parents=True, exist_ok=True)

    destination = target / filename

    shutil.move(str(file_path), str(destination))

    print(f"Moved: {filename} -> {target}")

print("Finished organizing raw files.")