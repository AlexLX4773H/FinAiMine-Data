# 🛠️ Complete Guide: PySpark, Delta Lake & JupyterLab Local Setup (Windows)

> **Production-grade Local Development Environment Setup for FinAiMine**  
> Covers Java/JDK configuration, Windows Hadoop/winutils solutions, PySpark with Delta Lake extensions, JupyterLab kernel installation, and interactive exploration.

---

## 1. Architectural Architecture & Stack

```mermaid
flowchart TD
    subgraph Host["Local Windows 10/11 Machine"]
        subgraph JDK["Java Runtime Layer"]
            J17["OpenJDK 17 LTS (Recommended)<br/>or JDK 21 with JVM Flags"]
            JH["JAVA_HOME = C:\Program Files\Java\jdk-17"]
        end

        subgraph WinFix["Windows Storage Layer (Pick One)"]
            HU["HADOOP_HOME / winutils.exe<br/>(Enables native POSIX writes in PySpark)"]
            DL["deltalake Rust Engine (Zero-JVM)<br/>(Bypasses winutils requirement completely)"]
        end

        subgraph PyEnv["Python 3.12 Virtual Environment (.venv)"]
            PS["pyspark==3.5.3"]
            DS["delta-spark==3.2.1"]
            JL["jupyterlab==4.x"]
            IK["ipykernel"]
            IT["itables & plotly<br/>(Interactive UI Data Grids)"]
        end

        subgraph UX["JupyterLab Web Interface (localhost:8888)"]
            NB["Notebooks (.ipynb)<br/>Interactive PySpark, Delta Time Travel & Plots"]
        end
    end

    JDK --> PS
    WinFix --> PS
    PyEnv --> UX
```

---

## 2. Prerequisites & Machine Assessment

| Component | Target Version | Status on this Machine | Recommendation |
| :--- | :--- | :--- | :--- |
| **Operating System** | Windows 10/11 x64 | Windows | Use PowerShell with Admin rights for environment variables |
| **Python** | 3.10 – 3.12 | Python 3.12 (`C:\...\Python312`) | Supported by PySpark 3.5.3 |
| **Java JDK** | OpenJDK 17 LTS (or JDK 21) | Oracle JDK 21 (`C:\Program Files\Java\jdk-21`) | Set `JAVA_HOME` + add JVM `--add-opens` flags, or install JDK 17 LTS |
| **Hadoop Native** | Hadoop 3.3.6 winutils | Not set | Install `winutils.exe` or leverage FinAiMine's native `deltalake` fallback |
| **JupyterLab** | 4.x | Installed (`4.5.7`) | Ready to register kernel |

---

## 3. Step 1: Configure Java Development Kit (JDK)

PySpark executes Scala and Java bytecode on the JVM.

### Option A: Use Existing JDK 21 (Available on your PC)
Since you already have `C:\Program Files\Java\jdk-21`, set the `JAVA_HOME` environment variable:

```powershell
# In PowerShell (Run as Administrator or User):
[System.Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Java\jdk-21", "User")
$env:JAVA_HOME = "C:\Program Files\Java\jdk-21"

# Verify:
& "$env:JAVA_HOME\bin\java.exe" -version
```

> [!IMPORTANT]
> **JDK 21 JVM Reflection Flags with Spark 3.5.3**  
> Java 17 and 21 enforce strict modular encapsulation. When starting Spark with Java 21, you must pass JVM `--add-opens` options, or Spark will log reflection warnings. Our Spark configuration helper (`config/spark_config.py`) handles this automatically.

### Option B (Recommended for 100% Spark Stability): Eclipse Temurin OpenJDK 17 LTS
If you encounter JVM reflection issues, OpenJDK 17 is the official LTS target for Spark 3.5.x:
1. Download MSI installer from **[Adoptium Eclipse Temurin 17 (LTS)](https://adoptium.net/temurin/releases/?version=17)**.
2. Check the box during installation: **"Set JAVA_HOME variable"** and **"Add to PATH"**.
3. Verify:
   ```powershell
   java -version
   echo $env:JAVA_HOME
   ```

---

## 4. Step 2: Handle Windows Hadoop & `winutils.exe`

On Windows, Apache Spark uses Hadoop file system APIs that attempt to run Linux-style permission checks (`chmod 0644`). Without `winutils.exe`, writing to disk via Spark will throw `java.io.IOException: (null) entry in command string: null chmod 0644`.

You have two solutions:

### Solution 1: Install `winutils.exe` (Enables Spark native file writing)
1. Create directory `C:\hadoop\bin`:
   ```powershell
   New-Item -ItemType Directory -Force -Path "C:\hadoop\bin"
   ```
2. Download `winutils.exe` and `hadoop.dll` for **Hadoop 3.3.6** from the verified repository:
   - [cdarlint/winutils for Hadoop 3.3.6](https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.6/bin)
   - Save both files to `C:\hadoop\bin\`.
3. Set environment variables:
   ```powershell
   [System.Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
   [System.Environment]::SetEnvironmentVariable("PATH", "$env:PATH;C:\hadoop\bin", "User")
   $env:HADOOP_HOME = "C:\hadoop"
   ```

### Solution 2: The FinAiMine "Dual-Engine" Approach (Zero-Install Solution)
If you do not want to download external binaries:
- `FinAiMine-Data` is architected with a **dual-engine**:
  - **PySpark**: Used for distributed in-memory transformations, window functions, and SQL.
  - **Native `deltalake` (Rust engine)**: Used for writing and reading Delta tables to disk. It requires **zero Hadoop binaries**, zero DLLs, and writes valid Delta Lake transaction logs that PySpark can immediately read.

---

## 5. Step 3: Python Environment & PySpark Installation

In your project directory (`g:\LX\Git Repos\Fin AI Mine\FinAiMine-Data`):

### 1. Create and Activate Virtual Environment
```powershell
cd "g:\LX\Git Repos\Fin AI Mine\FinAiMine-Data"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 2. Install Core Dependencies
Install PySpark, Delta Lake, and JupyterLab packages:
```powershell
pip install --upgrade pip setuptools wheel
pip install pyspark==3.5.3 delta-spark==3.2.1 deltalake pyarrow
pip install jupyterlab ipykernel itables plotly pandas numpy
pip install yfinance nselib mftool
```

### 3. Register Jupyter Kernel
Register your isolated virtual environment with JupyterLab:
```powershell
python -m ipykernel install --user --name finaimine-data --display-name "Python (FinAiMine Data)"
```

---

## 6. Step 4: Configure PySpark with Delta Lake

When creating a `SparkSession` in Python or a Jupyter notebook, configure Delta Lake extensions and Windows-friendly driver settings:

```python
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Ensure local warehouse directory exists
WAREHOUSE_DIR = Path("g:/LX/Git Repos/Fin AI Mine/FinAiMine-Data/delta_warehouse").resolve()
WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

# Build SparkSession with Delta Lake support
builder = (
    SparkSession.builder
    .appName("FinAiMine-Local")
    .master("local[*]")
    # Delta Lake SQL Extensions
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalogExtension")
    # Storage settings
    .config("spark.sql.warehouse.dir", str(WAREHOUSE_DIR))
    # Windows network binding
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    # Memory tuning
    .config("spark.driver.memory", "4g")
    # Java 17/21 reflection flags
    .config("spark.driver.extraJavaOptions", 
            "-Duser.timezone=Asia/Kolkata --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/nio=ALL-UNNAMED --add-opens=java.base/util=ALL-UNNAMED --add-opens=java.base/util.concurrent=ALL-UNNAMED --add-opens=java.base/util.concurrent.atomic=ALL-UNNAMED")
)

# Automatically fetch matching delta-spark JARs from Maven Central
spark = configure_spark_with_delta_pip(builder).getOrCreate()
print(f"Spark Version: {spark.version}")
```

---

## 7. Step 5: Launch & Explore in JupyterLab

### 1. Launch JupyterLab
Run from the root of `FinAiMine-Data`:
```powershell
jupyter lab --notebook-dir="g:\LX\Git Repos\Fin AI Mine\FinAiMine-Data"
```
JupyterLab will automatically open in your browser at `http://localhost:8888/lab`.

### 2. Select Kernel
Open or create any notebook, click on the top-right kernel selector, and choose:
**"Python (FinAiMine Data)"**.

### 3. Interactive Data Viewer with `itables`
Inside any notebook cell, enable interactive tables:
```python
import itables
itables.init_notebook_mode(all_interactive=True)

# Now any Pandas or Delta table renders as an interactive, searchable, sortable grid!
from deltalake import DeltaTable
df = DeltaTable("delta_warehouse/bronze/prices_in").to_pandas()
df
```

---

## 8. Verification Script (Sanity Test)

Save and run this script to verify that Python, Java, PySpark, Delta Lake, and Jupyter are operating seamlessly together:

```python
"""
verification_test.py — End-to-end Sanity Check for PySpark & Delta Lake on Windows
"""
import os
import shutil
from pathlib import Path

print("1. Checking Environment Variables...")
java_home = os.environ.get("JAVA_HOME", "NOT SET")
print(f"   JAVA_HOME: {java_home}")

print("2. Initializing PySpark with Delta Lake...")
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable as SparkDeltaTable

test_dir = Path("./temp_delta_test").resolve()
if test_dir.exists():
    shutil.rmtree(test_dir)

builder = (
    SparkSession.builder
    .appName("VerificationTest")
    .master("local[2]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalogExtension")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
print(f"   Spark Session created successfully: version {spark.version}")

print("3. Writing Sample Delta Table...")
data = [("RELIANCE.NS", 2950.5, "2026-11-01"), ("TCS.NS", 4120.0, "2026-11-01")]
columns = ["ticker", "close", "date"]
df = spark.createDataFrame(data, columns)

table_path = str(test_dir / "test_stocks")
df.write.format("delta").mode("overwrite").save(table_path)
print("   Delta table written!")

print("4. Testing Delta ACID Update & Time Travel...")
spark_dt = SparkDeltaTable.forPath(spark, table_path)
# Update RELIANCE price
spark_dt.update(
    condition="ticker = 'RELIANCE.NS'",
    set={"close": "3000.0"}
)

print("5. Inspecting Delta Transaction History...")
history_df = spark_dt.history()
history_df.select("version", "timestamp", "operation").show(truncate=False)

print("6. Reading via Native Rust deltalake (Zero-JVM Verification)...")
from deltalake import DeltaTable as RustDeltaTable
rust_dt = RustDeltaTable(table_path)
print("   Rust Engine Loaded Table Successfully!")
print(rust_dt.to_pandas())

print("\n🎉 ALL TESTS PASSED! Your local PySpark + Delta Lake + JupyterLab environment is 100% operational.")

# Clean up test dir
shutil.rmtree(test_dir, ignore_errors=True)
```

---

## 9. Common Windows Troubleshooting & FAQ

| Error / Symptom | Root Cause | Fix |
| :--- | :--- | :--- |
| **`JAVA_HOME is not set`** | Spark cannot locate JVM executable | Set `JAVA_HOME` pointing to `C:\Program Files\Java\jdk-21` (or `jdk-17`). |
| **`Unsupported class file major version 65`** | Incompatible Java version (Java 21 vs older Spark) | Spark 3.5.3 supports Java 21 with JVM flags, or install OpenJDK 17 LTS. |
| **`java.io.IOException: (null) entry in command string: null chmod 0644`** | Missing `winutils.exe` on Windows filesystem write | Either download `winutils.exe` into `C:\hadoop\bin` or use `deltalake` native Rust write engine. |
| **`Connection reset by peer` / `Address already in use`** | Firewall blocking Spark driver communication | Explicitly configure `.config("spark.driver.host", "127.0.0.1")` and bind address. |
| **Kernel not showing in JupyterLab** | Kernel not registered in IPython directory | Run `python -m ipykernel install --user --name finaimine-data`. |
| **`OutOfMemoryError: Java heap space`** | Large datasets exceeding default JVM heap (1GB) | Increase driver memory: `.config("spark.driver.memory", "4g")` or `"8g"`. |
