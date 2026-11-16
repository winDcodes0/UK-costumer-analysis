# INT315 Project — Environment Status Report
_Generated: 2026-11-13 by env-inspector (Milestone 1)_

---

## STEP 1: Core Environment

| Component | Value |
|-----------|-------|
| **Java** | OpenJDK 21.0.13.0.3 (2026-10-24) — `OpenJDK 64-Bit Server VM` |
| **Python** | 3.12.3 |
| **pip3** | 24.0 (from `/usr/lib/python3/dist-packages/pip`) |
| **CPUs** | 12 (nproc) |
| **RAM** | 3.7 GiB total, 3.3 GiB available, 1.0 GiB swap |
| **JAVA_HOME** | *(not set in environment)* |
| **SPARK_HOME** | *(not set in environment)* |

### Spark Version (spark-submit --version)
```
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 3.5.9
      /_/

Using Scala version 2.12.18, OpenJDK 64-Bit Server VM, 21.0.13.0.3
Branch HEAD
Compiled by user holden on 2026-07-12T18:40:50Z
Revision 7c14a3c28b141cc97a330c4d0f5d2a6da7267f85
```

### Scala
```
Scala code runner version 2.11.12 -- Copyright 2002-2017, LAMP/EPFL
```
> Note: System `scala` is 2.11.12, but Spark was built with Scala **2.12.18** (bundled in Spark jars).

### sbt
```
SBT_NOT_FOUND
```

### PySpark (pip)
```
PYSPARK_NOT_INSTALLED
```

---

## STEP 2: Spark Directory Inspection (`/opt/spark`)

### Spark Release
```
Spark 3.5.9 (git revision 7c14a3c28b1) built for Hadoop 3.3.4
Build flags: -B -Pmesos -Pyarn -Pkubernetes -Psparkr -Pscala-2.12 -Phadoop-3 -Phive -Phive-thriftserver
```

### GraphX JAR — ✅ PRESENT
```
spark-graphx_2.12-3.5.9.jar
```

### `/opt/spark/conf/` contents
```
fairscheduler.xml.template
log4j2.properties.template
metrics.properties.template
spark-defaults.conf.template   ← only template, no active spark-defaults.conf
spark-env.sh.template
workers.template
```
> `spark-defaults.conf` does **not** exist (only the template does). `NO_SPARK_DEFAULTS`.

### `/opt/spark/bin/` (selected)
```
pyspark  spark-shell  spark-sql  spark-submit  beeline  sparkR  ...
```

### `/opt/spark/sbin/` (selected)
```
start-master.sh  start-worker.sh  start-all.sh  stop-*.sh  ...
```

### Total JARs in `/opt/spark/jars/`: **252**

---

## STEP 3: Python Packages

| Package | Status |
|---------|--------|
| pyspark | ❌ NOT INSTALLED (`PYSPARK_IMPORT_FAILED`) |
| streamlit | ❌ NOT INSTALLED |
| pandas | ❌ NOT INSTALLED |

---

## STEP 4: Disk Space & Dataset

### Disk
```
Filesystem      Size  Used Avail Use%  Mounted on
/dev/sdd        1007G  4.7G  951G   1%  /
```
> **~951 GB free** — ample space.

### Project Directory (`/home/tapis/INT315_PROJECT/`)
```
AGENT_INSTRUCTIONS.md
PROJECT_STATUS.md
```

### UCI Dataset Search

Found on Windows (`/mnt/c/Users/tapis/Downloads/`):
```
/mnt/c/Users/tapis/Downloads/Dataset/Current.xlsx
/mnt/c/Users/tapis/Downloads/Dataset/Forcast_Day.xlsx
/mnt/c/Users/tapis/Downloads/Dataset/Forcast_Hour.xlsx
/mnt/c/Users/tapis/Downloads/Dataset/MasterReport.xlsx
/mnt/c/Users/tapis/Downloads/ecom_sales_data.xlsx   ← ⭐ LIKELY PROJECT DATASET
```
> **`ecom_sales_data.xlsx`** at `/mnt/c/Users/tapis/Downloads/ecom_sales_data.xlsx` is accessible from WSL and may be the e-commerce sales dataset for this project.
> No UCI-branded `.xlsx` found, but `ecom_sales_data.xlsx` should be verified against the assignment requirements.

---

## STEP 5: Network Tools

```
wget:  /usr/bin/wget  (GNU Wget 1.21.4)
curl:  /usr/bin/curl
```
> Both available. Network download of dataset is possible.

---

## STEP 6: Java Installations

```
update-alternatives --list java:
  /usr/lib/jvm/java-8-openjdk-amd64/jre/bin/java
  /usr/lib/jvm/java-11-openjdk-amd64/bin/java
  /usr/lib/jvm/java-21-openjdk-amd64/bin/java      ← currently active (default)

/usr/lib/jvm/:
  java-8-openjdk-amd64   java-11-openjdk-amd64   java-21-openjdk-amd64
  (plus symlinks)
```

> Java 21 is active. **Spark 3.5.9 supports Java 11 and 17 natively; Java 21 is compatible but requires `--add-opens` flags** for some internal reflection. Consider setting `JAVA_HOME` explicitly and adding JVM opts to `spark-defaults.conf`.

---

## STEP 7: sbt

```
which sbt:        sbt not found
apt-cache show sbt: (not in apt cache — Scala sbt repo not configured)
```

---

## DUAL SPARK INSTALLATION NOTE

Two Spark 3.5.9 installations detected:
| Path | Via |
|------|-----|
| `/opt/spark/` | Native Linux install (accessible as `spark-submit`) |
| `/mnt/c/spark/spark-3.5.9-bin-hadoop3/` | Windows Spark (mounted via WSL) |

Both are the same version/build. The active `spark-submit` resolves to `/mnt/c/spark/spark-3.5.9-bin-hadoop3/bin/spark-submit` (via PATH, since `SPARK_HOME` and `PATH` are inherited from Windows). `/opt/spark` is the Linux-native install.

**Recommendation**: Use `/opt/spark` for WSL-native execution and set:
```bash
export SPARK_HOME=/opt/spark
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PATH=$SPARK_HOME/bin:$JAVA_HOME/bin:$PATH
```

---

## GraphX JAR Availability

✅ **`spark-graphx_2.12-3.5.9.jar`** is present in `/opt/spark/jars/`.  
GraphX is bundled with this Spark installation — no separate download needed.

---

## Missing Dependencies Summary

| Dependency | Status | Notes |
|-----------|--------|-------|
| Java 21 | ✅ Installed | Active default; Java 8 & 11 also available |
| Spark 3.5.9 | ✅ Installed | `/opt/spark` + `/mnt/c/spark` |
| GraphX JAR | ✅ Present | `spark-graphx_2.12-3.5.9.jar` |
| Scala (system) | ⚠️ 2.11.12 | Outdated; Spark needs 2.12. Use `spark-shell` instead |
| sbt | ❌ Missing | Not in apt cache; need manual install via sbt apt repo |
| PySpark (pip) | ❌ Missing | `pip3 install pyspark==3.5.9` |
| pandas | ❌ Missing | `pip3 install pandas` |
| streamlit | ❌ Missing | `pip3 install streamlit` |
| UCI Dataset | ❌ Not found | Download needed (wget/curl available) |
| JAVA_HOME | ⚠️ Not set | Must be set in env/spark-env.sh |
| SPARK_HOME | ⚠️ Not set | Must be set for consistent behavior |
| spark-defaults.conf | ⚠️ Template only | Need to create from template |

---

## Compatibility Assessment

| Check | Result |
|-------|--------|
| Spark 3.5.9 + GraphX | ✅ Compatible (JAR present, same version) |
| Java 21 + Spark 3.5.9 | ✅ Compatible (needs `--add-opens` JVM flags) |
| Scala 2.12 (via Spark) | ✅ OK — use `spark-shell` / `spark-submit`, not system `scala` |
| Python 3.12 + PySpark 3.5.9 | ✅ Compatible once pyspark installed |
| Disk space | ✅ 951 GB free — no issues |
| RAM | ⚠️ Only 3.7 GB — Spark driver/executor memory must be tuned low |

---

## Next Steps for MILESTONE 2

1. **Set environment variables** in `/etc/environment` or `/opt/spark/conf/spark-env.sh`:
   ```bash
   JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
   SPARK_HOME=/opt/spark
   ```

2. **Create `spark-defaults.conf`** from template with Java 21 open-module flags:
   ```
   spark.driver.extraJavaOptions   --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED
   spark.executor.extraJavaOptions --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED
   spark.driver.memory             1g
   spark.executor.memory           1g
   ```

3. **Install Python dependencies**:
   ```bash
   pip3 install pyspark==3.5.9 pandas streamlit openpyxl
   ```

4. **Install sbt** (if Scala code compilation is needed):
   ```bash
   echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | sudo tee /etc/apt/sources.list.d/sbt.list
   curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" | sudo apt-key add -
   sudo apt-get update && sudo apt-get install sbt
   ```

5. **Dataset** — `ecom_sales_data.xlsx` already on Windows at `/mnt/c/Users/tapis/Downloads/ecom_sales_data.xlsx`:
   ```bash
   mkdir -p /home/tapis/INT315_PROJECT/data
   cp /mnt/c/Users/tapis/Downloads/ecom_sales_data.xlsx /home/tapis/INT315_PROJECT/data/
   ```
   If this is not the right dataset, download UCI Online Retail:
   ```bash
   wget "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx" -O /home/tapis/INT315_PROJECT/data/online_retail.xlsx
   ```

6. **Scaffold project structure** for the recommendation system (data/, src/, notebooks/, output/).

---
_End of Milestone 1 Environment Report_
