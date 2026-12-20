# Missing Logic

> Topics the course used but never taught directly, and where they fit
> in my `01_notebooks` build (01–10). Click a section title to open or close it.

## Contents
- 🐍 Section 1 - Virtual environments
- 🧱 Section 2 - Databricks compute for my merchants pipelines (to do)

---

# 🐍 Section 1 - Virtual environments

<details>
<summary><b>🐍 Section 1 - Virtual environments</b></summary>

## What a virtual environment is

**Q: What is a virtual environment?**
A folder that holds its own copy of Python and its own set of installed packages, separate from the system Python and from any other environment. Mine is `~/data_course/.venv_airflow` (Python 3.12.3).

**Q: Why not just install everything into the system Python?**
- Ubuntu uses its own Python (`/usr/bin/python3`) for system tools. Installing or upgrading packages there can break them, which is why newer Ubuntu blocks plain `pip install` outside a venv.
- Different projects can need different versions of the same package. Each venv keeps its own versions, so one project can't break another.
- A venv can be deleted and rebuilt at any time without touching the rest of the machine.

**Q: How was mine made?**
```bash
cd ~/data_course
python3 -m venv .venv_airflow
```
The dot at the start makes it a hidden folder. It's in `.gitignore`, so it never goes to GitHub, and in `.airflowignore`, so Airflow doesn't scan it.

## Using it

**Q: What does activating it do?**
```bash
source .venv_airflow/bin/activate
```
It puts the venv's `python` and `pip` first in the terminal's search path, so `python` and `pip install` use the venv instead of the system. The prompt starts with `(.venv_airflow)`. It only lasts for that terminal; each new terminal needs activating again. `deactivate` switches it off.

**Q: Can I use it without activating?**
Yes, by calling its Python directly. This always works, whatever the prompt says:
```bash
.venv_airflow/bin/python -m pip install <package>
```

**Q: How do notebooks use it?**
Through the **kernel**. Picking `.venv_airflow` as the kernel in VS Code means the notebook's code runs with the venv's Python and can import its packages. That's why the setup cell at the top of every notebook says to ignore the "Recommended" `/usr/bin/python3`: that's the system Python, which doesn't have my packages. The venv needs `ipykernel` installed to work as a kernel.

**Q: What's in mine?**
Everything the course has needed so far, in one venv:

| Package | Used for |
|---|---|
| `pandas`, `numpy` | Python and pandas labs |
| `ipykernel` | running notebooks in VS Code |
| `apache-airflow` | Airflow labs, `airflow standalone` |
| `dbt-core`, `dbt-duckdb`, `duckdb` | dbt labs |
| `jupysql`, `duckdb-engine` | `%%sql` cells in notebooks |

To see the full list: `.venv_airflow/bin/pip list`

## Keeping it safe

**Q: How do I record what's installed before changing it?**
```bash
.venv_airflow/bin/pip freeze > 02_Version_History/YY.MM.DD_venv_before_<what>.txt
```
`pip freeze` lists every package with its exact version. Saved before an install, it shows what to go back to if something breaks.

**Q: How would I rebuild the venv from that list?**
```bash
python3 -m venv .venv_new
.venv_new/bin/python -m pip install -r 02_Version_History/<file>.txt
```
`-r` installs every package in the file at those exact versions. A file used like this is normally called `requirements.txt`.

**Q: How do I check an install won't change existing packages?**
```bash
.venv_airflow/bin/python -m pip install --dry-run <package>
```
It shows what would be installed, upgraded or downgraded, without doing it.

**Q: Is one venv for everything a problem?**
It works, but it's a trade-off. Airflow and dbt both pin many package versions, so a future install or upgrade could clash. The usual practice is one venv per project. One shared venv is simpler while learning; the `pip freeze` snapshots are the safety net.

## Venv vs Docker container

**Q: Is a Docker container just a bigger venv?**
No. They isolate different things:

| | Virtual environment | Docker container |
|---|---|---|
| Isolates | Python packages only | A whole Linux system: OS, Python, Java, other programs |
| Uses | My Ubuntu and its Python | Its own OS and its own Python |
| Example | `.venv_airflow` (Python 3.12) | `spark-lab` (Python 3.14, Java, Spark, Jupyter) |
| Can install non-Python tools | No | Yes |

**Q: Why can't my venv run the Spark lab?**
Spark needs Java and the PySpark library. The `spark-lab` container has both; `.venv_airflow` has neither. Code run with the venv's kernel fails at `from pyspark.sql import SparkSession`. The container also has its own Python, completely separate from the venv.

## Where it fits in my build (01–10)

Virtual environments were never their own lab, but they sit **underneath** everything from 02 onwards. Logically they belong between 01 and 02, as setup knowledge, and they lead into 09.

| Folder | How the venv is involved |
|---|---|
| `01_pre-work` | Not needed. M1.01 ran as a plain script and the SQL labs ran in DB Browser for SQLite. |
| **→ venv belongs here** | **Setup before the Python labs: make the venv, activate it, install packages, pick the kernel.** |
| `02_python_basics` | Notebooks run on the venv kernel; `numpy` installed into it. |
| `03_pandas` | `pandas` installed into the venv. |
| `04_sql_basics` | `%%sql` cells need `jupysql` in the venv (added later). |
| `05_pipeline_design` | Notebooks run on the venv kernel. |
| `06_airflow` | Airflow itself is installed in the venv. `airflow standalone` and `airflow dags test` only work with it active, which is why it's called `.venv_airflow`. |
| `07_dbt` | `dbt-core` and `dbt-duckdb` installed in the same venv; `dbt run` needs it active. |
| `08_big_data_and_distributed_processing` | Hadoop / YARN labs were concept and Python labs on the venv kernel. |
| `09_sharing_environments_deployment` | Where the venv idea grows up. Git shares code, but not the venv (it's gitignored). A `requirements.txt` from `pip freeze` shares the *package list*; Docker shares the *whole environment*. |
| `10_spark_and_databricks` | Where the venv stops being enough: Spark needs Java, so it runs in a Docker container instead. |

**The thread through the build:**
system Python → **virtual environment** (isolate packages) → **requirements.txt** (share the package list) → **Docker** (share the whole system) → **cloud platforms like Databricks** (environment managed for you).

## Further reading (from Anyelle)

- [Python Virtual Environments: A Primer (Real Python)](https://realpython.com/python-virtual-environments-a-primer/)
- [Virtual Environments (tiangolo)](https://tiangolo.com/guides/virtual-environments/)

</details>

---

# 🧱 Section 2 - Databricks compute for my merchants pipelines (to do)

<details>
<summary><b>🧱 Section 2 - Databricks compute for my merchants pipelines (to do)</b></summary>

## The reminder

**Q: What do I need to figure out?**
How to run my merchants pipelines on Databricks beyond Free Edition. Two options to look into:
1. **Classic Databricks** (not free): a paid workspace where I set up and run my own compute (clusters).
2. **The small SQL warehouse option** Barry mentioned.

**Q: Why does this matter?**
My labs so far run in Databricks Free Edition on **Serverless** compute (the "Serverless" button at the top of my notebooks). It's fine for learning, but I need to know what a real setup for the merchants pipelines would look like and what it would cost.

## The two options

**Q: What's the difference between them?**

| | Classic compute (cluster) | SQL warehouse |
|---|---|---|
| Runs | Notebooks: Python, PySpark and SQL | SQL only |
| Used for | Development and scheduled jobs | SQL queries, dashboards, BI tools |
| Cost | Paid; charged while the cluster is running | Paid; charged while the warehouse is running |

**Q: Which one fits the merchants pipelines?**
To check:
- If the pipelines need Python / PySpark (like the Bronze → Silver → Gold labs), they need cluster or job compute.
- If they can be done entirely in SQL, a small SQL warehouse might be enough, and cheaper.

## Things to find out

- [ ] Ask Barry exactly what he meant by the small SQL warehouse option, and how he'd set it up.
- [ ] Cost of each option: Databricks charges plus the cloud provider's charges.
- [ ] Which cloud it would run on (AWS, Azure or Google Cloud).
- [ ] Whether there's a free trial or free credits for the paid version.
- [ ] Smallest warehouse or cluster size, and auto-stop settings, to keep costs down.
- [ ] Whether my merchants pipelines can be written in SQL only.

## Where it fits in my build (01–10)

| Folder | How it's involved |
|---|---|
| `10_spark_and_databricks` | Free Edition and Serverless compute used for the labs. This section is the next step: choosing paid compute for a real pipeline. |

**Status:** Not started (Dec 2026).

</details>