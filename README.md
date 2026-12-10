# data_course notes

> Click a section title to open or close it.

## Contents
- ⚙️ Section 1A - DAG folder, .airflowignore, airflow.cfg
- 🐳 Section 2A - Spark in Docker
- ⚡ Section 2B - Spark Foundations Q&A

---

# ⚙️ Section 1 - Airflow

<details>
<summary><b>⚙️ Section 1A - DAG folder, .airflowignore, airflow.cfg</b></summary>

> Where Airflow looks for DAGs, what it ignores,
> and how to keep scripts from running by accident.

---

## Where Airflow looks for DAGs
In `airflow/airflow.cfg` I changed `dags_folder` so it points at the whole
`data_course` folder instead of just `airflow/dags`:

```
dags_folder = /home/dominicbrookes/data_course
```

Airflow searches every subfolder, so any project's DAGs are found
automatically. To undo it, set the line back to `.../data_course/airflow/dags`.

## How Airflow finds DAGs
- Every few minutes Airflow checks every `.py` file in `data_course`,
  whatever it is called. Other file types (`.csv`, `.md`, `.ipynb`) are ignored.
- If a file contains both "airflow" and "dag" (any capitals), Airflow
  runs it to see if a DAG is defined inside.
- If it contains a DAG, the DAG appears in Airflow. If not, nothing happens.

## The `.airflowignore` file
- Lives in `data_course`, next to `.gitignore`.
- Each line is a folder name. Airflow skips that whole folder and never
  reads anything inside it.
- Lines starting with `#` are comments.
- Currently skipped: `.venv_airflow` (Airflow's own install), `.vscode`,
  `01_notebooks`, `logs`.
- New project folders do not need adding. The "airflow and dag" check
  already skips normal scripts.

## Protecting scripts with the main block
If a script in a scanned folder ever contains both words, Airflow will
run it, and any code outside a function will execute. To stop this,
anything that actually runs goes at the bottom inside:

```python
if __name__ == "__main__":
    run_bronze(sys.argv[1])
```

This only runs when I start the file myself in the terminal, not when
Airflow opens it or a DAG imports it.

## Why not a separate Airflow per project?
A new VS Code workspace does not change Airflow. Airflow only reads
`airflow.cfg`. A separate Airflow would mean a new venv, installing
Airflow again, a new home folder, database and login, and stopping the
old one first (both use port 8080). Pointing one Airflow at `data_course`
is a one-time change that works for every project.

I could still set up a separate one in future, for example if a project
needs a different Airflow version or must be completely separate.

</details>

---

# 🐳 Section 2 - Spark

<details>
<summary><b>🐳 Section 2A - Spark in Docker</b></summary>

## Ports

**Q: What are ports?**
A port is a numbered door on a computer. Each program that wants to receive traffic listens on its own number. Jupyter uses 8888 and the Spark UI uses 4040.

**Q: Is the port a link between my computer and the container?**
No. Your computer and the container each have their own full set of ports. `-p 8888:8888` tells Docker to connect your computer's 8888 to the container's 8888.

**Q: Who's talking to who?**
Your browser sends a request to port 8888 on your computer. Docker forwards it to port 8888 in the container, where Jupyter answers. The reply comes back the same way.

**Q: Why are there two Spark ports, 4040 and 4041?**
Each running Spark session needs its own port for its web page. If you had Spark running in two notebooks at once, the second would use 4041. Ports can only be set when the container is created, so the guide opens both just in case.

**Q: Who decides the port numbers?**
Jupyter and Spark choose the container's side (the right-hand number). You choose your computer's side (the left-hand number). That's why your `docker run` command has to open 8888, 4040 and 4041.

## The `-v` folder link

**Q: How does `-v` work?**
It links your spark_lab folder to `/home/jovyan/work` inside the container, so they're the **same folder**. Nothing is copied, and your files stay safe even if the container is deleted.

**Q: So I haven't made a volume, just linked two folders?**
Yes. Because you gave it a folder path, it links the folders rather than making a separate Docker volume.

**Q: What part of the code made the work folder?**
The `-v` line in step 4. Docker created `work` inside the container and linked it to spark_lab.

**Q: How do I find spark_lab in File Explorer?**
Click **Linux** in the sidebar, then your Ubuntu folder, then home, your username, data_course, spark_lab. If you get a "wsl.localhost is not accessible" error, that's a Windows glitch. `wsl --shutdown` in PowerShell or a restart usually fixes it.

## Jupyter

**Q: Why was it asking for a password or token?**
The pop-up opened Jupyter without the token. Using the full link from `docker logs spark-lab` fixed it.

**Q: How do I know it worked?**
You got the London and Leeds table, so Spark is working.

**Q: What is `.ipynb_checkpoints`?**
A hidden folder where Jupyter keeps a backup of your notebook from its last save. You can ignore it.

**Q: If I rename the notebook in Jupyter, does it rename in spark_lab too?**
Yes. It's the same file.

**Q: Can I just delete Untitled.ipynb if I don't want it?**
Yes. Close its tab first, then right-click it in the left panel and choose Delete. If the tab is still open, Jupyter's autosave can bring the file back.

**Q: Can I make a .ipynb file in VS Code and have it appear in Jupyter?**
Yes, as long as you save it in `~/data_course/spark_lab`. It'll show up in **work** (you may need to click refresh in the file panel). Run the code in the browser, though, because Spark is installed in the container, not in your VS Code setup.

## How it all fits together

**Q: I created the container. Did I "open" it from the terminal?**
No. `docker run` started it in the background, and Jupyter started inside it. `docker logs` just showed you what it printed, including the link. From then on, you work in the browser.

**Q: Is the container just connecting me to Spark?**
No, Spark actually **runs inside** the container, along with Python, Java and Jupyter.

**Q: So the browser talks to the container through the port, and the container runs the code?**
Yes. You write code in the browser. It goes through port 8888 to Jupyter in the container. Jupyter runs it with Python, and Python uses Spark. The result comes back through the same port.

**Q: So the container is basically just a program?**
In practice, yes. It's a few programs packaged together and kept separate from the rest of your computer, but you use it like one program: switch it on, use it in the browser, switch it off.

**Q: So it's different from the earlier lab where I brought my own Python files in?**
Yes. In that lab, the container was mainly for running files you'd written. Here, it's a ready-made tool with everything installed. Your own work just sits in the work folder.

## Every class from now on

**Q: What do `docker start spark-lab` and `docker logs spark-lab` do?**
`docker start spark-lab` switches on the container you already made. The ports and folder link from step 4 are saved inside it, so you don't type them again. Jupyter starts inside it and makes a new token.
`docker logs spark-lab` prints the container's messages in your terminal, including the new link with the token. It doesn't open the browser itself: copy the link, or Ctrl-click it.

**Q: When I'm finished, can I just press X on VS Code?**
No. The container runs in the background on its own, so closing VS Code doesn't stop it. Save your notebook, then run `docker stop spark-lab`. It replies with `spark-lab` to confirm it's stopped.

```
docker start spark-lab
docker logs spark-lab
```

Open the new link (the token changes every time), work inside **work**, then:

```
docker stop spark-lab
```

</details>

<details>
<summary><b>⚡ Section 2B - Spark Foundations Q&amp;A</b></summary>

## Doing the labs

**Q: What do I answer the Spark labs in?**
A Jupyter notebook (`.ipynb`) inside the spark-lab container, in your browser. Create it inside **work**.
- Written questions (classify, explain, put in order, multiple choice) go in **Markdown** cells.
- Code questions go in **Code** cells.
- Each code answer starts Spark (`SparkSession.builder...getOrCreate()`), does the task, and ends with `spark.stop()`.

## PySpark

**Q: But the code is Python. Why can't I run it in VS Code?**
It is Python, but it uses PySpark, an extra library, and Spark also needs Java. The container has both. Your VS Code Python probably has neither, so `from pyspark.sql import SparkSession` would fail with "No module named pyspark".

**Q: How do I know code uses PySpark? Does it look different?**
The grammar is normal Python. You can tell from the first line, `from pyspark.sql import SparkSession`, in the same way `import pandas` tells you pandas is used. After that, things like `spark.createDataFrame` and `df.show()` are PySpark commands.

**Q: What's PySpark?**
A Python library, an add-on you install, like pandas. It gives Python commands for controlling Spark. Spark isn't written in Python, so when you write `df.show()`, PySpark passes the instruction to Spark, Spark does the work, and the result comes back to Python.

**Q: So I write the code in Python?**
Yes. PySpark turns your Python commands into instructions for Spark, which does the actual processing. That's why the code runs in the container, where PySpark, Spark and Java are installed.

## Spark

**Q: What does Spark do?**
Spark is an engine for processing large amounts of data. It splits a big table into chunks called **partitions** and works on those chunks at the same time, across several CPU cores on one computer or across lots of machines. That lets it filter, group and join tables far too big for pandas.

**Q: Is the Spark I'm using what I'd use in industry, or a "joke" one?**
It's the real thing: the same Apache Spark companies use, and the same code. The only difference is where it runs. Yours is in **local mode**, on your laptop's cores. In industry it usually runs on a **cluster** of many machines, often through Databricks. Your code would work there almost unchanged.

**Q: How would I access Spark in industry? Not with a container?**
Usually not. Most companies use a cloud platform, most commonly **Databricks**. You log in through your browser, open a notebook a lot like Jupyter, and attach it to a cluster already running in the cloud. Spark is ready to go, so `spark` already exists and there's no setup. Other platforms include AWS EMR, Google Dataproc and Microsoft Fabric.

**Q: How does it connect to VS Code then?**
Often it doesn't, because a lot of people work in Databricks' own notebooks in the browser. If you want VS Code, Databricks has an official extension plus a tool called **Databricks Connect**. You write code in VS Code on your laptop, and when you run it, the code is sent to the cluster in the cloud and the results come back.

**Q: So most people just use Databricks and run it there?**
Yes, for Spark work most people do. VS Code tends to come in for bigger projects, where the code is kept in Git and needs proper testing.

**Q: Is Spark basically just for Python, where the data is massive?**
Massive data is right. That's what it's for: data too big for one computer or for pandas. But it's not only Python. You can use Spark with Scala, Java and R, and with plain SQL through **Spark SQL**, which is used a lot in Databricks.

**Q: Again, though, for big data?**
Yes, big data is the main reason to use it. For small data, pandas or a normal database is usually quicker and simpler, because starting Spark and splitting the work up takes extra time.

**Q: What language is Spark written in?**
Scala, which runs on Java. That's why the container needs Java. You don't have to write Scala, though: you talk to Spark in Python through PySpark, or in Scala, Java, R or SQL.

## Pandas vs Spark

**Q: So I can't use pandas in Spark?**
You can. Pandas is installed in the container, and `toPandas()` turns a Spark DataFrame into a pandas one. That pulls all the data onto one machine, so only do it with small results. There's also the pandas API on Spark (`pyspark.pandas`), where you write pandas-style code and Spark runs it.

**Q: Why would you bother learning pandas then?**
Most data you'll meet is small enough for one computer, and there pandas is simpler and faster. Spark needs a session to start, and splitting small data into partitions makes it slower. Charting and machine learning libraries mostly expect pandas too. A data engineer uses both.

**Q: So, pandas for small data, Spark for big data?**
Yes. If the data fits comfortably in your laptop's memory, use pandas. If it's too big for that, or keeps growing, use Spark.

## PySpark syntax

**Q: What do I write in to make Spark work?**
PySpark. It's Python, but with its own commands like `select`, `filter`, `groupBy` and `withColumn` instead of the pandas ones. You can also write normal SQL with `spark.sql("...")`.

**Q: Is the syntax different from pandas?**
A bit, but the ideas are the same:

| Task | pandas | PySpark |
|---|---|---|
| Remove duplicates | `df.drop_duplicates()` | `df.dropDuplicates()` |
| Filter rows | `df[df["amount"] > 20]` | `df.filter(df["amount"] > 20)` |
| Add a column | `df["vat"] = df["amount"] * 0.2` | `df = df.withColumn("vat", df["amount"] * 0.2)` |
| Drop nulls | `df.dropna()` | `df.dropna()` |

The big difference: you can't change a Spark DataFrame in place. Each step gives you a new one, so you always save it back, like `df = df.filter(...)`. There's no `inplace`.

**Q: How close does it look to pandas?**
Some of it is the same, but overall PySpark looks more like SQL. The command names are things like `select`, `filter`, `where`, `groupBy`, `join` and `orderBy`.

**Q: So it's a cross between SQL and pandas?**
Yes, that's a fair way to put it. You write it in Python on a DataFrame, like pandas, but most commands are named and work like SQL. And `spark.sql()` lets you run plain SQL on your data.

**Q: Am I going to have to learn this syntax?**
Yes, for the course and most data engineering jobs. But the core set is small: about a dozen commands like `select`, `filter`, `withColumn`, `groupBy` and `join` cover most work.

## Cleaning in PySpark

**Q: How would I do my cleaning? Would I write it in pandas?**
With Spark you'd normally write it in PySpark. The steps are the same as usual:
1. Read the raw file: `df = spark.read.csv("file.csv", header=True, inferSchema=True)`
2. Clean it with Spark's commands
3. Write the cleaned data out, usually as Parquet: `df.write.parquet("clean_data")`

If the data's small enough for pandas, you usually wouldn't need Spark at all.

**Q: How do I remove nulls, as an example?**

```python
# remove rows with a null in any column
df = df.dropna()

# only check certain columns
df = df.dropna(subset=["city"])

# the same thing with a filter
df = df.filter(df.city.isNotNull())
```

**Q: Is it the same as pandas, or just very similar?**
Very similar, not the same. `dropna` exists in both, but in Spark you can't drop columns with it and there's no `inplace`.

**Q: But there's a lot of cleaning I need to do. What are the main tools?**
It mostly comes down to a handful. Most come from `pyspark.sql.functions`:

| Problem | Tool |
|---|---|
| Nulls | `dropna` to remove, `fillna` to fill in |
| Duplicates | `dropDuplicates` |
| Text | `trim`, `lower`, `upper`, `regexp_replace` |
| Wrong types | `cast`, e.g. text to numbers |
| Dates | `to_date` |
| Conditional fixes | `when` / `otherwise` (like SQL's CASE WHEN) |
| Renaming | `withColumnRenamed` |

Most of these follow the same pattern: write `withColumn` and put the fix inside it. Anything you can clean in SQL, you can also do through `spark.sql`.

</details>