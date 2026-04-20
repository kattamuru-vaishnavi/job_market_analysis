import dlt

# -------------------------
# 1. JOBS DATA
# -------------------------
@dlt.table(name="bronze_jobs")
def load_jobs():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load("/Volumes/workspace/default/job/ai_jobs.csv")
    )

# -------------------------
# 2. SKILLS DATA
# -------------------------
@dlt.table(name="bronze_skills")
def load_skills():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load("/Volumes/workspace/default/job/skills_demand.csv")
    )

# -------------------------
# 3. COUNTRY / COST DATA
# -------------------------
@dlt.table(name="bronze_cost")
def load_cost():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load("/Volumes/workspace/default/job/country_ai_trends.csv")
    )

# -------------------------
# 4. JOB TITLE MAPPING
# -------------------------
@dlt.table(name="bronze_job_mapping")
def load_job_mapping():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load("/Volumes/workspace/default/job/job_title_mapping.csv")
    )
