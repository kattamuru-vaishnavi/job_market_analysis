import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# -------------------------
# 1. CLEAN JOBS DATA
# -------------------------
@dlt.table(name="silver_jobs")
def clean_jobs():
    df = dlt.read("bronze_jobs")

    window_spec = Window.partitionBy("job_id").orderBy(col("posted_year").desc())

    df = df.withColumn("row_num", row_number().over(window_spec)) \
           .filter(col("row_num") == 1) \
           .drop("row_num")

    df = df.fillna({
        "city": "Unknown",
        "salary_min_usd": 0,
        "salary_max_usd": 0
    })

    df = df.filter(col("salary_min_usd") >= 0) \
           .filter(col("salary_max_usd") >= 0)

    df = df.withColumn("job_title", initcap(col("job_title"))) \
           .withColumn("company_type", initcap(col("company_type"))) \
           .withColumn("industry", initcap(col("industry"))) \
           .withColumn("remote_type", initcap(col("remote_type"))) \
           .withColumn("country", initcap(col("country")))

    return df


# -------------------------
# 2. CLEAN SKILLS DATA
# -------------------------
@dlt.table(name="silver_skills")
def clean_skills():
    df = dlt.read("bronze_skills")

    df = df.dropDuplicates()

    df = df.fillna({
        "skill": "Unknown",
        "skill_category": "Other",
        "skill_level": "Basic"
    })

    df = df.withColumn("skill", upper(col("skill"))) \
           .withColumn("skill_category", initcap(col("skill_category"))) \
           .withColumn("skill_level", initcap(col("skill_level")))

    return df


# -------------------------
# 3. CLEAN COUNTRY TRENDS
# -------------------------
@dlt.table(name="silver_country_trends")
def clean_country_trends():
    df = dlt.read("bronze_cost")

    df = df.dropDuplicates()

    df = df.fillna({
        "remote_percentage": 0,
        "avg_salary_usd": 0
    })

    df = df.withColumn("country", initcap(col("country"))) \
           .withColumn("top_skill", upper(col("top_skill")))

    return df


# -------------------------
# 4. CLEAN JOB MAPPING
# -------------------------
@dlt.table(name="silver_job_mapping")
def clean_job_mapping():
    df = dlt.read("bronze_job_mapping")

    df = df.dropDuplicates()

    df = df.withColumn("job_title", initcap(col("job_title"))) \
           .withColumn("standardized_title", initcap(col("standardized_title"))) \
           .withColumn("role_category", initcap(col("role_category")))

    return df


# -------------------------
# 5. JOB + SKILLS JOIN
# -------------------------
@dlt.table(name="silver_job_skills")
def job_skills():
    jobs = dlt.read("silver_jobs").alias("j")
    skills = dlt.read("silver_skills").alias("s")

    df = jobs.join(skills, col("j.job_id") == col("s.job_id"), "left") \
             .select(
                 "j.*",
                 col("s.skill"),
                 col("s.skill_category"),
                 col("s.skill_level")
             )

    return df


# -------------------------
# 6. JOB + COUNTRY JOIN (FIXED)
# -------------------------
@dlt.table(name="silver_job_country")
def job_country():
    jobs = dlt.read("silver_jobs").alias("j")
    country = dlt.read("silver_country_trends").alias("c")

    df = jobs.join(
        country,
        (col("j.country") == col("c.country")) &
        (col("j.posted_year") == col("c.year")),
        "left"
    ).select(
        "j.*",   # keeps only one country column
        col("c.year"),
        col("c.total_ai_jobs"),
        col("c.avg_salary_usd"),
        col("c.remote_percentage"),
        col("c.top_skill")
    )

    return df


# -------------------------
# 7. FINAL ENRICHED TABLE
# -------------------------
@dlt.table(name="silver_final")
def final_table():
    jobs = dlt.read("silver_jobs").alias("j")
    mapping = dlt.read("silver_job_mapping").alias("m")
    skills = dlt.read("silver_skills").alias("s")

    df = jobs.join(mapping, col("j.job_title") == col("m.job_title"), "left") \
             .join(skills, col("j.job_id") == col("s.job_id"), "left") \
             .select(
                 "j.*",
                 col("m.standardized_title"),
                 col("m.role_category"),
                 col("s.skill"),
                 col("s.skill_category"),
                 col("s.skill_level")
             )

    return df
