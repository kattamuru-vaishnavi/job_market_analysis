import dlt
from pyspark.sql.functions import *

# -------------------------
# 1. TOP JOB ROLES DEMAND
# -------------------------
@dlt.table(name="gold_top_roles")
def top_roles():
    df = dlt.read("silver_final")

    result = df.groupBy("standardized_title") \
               .agg(count("job_id").alias("total_jobs")) \
               .orderBy(col("total_jobs").desc())

    return result


# -------------------------
# 2. TOP SKILLS DEMAND
# -------------------------
@dlt.table(name="gold_top_skills")
def top_skills():
    df = dlt.read("silver_final")

    result = df.groupBy("skill") \
               .agg(count("job_id").alias("demand_count")) \
               .orderBy(col("demand_count").desc())

    return result


# -------------------------
# 3. AVERAGE SALARY BY ROLE
# -------------------------
@dlt.table(name="gold_salary_by_role")
def salary_by_role():
    df = dlt.read("silver_jobs")

    result = df.groupBy("job_title") \
               .agg(
                   avg("salary_min_usd").alias("avg_min_salary"),
                   avg("salary_max_usd").alias("avg_max_salary")
               )

    return result


# -------------------------
# 4. JOBS BY COUNTRY
# -------------------------
@dlt.table(name="gold_jobs_by_country")
def jobs_by_country():
    df = dlt.read("silver_jobs")

    result = df.groupBy("country") \
               .agg(count("job_id").alias("total_jobs")) \
               .orderBy(col("total_jobs").desc())

    return result


# -------------------------
# 5. REMOTE VS ONSITE ANALYSIS
# -------------------------
@dlt.table(name="gold_remote_trend")
def remote_trend():
    df = dlt.read("silver_jobs")

    result = df.groupBy("remote_type") \
               .agg(count("job_id").alias("total_jobs"))

    return result


# -------------------------
# 6. EXPERIENCE LEVEL ANALYSIS
# -------------------------
@dlt.table(name="gold_experience_demand")
def experience_demand():
    df = dlt.read("silver_jobs")

    result = df.groupBy("experience_level") \
               .agg(count("job_id").alias("job_count")) \
               .orderBy(col("job_count").desc())

    return result


# -------------------------
# 7. YEARLY JOB TREND
# -------------------------
@dlt.table(name="gold_yearly_trend")
def yearly_trend():
    df = dlt.read("silver_jobs")

    result = df.groupBy("posted_year") \
               .agg(count("job_id").alias("total_jobs")) \
               .orderBy("posted_year")

    return result


# -------------------------
# 8. SKILL DEMAND BY CATEGORY
# -------------------------
@dlt.table(name="gold_skill_category")
def skill_category():
    df = dlt.read("silver_skills")

    result = df.groupBy("skill_category") \
               .agg(count("skill").alias("total_skills"))

    return result
