# 📊 AI Job Market Analytics using Medallion Architecture

## 🚀 Overview
This project implements an end-to-end **Data Engineering pipeline** using **Databricks, PySpark, and Delta Lake**, following the **Medallion Architecture (Bronze, Silver, Gold)**.

The objective is to analyze **AI & Data Science job market trends** by integrating job postings with cost of living data to generate actionable business insights.

---

## 💼 Business Problem
Job market data is distributed across multiple platforms, making it difficult to:
- Identify **in-demand skills**
- Compare **salary trends across countries**
- Analyze **job demand and hiring patterns**

---

## 📂 Datasets Used

### 🔹 AI Job Market Dataset
- 50,000 records
- Covers job postings from 2020–2026  
- Key fields:
  - `job_id`, `job_title`, `company_industry`, `country`
  - `experience_level`, `years_experience`, `education_level`
  - `skills_python`, `skills_sql`, `skills_ml`, `skills_deep_learning`, `skills_cloud`
  - `salary`, `hiring_urgency`, `job_openings`

---


## 🧱 Data Model

### 🔹 Main Tables
- `jobs`
- `cost_of_living`

### 🔹 Derived Tables
- `skills` (Master table)
- `job_skills` (Bridge table)
- `job_summary` (Gold table)

---

## 🏗️ Architecture: Medallion Model

### 🟤 Bronze Layer (Raw Data)
- Raw ingestion of CSV files
- No transformations applied
- Tables:
  - ai_jobs
  - skills_demand
  - country_ai_trends
  - job_title_mapping

---

### ⚪ Silver Layer (Cleaned & Transformed)
- Data cleaning (null handling, duplicates removal)
- Data type conversion
- Skill normalization

---

### 🟡 Gold Layer (Analytics)
- Aggregated and business-ready datasets

---

## ⚙️ Technologies Used
- Databricks  
- PySpark    
- SQL  

---

## 🔄 Pipeline Workflow

1. Ingest raw datasets into Bronze layer  
2. Clean and transform data in Silver layer  
3. Normalize skill columns into structured tables  
4. Join datasets using common keys (job_title, job_id)  
5. Apply Delta Lake operations:
   - MERGE 
   - UPDATE and DELETE
6. Build Gold layer tables for analytics  

---

## 📈 Key Insights

- Most in-demand skills  
- Average salary by job role  
- Salary vs cost of living comparison  
- Job distribution by country  
- Experience vs salary trends  
- Hiring demand analysis  
- Executive KPI summary  

---

## 👥 Team Roles

- **Ingestion Engineer**
  - Data loading and Bronze layer creation  

- **Transformation Engineer**
  - Data cleaning and Silver layer processing  

- **Analytics Engineer**
  - Gold layer creation and insights generation  

---

## 📦 Deliverables
- Databricks notebooks  
- PySpark scripts  
- SQL queries  
- Gold tables  
- Screenshots  
- Presentation (PPT)  

---

## ▶️ How to Run

1. Upload datasets to Databricks  
2. Execute Bronze layer notebook  
3. Run Silver transformation scripts  
4. Execute Gold layer queries  
5. Analyze outputs in tables or dashboards  

---

## 🎯 Conclusion
This project demonstrates how to build a scalable data pipeline that transforms raw job data into meaningful insights, enabling better understanding of job market trends and decision-making.

---
