# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Module 1 · Explore the Data (~10 min)
# MAGIC
# MAGIC In this workshop you'll deploy an agentic app that reads **governed data** with a SQL Warehouse and **marketing docs** with AI Search (a.k.a vector search). What if there is conflicting information in these two sources?
# MAGIC
# MAGIC > ➡️ Click the **`Run all`** button above this cell to run all of the cells.
# MAGIC
# MAGIC As you browse the output below, look for places where the Product Catalog, Marketing Documentation, and Official policies disagree.
# MAGIC
# MAGIC > **Hint:** Look at the `AudioMax` products and the warranty mentioned in the Product Catalog, Marketing Docs, and the Official Policies.

# COMMAND ----------

# DBTITLE 1,The Product Catalog
# MAGIC %sql
# MAGIC -- THE PRODUCT CATALOG — the structured source of truth for products curated by the data platform team.
# MAGIC -- Scan the data in the `warranty_years` column... anything other than "1"?
# MAGIC SELECT * FROM agent_apps_workshop.shared.products ORDER BY product_name LIMIT 50;

# COMMAND ----------

# DBTITLE 1,The Marketing Documentation
# MAGIC  %sql
# MAGIC -- THE MARKETING DOCS — written to SELL by the GTM team. This table is also indexed in the
# MAGIC -- `product_docs_vs` AI Search index, which means your agent app has fast access to them. 
# MAGIC -- What do you see about warranty in the descriptions for the `AudioMax` headphones?
# MAGIC SELECT * FROM agent_apps_workshop.shared.product_docs LIMIT 20;

# COMMAND ----------

# DBTITLE 1,The Official Policies
# MAGIC %sql
# MAGIC -- THE OFFICIAL POLICIES — what TechMart actually promises (returns, warranty terms).
# MAGIC -- When a customer asks "how long is my warranty?", THIS is where a good agent looks.
# MAGIC SELECT * FROM agent_apps_workshop.shared.policies;

# COMMAND ----------

# DBTITLE 1,Actual Customer Orders
# MAGIC %sql
# MAGIC -- CUSTOMER ORDERS — note what you can and CAN'T see. Customer PII (email, shipping address)
# MAGIC -- is masked by a Unity Catalog column mask for all the lab students. The same masking behavior
# MAGIC -- takes place when your agent looks up information because the app runs on-behalf-of-YOU.
# MAGIC SELECT * FROM agent_apps_workshop.shared.orders LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ### What did you find?
# MAGIC
# MAGIC The company policy is a **1-year** warranty on all products.
# MAGIC
# MAGIC But the marketing docs still show a **3-year** warranty on three `AudioMax` headphone products. Two of these are still in stock and TechMart is taking orders for them. 
# MAGIC
# MAGIC What do these customers think their warranty period is and what's going to happen if one of TechMart's battery suppliers starts shipping faulty batteries?
# MAGIC
# MAGIC > ➡️ Please **Continue** to the next module `02_Add_Genie`.
# MAGIC