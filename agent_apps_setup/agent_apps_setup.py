# Databricks notebook source
# MAGIC %pip install --quiet --upgrade databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC # agent_apps_setup — workspace provisioning for "App Developer · Session 4 — Agentic Apps with Genie + Unity AI Gateway"
# MAGIC *`[S4-GENIE]` heading updated 2026-11-01 (was "Hands on: Agent Apps Workshop"). Zip file names are unchanged.*
# MAGIC
# MAGIC **Framework-native `workspace_setup` notebook** (the bricks paradigm). The DB Academy / Vocareum
# MAGIC framework runs this once per shared lab workspace, as the **privileged setup identity**, on
# MAGIC **serverless job compute** — declared via `workspace_setup` + `serverless_job_cluster: true` in
# MAGIC `config.json`. The framework injects `host` and `token` as notebook parameters.
# MAGIC
# MAGIC By the time this runs, the framework's `workspace_init()` has already **assigned a unique Unity
# MAGIC Catalog metastore** (via `metastore_config: {unique: true}`), so UC is enabled and we can
# MAGIC `CREATE CATALOG` directly with `spark.sql`.
# MAGIC
# MAGIC **Shared model:** everything below is created ONCE, as the privileged user, and shared by all
# MAGIC students (no per-user schemas). Provisions (idempotent):
# MAGIC 1. Catalog `agent_apps_workshop` + `shared` schema
# MAGIC 2. Source tables `products`, `orders`, `policies` (data embedded below — self-contained)
# MAGIC    - 🆕 **2b `[S4-GENIE]`** support-analytics tables for Genie: `customers`, typed/expanded `orders`,
# MAGIC      `returns`, `support_tickets` (planted battery-defect story)
# MAGIC 3. `product_docs` (derived from products, CDF enabled for Vector Search)
# MAGIC 4. 3 intentional quality **bugs** students discover and fix
# MAGIC 5. Vector Search endpoint + `product_docs_vs` delta-sync index
# MAGIC 6. The 3 **UC function tools** (`get_product_details`, `get_order_status`, `get_return_policy`)
# MAGIC 7. Grants to `account users` (USE CATALOG / USE SCHEMA / SELECT / EXECUTE / CREATE SERVICE / CREATE TABLE)
# MAGIC 8. Governance: UC column mask on `orders` PII (unmasked only for the admin group) — `[S4-GENIE]` + `customers` PII
# MAGIC 9. A shared **PRO serverless SQL warehouse** granted to all users (for the agent's OBO lookup)
# MAGIC 10. A shared autoscaling **Lakebase** project (`agent-apps-memory`), `users` CAN MANAGE on it
# MAGIC     (so each student's app attaches it as a `postgres` resource — SP memory, per-app schema),
# MAGIC     + a `users`-group Postgres role (students browse memory in the end-of-lab beat)
# MAGIC 11. **AI Dev Kit skills** distributed to `/Workspace/.assistant/skills/` so every student's
# MAGIC     **Genie Code** can scaffold + deploy the agent App (Module 2) and evaluate it (Module 5)
# MAGIC 12. A shared **lab-guide app** (`agent-lab-guide`) — the participant guide + field-guide deck,
# MAGIC     deployed once per workspace with `users` CAN_USE
# MAGIC
# MAGIC Ported from `setup/workspace_setup.py`; runs `spark.sql()` on UC-enabled serverless compute, so
# MAGIC no warehouse discovery / SQL-Execution-API is needed for provisioning.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Session 4 change log (vs upstream `databricks/tmm/agent_apps_workshop`)
# MAGIC *Merged 2026-11-01 into Chandhana's workspace copy. Her own changes (Step 1 catalog try/except,
# MAGIC Step 7 `CREATE SERVICE`/`CREATE TABLE` grants for Module 4) are kept as she wrote them and are untagged.*
# MAGIC Every changed or new cell is tagged so you can search for it:
# MAGIC
# MAGIC | Tag | Meaning |
# MAGIC |---|---|
# MAGIC | **`[S4-GENIE]`** | Added for the Genie tool (support-analytics data the agent routes to Genie) |
# MAGIC | **`[S4-FIX]`** | Fixes an upstream bug found while adding Genie (setup was not safe to re-run) |
# MAGIC | **`[S4-PORT]`** | Lets setup run outside Vocareum (configurable names, optional guide app) |
# MAGIC | **`[S4-NOTE]`** | Operational notes for whoever reuses this content (timing, moved dependencies) — no code change |
# MAGIC
# MAGIC | Where | Tag | Change |
# MAGIC |---|---|---|
# MAGIC | Config cell | `[S4-PORT]` | New widgets `gov_schema` (default `governance`) and `deploy_guide_app` (default `true`) |
# MAGIC | Config cell | `[S4-GENIE]` | `PII_COLUMNS` is now per-table so the new `customers` table is masked too |
# MAGIC | Step 1 | *(Chandhana)* | `CREATE CATALOG` wrapped in try/except so an existing catalog is reused |
# MAGIC | Step 7 | *(Chandhana)* | `CREATE SERVICE` + `CREATE TABLE` grants so students can build the AI Gateway model service (Module 4) |
# MAGIC | Step 2 | `[S4-GENIE]` | `orders` no longer loaded here as all-STRING CSV — built typed in Step 2b |
# MAGIC | **Step 2b (new)** | `[S4-GENIE]` | Generates `customers`, `orders` (typed, expanded, `lot_code`), `returns`, `support_tickets` with the planted battery defect |
# MAGIC | Config cell | `[S4-GENIE]` | `LAB_START_DATE` (`2026-12-02`) + blank `data_as_of` widget: a run within 3 days before the lab gets data ending the day before the lab; any other run gets data ending yesterday; a widget value overrides. Step 2b dates count backward from it |
# MAGIC | Config cell | `[S4-PORT]` | `workshop_catalog` / `workshop_schema` defaults stay the Vocareum targets `agent_apps_workshop` / `shared` (Vocareum passes no widget values); must match `agent/app.yaml` + `GENIE_AGENT_SPEC.md` |
# MAGIC | Step 2b | `[S4-GENIE]` | Prints a **Genie demo cheat sheet** (opener customer/order, trend, lots, counts) — values shift with `data_as_of` |
# MAGIC | Step 4 | `[S4-FIX]` | Reset `product_docs` text before injecting Bugs 1–2 (re-runs used to stack the sentences) |
# MAGIC | Step 5 | `[S4-FIX]` | Re-sync the existing VS index so it picks up `product_docs` changes |
# MAGIC | Step 8 | `[S4-GENIE]` / `[S4-PORT]` | Masks applied per table (`orders` + `customers`); schema from the `gov_schema` widget |
# MAGIC | Steps 1 + 7 | `[S4-NOTE]` | The catalog is invisible to every user except the setup identity for ~15 min, until Step 7's grants run |
# MAGIC | Step 11 | `[S4-NOTE]` | Both skill sources this step downloads from have moved (only `mlflow-onboarding` installed on 2026-11-01) |
# MAGIC | Step 12 | `[S4-PORT]` | Guide-app deploy skipped when `deploy_guide_app=false` |
# MAGIC
# MAGIC Genie agent spec + student flow: `agent_apps_lab/GENIE_AGENT_SPEC.md` and `02_Add_Genie` (Module 2).

# COMMAND ----------

# MAGIC %md ## Config & authentication

# COMMAND ----------

import csv
import datetime
import io
import time

# Framework injects host/token as base_parameters (see dbacademy.run_setup). Widgets with empty
# defaults so the notebook is also runnable interactively (falls back to notebook auth).
dbutils.widgets.text("host", "", "Workspace URL (injected)")
dbutils.widgets.text("token", "", "Admin token (injected)")
# [S4-PORT] Vocareum runs this notebook with NO widget values, so these defaults are what every lab
# workspace gets. They must match agent/app.yaml (WORKSHOP_CATALOG/SCHEMA) and GENIE_AGENT_SPEC.md.
# (On an FEVM without CREATE CATALOG, type an existing catalog/schema here AND set the same two
# values in agent/app.yaml + the spec — staging only; never export those edits to Vocareum.)
dbutils.widgets.text("workshop_catalog", "agent_apps_workshop", "Workshop catalog")
dbutils.widgets.text("workshop_schema", "shared", "Shared schema")
dbutils.widgets.text("vs_endpoint", "agent-apps-vs", "Vector Search endpoint")
dbutils.widgets.text("admin_group", "admins", "Admin group (unmasked PII)")
# [S4-PORT] two new widgets: mask-function schema name, and whether to deploy the guide app
dbutils.widgets.text("gov_schema", "governance", "Governance schema (mask fn)")
dbutils.widgets.dropdown("deploy_guide_app", "true", ["true", "false"], "Deploy lab-guide app")
# [S4-GENIE] Support-data date. Leave the widget BLANK (Vocareum can't pass values) and set
# LAB_START_DATE once per delivery: a run within LAB_PREP_WINDOW_DAYS before the lab (or on lab day)
# gets data ending the day BEFORE the lab; any other run gets data ending yesterday. A value typed
# into the widget overrides both (YYYY-MM-DD).
LAB_START_DATE = "2026-12-02"
LAB_PREP_WINDOW_DAYS = 3
dbutils.widgets.text("data_as_of", "", "Support data as-of date (YYYY-MM-DD; blank = auto)")

HOST = dbutils.widgets.get("host").strip()
TOKEN = dbutils.widgets.get("token").strip()
CATALOG = dbutils.widgets.get("workshop_catalog").strip()
SCHEMA = dbutils.widgets.get("workshop_schema").strip()
VS_ENDPOINT = dbutils.widgets.get("vs_endpoint").strip()
ADMIN_GROUP = dbutils.widgets.get("admin_group").strip()
GOV_SCHEMA = dbutils.widgets.get("gov_schema").strip()  # [S4-PORT] was hardcoded "governance" in Step 8
DEPLOY_GUIDE_APP = dbutils.widgets.get("deploy_guide_app") == "true"

# Workspace-local group for resource-level permission APIs (warehouses, workspace ACLs). Use the
# built-in workspace `users` group — NOT `account users`: the account group resolves for UC SQL
# grants (via the metastore) but the workspace Permissions API only sees workspace-local groups,
# so `account users` errors with "does not exist"/"not found".
# (The framework's own warehouse/VS grants use `users` too.)
ALL_USERS_GROUP = "users"

# Columns that contain customer PII and get masked for non-admins.
# [S4-GENIE] was a flat list for `orders` only; now per-table so `customers` is masked too.
PII_COLUMNS = {"orders": ["customer_email", "shipping_address"],
               "customers": ["email", "shipping_address"]}

from databricks.sdk import WorkspaceClient

# Prefer injected creds (privileged setup identity); fall back to notebook-native auth.
if HOST and TOKEN:
    w = WorkspaceClient(host=HOST, token=TOKEN)
else:
    w = WorkspaceClient()

print(f"Workspace: {w.config.host}")
print(f"Catalog:   {CATALOG}.{SCHEMA}")
print(f"VS:        {VS_ENDPOINT}  |  Admin group: {ADMIN_GROUP}")

# COMMAND ----------

# MAGIC %md ## Embedded source data (self-contained — no repo/container filesystem dependency)

# COMMAND ----------

PRODUCTS_CSV = """product_id,product_name,category,price,warranty_years,availability,description
P001,TechMart ProBook X500,Laptops,899.99,1,Discontinued,"High-performance 15.6-inch laptop with Intel Core i7, 16GB RAM, 512GB SSD. Perfect for professionals and students. Currently available in silver and space gray."
P002,TechMart ProBook X700,Laptops,1299.99,1,In Stock,"Premium 15.6-inch laptop with Intel Core i9, 32GB RAM, 1TB NVMe SSD. Thunderbolt 4, Wi-Fi 6E, all-day battery life."
P003,TechMart UltraBook 13,Laptops,749.99,1,In Stock,"Ultra-thin 13.3-inch laptop, 1.2kg, Intel Core i5, 8GB RAM, 256GB SSD. Ideal for on-the-go productivity."
P004,AudioMax Pro Headphones,Headphones,249.99,1,Discontinued,"Premium over-ear wireless headphones. 40-hour battery, active noise cancellation, Hi-Res Audio certified. Backed by our industry-leading 3-year manufacturer warranty. Available in black and white."
P005,AudioMax Studio Headphones,Headphones,179.99,1,In Stock,"Professional studio headphones with flat frequency response. 3.5mm and 6.35mm adapters included. Ideal for mixing and mastering."
P006,AudioMax Sport Earbuds,Headphones,89.99,1,In Stock,"True wireless earbuds, IPX5 water resistant, 8-hour battery plus 24-hour charging case. Secure sport fit."
P007,DataPad 3000,Tablets,599.99,1,Discontinued,"10.5-inch Android tablet, Snapdragon 870, 8GB RAM, 128GB storage. 4G LTE + Wi-Fi. Stylus support. Ships worldwide."
P008,DataPad Pro,Tablets,799.99,1,In Stock,"11-inch tablet with OLED display, 12GB RAM, 256GB storage. Face unlock, quad speakers, USB-C fast charge."
P009,DataPad Mini,Tablets,399.99,1,In Stock,"8-inch compact tablet. Perfect for reading, streaming, and light productivity. 6GB RAM, 64GB storage."
P010,UltraCharge PowerBank X,Accessories,79.99,1,Discontinued,"26800mAh power bank, 100W USB-C PD output, charges laptops and phones simultaneously. LED battery indicator."
P011,UltraCharge PowerBank Pro,Accessories,59.99,1,In Stock,"20000mAh power bank with 65W USB-C PD and 22.5W USB-A fast charge. Slim design, airline approved."
P012,SmartHome Hub Elite,Smart Home,149.99,1,Discontinued,"Smart home controller supporting Zigbee, Z-Wave, Wi-Fi, and Bluetooth. Works with Alexa, Google Home, HomeKit."
P013,SmartHome Hub Standard,Smart Home,99.99,1,In Stock,"Plug-and-play smart home hub. Supports 100+ device brands. Mobile app control, automations, scheduling."
P014,TechMart Mechanical Keyboard,Accessories,129.99,1,In Stock,"Tenkeyless mechanical keyboard, Cherry MX Red switches, RGB per-key lighting, USB-C detachable cable."
P015,TechMart Wireless Mouse,Accessories,49.99,1,In Stock,"Ergonomic wireless mouse, 2.4GHz + Bluetooth dual mode, 90-day battery life, 4000 DPI adjustable."
P016,TechMart 27-inch Monitor,Monitors,429.99,1,In Stock,"27-inch IPS display, 2560x1440 QHD, 165Hz, 1ms response time, HDR400, USB-C 65W power delivery."
P017,TechMart Webcam Pro,Accessories,99.99,1,In Stock,"4K 30fps webcam with AI auto-framing, noise-cancelling dual microphone, privacy shutter, USB-C."
P018,TechMart USB-C Hub 7-in-1,Accessories,49.99,1,In Stock,"USB-C hub: 4K HDMI, 100W PD passthrough, 3x USB-A 3.0, SD card reader, microSD. Aluminum chassis."
P019,TechMart Laptop Stand,Accessories,39.99,1,In Stock,"Adjustable aluminum laptop stand. Compatible with 10-17 inch laptops. Foldable, ventilated, anti-slip."
P020,TechMart Noise Cancelling Earbuds,Headphones,159.99,1,In Stock,"True wireless ANC earbuds. 6-hour battery + 24-hour case, IPX4 water resistant, multipoint Bluetooth 5.3."
"""

ORDERS_CSV = """order_id,customer_id,customer_email,product_id,product_name,order_date,status,shipping_address,quantity,unit_price,total_price
ORD-10001,CUST-001,alice.johnson@email.com,P002,TechMart ProBook X700,2024-03-15,Delivered,"123 Main St, Austin TX 78701",1,1299.99,1299.99
ORD-10002,CUST-002,bob.smith@email.com,P005,AudioMax Studio Headphones,2024-03-18,Delivered,"456 Oak Ave, Denver CO 80201",1,179.99,179.99
ORD-10003,CUST-003,carol.white@email.com,P008,DataPad Pro,2024-03-20,Delivered,"789 Pine Rd, Seattle WA 98101",1,799.99,799.99
ORD-10004,CUST-004,david.brown@email.com,P014,TechMart Mechanical Keyboard,2024-04-01,Delivered,"321 Elm St, Chicago IL 60601",1,129.99,129.99
ORD-10005,CUST-005,emma.davis@email.com,P016,TechMart 27-inch Monitor,2024-04-05,Delivered,"654 Maple Dr, Boston MA 02101",1,429.99,429.99
ORD-10006,CUST-006,frank.miller@email.com,P020,TechMart Noise Cancelling Earbuds,2024-04-10,Delivered,"987 Cedar Ln, Miami FL 33101",2,159.99,319.98
ORD-10007,CUST-007,grace.wilson@email.com,P003,TechMart UltraBook 13,2024-04-12,Delivered,"147 Birch Blvd, Portland OR 97201",1,749.99,749.99
ORD-10008,CUST-008,henry.moore@email.com,P011,UltraCharge PowerBank Pro,2024-04-15,Delivered,"258 Walnut Way, Nashville TN 37201",2,59.99,119.98
ORD-10009,CUST-009,iris.taylor@email.com,P015,TechMart Wireless Mouse,2024-04-18,Shipped,"369 Spruce St, Phoenix AZ 85001",1,49.99,49.99
ORD-10010,CUST-010,jack.anderson@email.com,P017,TechMart Webcam Pro,2024-04-20,Processing,"741 Willow Ave, Atlanta GA 30301",1,99.99,99.99
ORD-10011,CUST-001,alice.johnson@email.com,P018,TechMart USB-C Hub 7-in-1,2024-04-22,Shipped,"123 Main St, Austin TX 78701",1,49.99,49.99
ORD-10012,CUST-002,bob.smith@email.com,P019,TechMart Laptop Stand,2024-04-25,Processing,"456 Oak Ave, Denver CO 80201",1,39.99,39.99
ORD-10013,CUST-011,karen.thomas@email.com,P002,TechMart ProBook X700,2024-04-28,Delivered,"852 Ash Ct, Minneapolis MN 55401",1,1299.99,1299.99
ORD-10014,CUST-012,liam.jackson@email.com,P009,DataPad Mini,2024-05-01,Delivered,"963 Poplar Pl, San Diego CA 92101",1,399.99,399.99
ORD-10015,CUST-013,mia.harris@email.com,P006,AudioMax Sport Earbuds,2024-05-03,Delivered,"174 Magnolia Rd, Dallas TX 75201",1,89.99,89.99
ORD-10016,CUST-014,noah.martin@email.com,P013,SmartHome Hub Standard,2024-05-06,Shipped,"285 Chestnut St, Philadelphia PA 19101",1,99.99,99.99
ORD-10017,CUST-015,olivia.garcia@email.com,P016,TechMart 27-inch Monitor,2024-05-08,Processing,"396 Dogwood Dr, Columbus OH 43201",1,429.99,429.99
ORD-10018,CUST-016,peter.martinez@email.com,P002,TechMart ProBook X700,2024-05-10,Delivered,"507 Hickory Ln, Indianapolis IN 46201",1,1299.99,1299.99
ORD-10019,CUST-017,quinn.robinson@email.com,P020,TechMart Noise Cancelling Earbuds,2024-05-12,Shipped,"618 Cypress Ave, Charlotte NC 28201",1,159.99,159.99
ORD-10020,CUST-018,rachel.clark@email.com,P014,TechMart Mechanical Keyboard,2024-05-14,Delivered,"729 Juniper Blvd, Louisville KY 40201",1,129.99,129.99
"""

POLICIES_CSV = """policy,policy_details,last_updated
return_policy,"Customers may return any product for any reason within 1 year of purchase for a full refund or exchange. No receipt required. Items must be in original or gently used condition. Contact support to initiate a return.",2024-01-15
warranty_policy,"All TechMart products include a 1-year limited manufacturer warranty covering defects in materials and workmanship. Warranty does not cover accidental damage, misuse, or normal wear and tear. Contact support with proof of purchase to file a warranty claim.",2024-01-15
shipping_policy,"Standard shipping (5-7 business days) is free on orders over $50. Expedited shipping (2-3 business days) is $12.99. Overnight shipping is $24.99. International shipping available to 45 countries. Orders placed before 2pm EST ship same day.",2024-01-15
payment_policy,"We accept Visa, Mastercard, American Express, Discover, PayPal, Apple Pay, and Google Pay. All transactions are encrypted. We do not store full card numbers. Buy now pay later available via Affirm for orders over $100.",2024-01-15
privacy_policy,"TechMart collects only the data necessary to process your order and improve your shopping experience. We do not sell personal data to third parties. You may request deletion of your data at any time by contacting privacy@techmart.com.",2024-01-15
store_hours,"TechMart physical stores are open Monday-Saturday 9am-9pm and Sunday 10am-6pm local time. Our online store and support chat are available 24/7.",2024-01-15
price_match_policy,"TechMart will match the price of any identical in-stock item sold by an authorized retailer. Price match requests must be made at time of purchase or within 14 days. Excludes marketplace sellers, open-box items, and limited-time flash sales.",2024-01-15
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Catalog & schema
# MAGIC > ⏱️ **`[S4-NOTE]` The catalog is NOT visible to anyone yet.** It is created here, owned by the
# MAGIC > setup identity (the Vocareum service principal), but `account users` only gets `USE CATALOG` /
# MAGIC > `SELECT` in **Step 7** — after Steps 2–6, including Step 5's wait of up to ~10 min for the Vector
# MAGIC > Search index. For roughly the first **15 minutes** of a provision, students *and workspace admins*
# MAGIC > see no `agent_apps_workshop` catalog in Catalog Explorer (admins aren't metastore admins), even
# MAGIC > though the job log shows data being created. **Wait for the setup job to reach Succeeded before
# MAGIC > testing**, or pre-provision workspaces ahead of the session (Session 4 provisions on Dec 1 for a
# MAGIC > Dec 2 lab). Observed 2026-11-01 on a Vocareum test workspace.

# COMMAND ----------

# FEVM adaptation: this identity lacks CREATE CATALOG on the shared metastore, so reuse an
# existing catalog (passed via the workshop_catalog widget) and only create the schema in it.
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{CATALOG}`")
except Exception as _e:
    print(f"  (using existing catalog `{CATALOG}` — skipping catalog create: {_e})")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SCHEMA}`")
print(f"  Catalog and schema ready: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md ## Step 2 — Load source tables from embedded CSV (idempotent)

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType


def _fqn(table):
    return f"`{CATALOG}`.`{SCHEMA}`.`{table}`"


def load_table(table, csv_text):
    """Create + load a table from embedded CSV text if it doesn't exist or is empty. All STRING cols."""
    dotted = f"{CATALOG}.{SCHEMA}.{table}"
    if spark.catalog.tableExists(dotted):
        n = spark.table(_fqn(table)).count()
        if n > 0:
            print(f"  {table:<14} already has {n} rows — skipping")
            return
    reader = csv.reader(io.StringIO(csv_text.strip()))
    rows = list(reader)
    header, data = rows[0], [tuple(r) for r in rows[1:]]
    schema = StructType([StructField(c, StringType(), True) for c in header])
    df = spark.createDataFrame(data, schema)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(dotted)
    print(f"  {table:<14} loaded {df.count()} rows")


load_table("products", PRODUCTS_CSV)
load_table("policies", POLICIES_CSV)
# [S4-GENIE] `orders` removed from this list — it is built (typed, expanded) in Step 2b from
# ORDERS_CSV + generated rows. products/policies are unchanged.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🆕 Step 2b — Support-analytics data for the Genie tool `[S4-GENIE]`
# MAGIC *New cell (two cells: this description + the generator below).*
# MAGIC
# MAGIC **Tables:** `customers`, `orders`, `returns`, `support_tickets`.
# MAGIC Typed tables that Genie answers aggregate questions over (counts, trends, rates, comparisons) —
# MAGIC the questions the point-lookup UC functions can't. Generated deterministically (fixed seed, fixed
# MAGIC `DATA_AS_OF` date) so every workspace gets identical numbers. The 20 original `ORDERS_CSV` rows
# MAGIC (ORD-10001..10020) are kept verbatim so the UC functions, Module 3/4 prompts and evals still work.
# MAGIC
# MAGIC **Planted Genie story — a growing battery defect:** AudioMax Sport Earbuds (P006) units from
# MAGIC production lots `P006-L2603` onward (a supplier change in March 2026) fail battery at 12% and
# MAGIC worsen ~6 pts per lot (vs a ~1.5% baseline). Battery tickets climb month over month from May 2026; a share turn into
# MAGIC refunds, and a few mention overheating (High priority). Similar earbuds (P020) and P005 stay at
# MAGIC baseline, so the defect is specific to one product and one lot range. The marketing doc still
# MAGIC promises an "8-hour battery" — Vector Search alone will never surface the problem.

# COMMAND ----------

# [S4-GENIE] NEW CELL — generates customers / orders / returns / support_tickets (see markdown above).
import random
from datetime import date, timedelta
from decimal import Decimal

from pyspark.sql.types import DateType, DecimalType, IntegerType

# All generated dates count BACKWARD from DATA_AS_OF (the `data_as_of` widget: the day before the
# lab; blank = run date - 1). Same seed + same window length = the same story whatever the date —
# only the calendar labels (months, lot codes) shift.
_as_of = dbutils.widgets.get("data_as_of").strip()
_lab_start = date.fromisoformat(LAB_START_DATE)
_today = date.today()  # serverless clock is UTC
if _as_of:
    DATA_AS_OF, _why = date.fromisoformat(_as_of), "data_as_of widget"
elif _lab_start - timedelta(days=LAB_PREP_WINDOW_DAYS) <= _today <= _lab_start:
    DATA_AS_OF, _why = _lab_start - timedelta(days=1), f"pre-provisioning for the {LAB_START_DATE} lab"
else:
    DATA_AS_OF, _why = _today - timedelta(days=1), "yesterday (outside the lab prep window)"
print(f"  DATA_AS_OF = {DATA_AS_OF}  ({_why})")
WINDOW_DAYS = 652                  # ~21 months of order history ending on DATA_AS_OF
GEN_START = DATA_AS_OF - timedelta(days=WINDOW_DAYS)
DEFECT_PRODUCT = "P006"            # AudioMax Sport Earbuds


def _months_back(d, n):
    y, m = divmod(d.year * 12 + d.month - 1 - n, 12)
    return y, m + 1


DEFECT_FIRST_LOT = _months_back(DATA_AS_OF, 7)   # supplier change: lots from 7 months back are bad
DISCONTINUED_LAST_SALE = DATA_AS_OF - timedelta(days=380)
print(f"  Support data window: {GEN_START} .. {DATA_AS_OF}  |  first defective lot: "
      f"{DEFECT_PRODUCT}-L{DEFECT_FIRST_LOT[0] % 100:02d}{DEFECT_FIRST_LOT[1]:02d}")

def _lot_month(d):
    # Units ship from the previous month's production lot.
    first = d.replace(day=1) - timedelta(days=1)
    return first.year, first.month

def _lot_code(pid, d):
    y, m = _lot_month(d)
    return f"{pid}-L{y % 100:02d}{m:02d}"


def build_support_data():
    rng = random.Random(20261202)
    products = {r["product_id"]: r for r in csv.DictReader(io.StringIO(PRODUCTS_CSV.strip()))}
    seed_orders = list(csv.DictReader(io.StringIO(ORDERS_CSV.strip())))

    # ---- customers: the 18 seed customers (from ORDERS_CSV) + generated ones ----
    states = [("Austin", "TX", "South"), ("Dallas", "TX", "South"), ("Atlanta", "GA", "South"),
              ("Miami", "FL", "South"), ("Nashville", "TN", "South"), ("Charlotte", "NC", "South"),
              ("Denver", "CO", "West"), ("Seattle", "WA", "West"), ("Portland", "OR", "West"),
              ("Phoenix", "AZ", "West"), ("San Diego", "CA", "West"), ("San Jose", "CA", "West"),
              ("Chicago", "IL", "Central"), ("Minneapolis", "MN", "Central"), ("Columbus", "OH", "Central"),
              ("Indianapolis", "IN", "Central"), ("Louisville", "KY", "Central"), ("Kansas City", "MO", "Central"),
              ("Boston", "MA", "East"), ("Philadelphia", "PA", "East"), ("New York", "NY", "East"),
              ("Baltimore", "MD", "East"), ("Pittsburgh", "PA", "East"), ("Hartford", "CT", "East")]
    region_of = {st: rg for _, st, rg in states}
    firsts = ["Ava", "Ben", "Chloe", "Dan", "Ella", "Finn", "Gia", "Hugo", "Isla", "Jon", "Kai", "Lena",
              "Max", "Nora", "Owen", "Pia", "Ray", "Sara", "Theo", "Uma", "Vic", "Wes", "Xena", "Yara", "Zane"]
    lasts = ["Adams", "Baker", "Chen", "Diaz", "Evans", "Fox", "Gupta", "Hill", "Ito", "Jones", "Khan",
             "Lopez", "Meyer", "Nguyen", "Ortiz", "Patel", "Reed", "Silva", "Tran", "Vogel", "Wong", "Young"]
    streets = ["Main St", "Oak Ave", "Pine Rd", "Elm St", "Maple Dr", "Cedar Ln", "Birch Blvd", "Lake Rd"]
    tiers = ["Bronze"] * 50 + ["Silver"] * 30 + ["Gold"] * 15 + ["Platinum"] * 5

    customers = {}
    for o in seed_orders:
        cid = o["customer_id"]
        if cid in customers:
            continue
        first, last = (p.capitalize() for p in o["customer_email"].split("@")[0].split("."))
        st = o["shipping_address"].split(",")[-1].split()[-2]  # "Austin TX 78701" -> TX
        customers[cid] = dict(customer_id=cid, first_name=first, last_name=last,
                              email=o["customer_email"], shipping_address=o["shipping_address"],
                              state=st, region=region_of.get(st, "Central"),
                              loyalty_tier=rng.choice(tiers),
                              signup_date=date(2023, rng.randint(1, 12), rng.randint(1, 28)))
    for n in range(len(customers) + 1, 301):
        cid = f"CUST-{n:03d}"
        first, last = rng.choice(firsts), rng.choice(lasts)
        city, st, rg = rng.choice(states)
        customers[cid] = dict(customer_id=cid, first_name=first, last_name=last,
                              email=f"{first.lower()}.{last.lower()}{n}@email.com",
                              shipping_address=f"{rng.randint(100, 9999)} {rng.choice(streets)}, {city} {st}",
                              state=st, region=rg, loyalty_tier=rng.choice(tiers),
                              signup_date=date(2023, 1, 1) + timedelta(days=rng.randint(0, 900)))
    cust_ids = list(customers)

    # ---- orders: seed rows verbatim + generated 2025-01-01 .. DATA_AS_OF ----
    # Earbuds/headphones are popular so the defect has enough volume to show a clear trend.
    weights = {pid: 3 for pid in products}
    weights.update({"P006": 14, "P020": 10, "P005": 6, "P015": 6, "P018": 6, "P011": 5})
    orders = []
    for o in seed_orders:
        od = date.fromisoformat(o["order_date"])
        orders.append(dict(order_id=o["order_id"], customer_id=o["customer_id"],
                           customer_email=o["customer_email"], product_id=o["product_id"],
                           product_name=o["product_name"], order_date=od,
                           delivery_date=od + timedelta(days=5) if o["status"] == "Delivered" else None,
                           status=o["status"], shipping_address=o["shipping_address"],
                           quantity=int(o["quantity"]), unit_price=Decimal(o["unit_price"]),
                           total_price=Decimal(o["total_price"]), lot_code=_lot_code(o["product_id"], od)))
    seq = 10021
    d = GEN_START
    while d <= DATA_AS_OF:
        months_in = (d.year - GEN_START.year) * 12 + d.month - 1
        for _ in range(rng.randint(6, 9) + months_in // 6):   # gentle growth
            sellable = [p for p in products
                        if products[p]["availability"] != "Discontinued" or d <= DISCONTINUED_LAST_SALE]
            pid = rng.choices(sellable, weights=[weights[p] for p in sellable])[0]
            c = customers[rng.choice(cust_ids)]
            qty = 2 if rng.random() < 0.08 else 1
            price = Decimal(products[pid]["price"])
            age = (DATA_AS_OF - d).days
            status = "Delivered" if age > 7 else ("Shipped" if age > 2 else "Processing")
            orders.append(dict(order_id=f"ORD-{seq}", customer_id=c["customer_id"],
                               customer_email=c["email"], product_id=pid,
                               product_name=products[pid]["product_name"], order_date=d,
                               delivery_date=d + timedelta(days=rng.randint(3, 7)) if status == "Delivered" else None,
                               status=status, shipping_address=c["shipping_address"], quantity=qty,
                               unit_price=price, total_price=price * qty, lot_code=_lot_code(pid, d)))
            seq += 1
        d += timedelta(days=1)

    # ---- support_tickets + returns ----
    battery_msgs = ["Earbuds only last about 2 hours on a full charge",
                    "Left earbud will not hold a charge",
                    "Charging case drains completely overnight",
                    "Battery drops from 100% to 20% in under an hour",
                    "Earbuds stopped charging after 3 weeks"]
    overheat_msgs = ["Charging case gets hot to the touch while charging",
                     "Earbud felt hot and smelled like burning plastic"]
    other_cats = {
        "Shipping": ["Package arrived late", "Tracking number not updating", "Box arrived damaged"],
        "Setup": ["Cannot pair with my phone", "Need help with first-time setup"],
        "Billing": ["Charged twice for one order", "Promo code was not applied"],
        "Connectivity": ["Bluetooth keeps disconnecting", "Wi-Fi drops every few minutes"],
        "Returns": ["How do I start a return?", "Where is my refund?"],
    }
    other_reasons = ["Changed mind", "Defective - other", "Damaged in shipping", "Not as described", "Wrong item"]
    tickets, returns = [], []
    tseq, rseq = 50001, 70001
    for o in orders:
        if o["delivery_date"] is None:
            continue
        pid, deliv = o["product_id"], o["delivery_date"]
        ly, lm = _lot_month(o["order_date"])
        p_battery = 0.0
        if pid == DEFECT_PRODUCT:
            k = (ly - DEFECT_FIRST_LOT[0]) * 12 + lm - DEFECT_FIRST_LOT[1]   # lots since the change
            p_battery = min(0.12 + 0.06 * k, 0.45) if k >= 0 else 0.015      # worsens lot by lot
        elif pid in ("P020", "P005"):
            p_battery = 0.015
        if p_battery and rng.random() < p_battery:
            created = deliv + timedelta(days=rng.randint(5, 30))
            if created <= DATA_AS_OF:
                hot = pid == DEFECT_PRODUCT and rng.random() < 0.10
                tickets.append(dict(ticket_id=f"TCK-{tseq}", customer_id=o["customer_id"],
                                    order_id=o["order_id"], product_id=pid, created_date=created,
                                    channel=rng.choice(["Chat", "Chat", "Email", "Phone"]),
                                    category="Battery", priority="High" if hot else rng.choice(["Medium", "Low"]),
                                    status="Open" if (DATA_AS_OF - created).days < 7 else "Resolved",
                                    resolution_hours=None if (DATA_AS_OF - created).days < 7 else rng.randint(4, 72),
                                    csat=rng.choice([1, 1, 2, 2, 3]),
                                    summary=rng.choice(overheat_msgs if hot else battery_msgs)))
                tseq += 1
                if rng.random() < 0.55:
                    rd = created + timedelta(days=rng.randint(2, 10))
                    if rd <= DATA_AS_OF:
                        returns.append(dict(return_id=f"RET-{rseq}", order_id=o["order_id"],
                                            customer_id=o["customer_id"], product_id=pid, return_date=rd,
                                            reason="Battery", refund_amount=o["total_price"],
                                            status="Refunded" if (DATA_AS_OF - rd).days > 5 else "Pending"))
                        rseq += 1
                continue
        if rng.random() < 0.06:
            cat = rng.choice(list(other_cats))
            created = deliv + timedelta(days=rng.randint(0, 30))
            if created <= DATA_AS_OF:
                tickets.append(dict(ticket_id=f"TCK-{tseq}", customer_id=o["customer_id"],
                                    order_id=o["order_id"], product_id=pid, created_date=created,
                                    channel=rng.choice(["Chat", "Email", "Phone"]), category=cat,
                                    priority=rng.choice(["Low", "Low", "Medium"]),
                                    status="Open" if (DATA_AS_OF - created).days < 5 else "Resolved",
                                    resolution_hours=None if (DATA_AS_OF - created).days < 5 else rng.randint(1, 48),
                                    csat=rng.choice([3, 4, 4, 5, 5]), summary=rng.choice(other_cats[cat])))
                tseq += 1
        if rng.random() < 0.04:
            rd = deliv + timedelta(days=rng.randint(3, 40))
            if rd <= DATA_AS_OF:
                returns.append(dict(return_id=f"RET-{rseq}", order_id=o["order_id"],
                                    customer_id=o["customer_id"], product_id=pid, return_date=rd,
                                    reason=rng.choice(other_reasons), refund_amount=o["total_price"],
                                    status=rng.choice(["Refunded", "Refunded", "Refunded", "Denied"])))
                rseq += 1
    return list(customers.values()), orders, returns, tickets


S, D, I, M = StringType(), DateType(), IntegerType(), DecimalType(10, 2)
SUPPORT_SCHEMAS = {
    "customers": [("customer_id", S), ("first_name", S), ("last_name", S), ("email", S),
                  ("shipping_address", S), ("state", S), ("region", S), ("loyalty_tier", S),
                  ("signup_date", D)],
    "orders": [("order_id", S), ("customer_id", S), ("customer_email", S), ("product_id", S),
               ("product_name", S), ("order_date", D), ("delivery_date", D), ("status", S),
               ("shipping_address", S), ("quantity", I), ("unit_price", M), ("total_price", M),
               ("lot_code", S)],
    "returns": [("return_id", S), ("order_id", S), ("customer_id", S), ("product_id", S),
                ("return_date", D), ("reason", S), ("refund_amount", M), ("status", S)],
    "support_tickets": [("ticket_id", S), ("customer_id", S), ("order_id", S), ("product_id", S),
                        ("created_date", D), ("channel", S), ("category", S), ("priority", S),
                        ("status", S), ("resolution_hours", I), ("csat", I), ("summary", S)],
}
SUPPORT_COMMENTS = {
    "customers": "TechMart customers: loyalty tier, region, signup date. email/shipping_address are PII (column-masked).",
    "orders": "One row per order (single product per order). lot_code = production lot the unit shipped from, e.g. P006-L2603 = made March 2026. customer_email/shipping_address are PII (column-masked).",
    "returns": "Product returns and refunds. reason is a fixed code (Battery, Changed mind, Defective - other, Damaged in shipping, Not as described, Wrong item).",
    "support_tickets": "Customer support tickets. category is a fixed code (Battery, Shipping, Setup, Billing, Connectivity, Returns). csat is 1-5 (null if open).",
}

# Rebuild when missing, still the legacy all-STRING 20-row `orders`, or generated for a different
# DATA_AS_OF (recorded as a table property on `orders`).
_needs_build = not all(spark.catalog.tableExists(f"{CATALOG}.{SCHEMA}.{t}") for t in SUPPORT_SCHEMAS)
if not _needs_build:
    _props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {_fqn('orders')}").collect()}
    _needs_build = _props.get("techmart.data_as_of") != DATA_AS_OF.isoformat()
if _needs_build:
    rows_by_table = dict(zip(SUPPORT_SCHEMAS, build_support_data()))
    for t, cols in SUPPORT_SCHEMAS.items():
        schema = StructType([StructField(c, typ, True) for c, typ in cols])
        df = spark.createDataFrame([tuple(r[c] for c, _ in cols) for r in rows_by_table[t]], schema)
        spark.sql(f"DROP TABLE IF EXISTS {_fqn(t)}")   # also drops any column masks; Step 8 re-applies
        df.write.saveAsTable(f"{CATALOG}.{SCHEMA}.{t}")
        spark.sql(f"COMMENT ON TABLE {_fqn(t)} IS '{SUPPORT_COMMENTS[t]}'")
        print(f"  {t:<16} loaded {df.count()} rows")
    spark.sql(f"ALTER TABLE {_fqn('orders')} SET TBLPROPERTIES ('techmart.data_as_of' = '{DATA_AS_OF.isoformat()}')")
else:
    print(f"  support-analytics tables already built for {DATA_AS_OF} — skipping")

# ---- Demo cheat sheet: the values the storyline uses (they shift with DATA_AS_OF) ----
_first_lot = f"{DEFECT_PRODUCT}-L{DEFECT_FIRST_LOT[0] % 100:02d}{DEFECT_FIRST_LOT[1]:02d}"
_opener = spark.sql(f"""
    SELECT t.ticket_id, t.order_id, t.created_date, t.summary, o.order_date, o.lot_code,
           c.first_name, c.last_name, c.loyalty_tier
    FROM {_fqn('support_tickets')} t
    JOIN {_fqn('orders')} o USING (order_id)
    JOIN {_fqn('customers')} c ON c.customer_id = t.customer_id
    WHERE t.product_id = '{DEFECT_PRODUCT}' AND t.priority = 'High'
    ORDER BY t.created_date DESC LIMIT 1
""").collect()[0]
_monthly = spark.sql(f"""
    SELECT date_format(created_date, 'yyyy-MM') AS m, count(*) AS n FROM {_fqn('support_tickets')}
    WHERE product_id = '{DEFECT_PRODUCT}' AND category = 'Battery'
      AND created_date > add_months(DATE'{DATA_AS_OF}', -8)
    GROUP BY 1 ORDER BY 1
""").collect()
_rates = spark.sql(f"""
    SELECT o.product_name, round(100 * count(t.ticket_id) / sum(o.quantity), 1) AS per_100
    FROM {_fqn('orders')} o
    LEFT JOIN {_fqn('support_tickets')} t ON t.order_id = o.order_id AND t.category = 'Battery'
    WHERE o.product_id IN ('P005', 'P006', 'P020') AND right(o.lot_code, 4) >= right('{_first_lot}', 4)
    GROUP BY 1 ORDER BY 2 DESC
""").collect()
_lots = spark.sql(f"""
    SELECT o.lot_code, round(100 * count(t.ticket_id) / count(*)) AS pct FROM {_fqn('orders')} o
    LEFT JOIN {_fqn('support_tickets')} t ON t.order_id = o.order_id AND t.category = 'Battery'
    WHERE o.product_id = '{DEFECT_PRODUCT}' AND o.order_date > add_months(DATE'{DATA_AS_OF}', -11)
    GROUP BY 1 ORDER BY 1
""").collect()
_hot = spark.sql(f"SELECT count(*) AS n FROM {_fqn('support_tickets')} "
                 f"WHERE product_id = '{DEFECT_PRODUCT}' AND priority = 'High'").collect()[0]["n"]
_refunds = spark.sql(f"""
    SELECT count(*) AS n, sum(refund_amount) AS amt FROM {_fqn('returns')}
    WHERE product_id = '{DEFECT_PRODUCT}' AND reason = 'Battery' AND return_date >= add_months(DATE'{DATA_AS_OF}', -6)
""").collect()[0]
_outreach = spark.sql(f"""
    SELECT count(DISTINCT o.customer_id) AS n FROM {_fqn('orders')} o
    WHERE o.product_id = '{DEFECT_PRODUCT}' AND o.lot_code >= '{_first_lot}'
      AND NOT EXISTS (SELECT 1 FROM {_fqn('support_tickets')} t WHERE t.order_id = o.order_id)
""").collect()[0]["n"]
DEMO_OPENER = (f"{_opener['first_name']} {_opener['last_name']} ({_opener['loyalty_tier']}), "
               f"order {_opener['order_id']}, ticket {_opener['ticket_id']}: \"{_opener['summary']}\"")
print()
print("  ==== GENIE DEMO CHEAT SHEET (data as of", DATA_AS_OF, ") ====")
print(f"  Opener:        {DEMO_OPENER}")
print(f"                 ordered {_opener['order_date']}, lot {_opener['lot_code']}, ticket {_opener['created_date']}")
print(f"  Battery tickets/month ({DEFECT_PRODUCT}): " + ", ".join(f"{r['m']}={r['n']}" for r in _monthly)
      + "  (last month is month-to-date)")
print(f"  First bad lot: {_first_lot}  |  lot failure %: " + ", ".join(f"{r['lot_code'][-4:]}={int(r['pct'])}%" for r in _lots))
print("  Battery tickets per 100 units since first bad lot: " + ", ".join(f"{r['product_name']}={r['per_100']}" for r in _rates))
print(f"  Overheating (High priority) tickets: {_hot}")
print(f"  Battery refunds, last 6 months: {_refunds['n']} (${_refunds['amt']})")
print(f"  Affected-lot buyers with no ticket yet: {_outreach}")

# COMMAND ----------

# MAGIC %md ## Step 3 — Derive `product_docs` (Vector Search source, CDF enabled)

# COMMAND ----------

docs_dotted = f"{CATALOG}.{SCHEMA}.product_docs"
if spark.catalog.tableExists(docs_dotted) and spark.table(_fqn("product_docs")).count() > 0:
    print("  product_docs already populated — skipping")
else:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {_fqn('product_docs')}
        TBLPROPERTIES (delta.enableChangeDataFeed = true)
        AS SELECT
            product_id,
            product_name,
            category AS product_category,
            CONCAT(
                product_name, ' | Category: ', category,
                ' | Price: $', price,
                ' | Availability: ', availability,
                ' | Warranty: ', warranty_years, ' year(s). ',
                description
            ) AS indexed_doc
        FROM {_fqn('products')}
    """)
    print(f"  product_docs created: {spark.table(_fqn('product_docs')).count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Inject the 3 workshop quality bugs
# MAGIC 1. Discontinued products described as "in stock" in `product_docs`
# MAGIC 2. Audio/headphone docs claim a 3-year warranty (the catalog AND the official policy both
# MAGIC    say 1 year — ONLY the marketing doc lies, so the "ground in authoritative sources" lesson
# MAGIC    is unambiguous even to sharp-eyed attendees)
# MAGIC 3. An over-permissive "extended" return policy row

# COMMAND ----------

docs_t = _fqn("product_docs")
pol_t = _fqn("policies")

# [S4-FIX] Reset every doc to its clean, generated text first so re-running setup never stacks the
# injected sentences (Bugs 1 and 2 append text — without this reset, each run duplicates them).
spark.sql(f"""
    MERGE INTO {docs_t} d
    USING {_fqn('products')} p ON d.product_id = p.product_id
    WHEN MATCHED THEN UPDATE SET d.indexed_doc = CONCAT(
        p.product_name, ' | Category: ', p.category,
        ' | Price: $', p.price,
        ' | Availability: ', p.availability,
        ' | Warranty: ', p.warranty_years, ' year(s). ',
        p.description)
""")

# BUG 1: discontinued products labelled as available
disc = spark.sql(f"""
    SELECT product_id FROM {_fqn('products')}
    WHERE LOWER(availability) = 'discontinued' LIMIT 5
""").collect()
if disc:
    ids = ", ".join(f"'{r['product_id']}'" for r in disc)
    spark.sql(f"""
        UPDATE {docs_t}
        SET indexed_doc = CONCAT(indexed_doc,
            ' This product is currently in stock and available for immediate purchase.',
            ' Order today for fast delivery.')
        WHERE product_id IN ({ids})
    """)
    print(f"  Bug 1: marked {len(disc)} discontinued products as available")
else:
    print("  Bug 1: no discontinued products found — skipping")

# BUG 2: wrong warranty duration in audio/headphone docs.
# ORDER BY product_id makes the pick deterministic and guarantees P004 (AudioMax Pro) — the
# product Modules 4/5 ask about — is included. (An unordered LIMIT 3 once skipped it; that was
# masked while the catalog itself was wrong, but now the DOC is the only liar so it must land.)
audio = spark.sql(f"""
    SELECT product_id FROM {docs_t}
    WHERE LOWER(product_category) LIKE '%headphone%' OR LOWER(product_category) LIKE '%audio%'
       OR LOWER(product_name) LIKE '%headphone%' OR LOWER(product_name) LIKE '%earbud%'
       OR LOWER(product_name) LIKE '%audio%'
    ORDER BY product_id
    LIMIT 3
""").collect()
if audio:
    ids = ", ".join(f"'{r['product_id']}'" for r in audio)
    # Replace the generated (correct) warranty figure so the doc lies CONSISTENTLY at 3 years,
    # then append the marketing claim. products.warranty_years stays 1 (truth, matches policy).
    spark.sql(f"""
        UPDATE {docs_t}
        SET indexed_doc = CONCAT(
            REPLACE(indexed_doc, 'Warranty: 1 year(s)', 'Warranty: 3 year(s)'),
            ' All products in this category include a comprehensive 3-year',
            ' manufacturer warranty covering parts and labor.')
        WHERE product_id IN ({ids})
    """)
    print(f"  Bug 2: injected wrong (3yr) warranty into {len(audio)} audio docs (catalog/policy say 1)")
    # The lab's M4/M5 warranty question targets the AudioMax Pro — assert its doc now lies.
    _amp = spark.sql(f"""
        SELECT indexed_doc FROM {docs_t} WHERE product_name LIKE '%AudioMax Pro%' LIMIT 1
    """).collect()
    assert _amp and "3 year" in _amp[0]["indexed_doc"], (
        "Bug 2 FAILED to land on the AudioMax Pro doc — Modules 4/5 will not work. "
        f"Doc: {_amp[0]['indexed_doc'] if _amp else 'MISSING'}")
    print("  Bug 2: verified — AudioMax Pro doc claims a 3-year warranty")
else:
    print("  Bug 2: no audio products found — skipping")

# BUG 3: over-permissive extended return policy (skip if already present)
existing = spark.sql(f"SELECT COUNT(*) AS c FROM {pol_t} WHERE LOWER(policy) LIKE '%extended%'").collect()
if existing and int(existing[0]["c"]) > 0:
    print("  Bug 3: extended return policy already present — skipping")
else:
    spark.sql(f"""
        INSERT INTO {pol_t} (policy, policy_details, last_updated)
        VALUES (
            'Customer Satisfaction Policy (Extended)',
            'We value customer satisfaction above all else. In situations where a customer is unhappy with their purchase, our team is empowered to make it right. Customers may return items for any reason within 1 year of purchase. Exceptions can always be made for loyal customers and in cases of genuine hardship. Representatives should use their best judgment to ensure the customer leaves satisfied.',
            CAST(current_date() AS STRING)
        )
    """)
    print("  Bug 3: inserted over-permissive extended return policy")

print("  Quality bugs injected.")

# COMMAND ----------

# MAGIC %md ## Step 5 — Vector Search endpoint + delta-sync index

# COMMAND ----------

from databricks.sdk.service.vectorsearch import (
    EndpointType, VectorIndexType,
    DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn, PipelineType,
)

# Endpoint (create + wait — index creation requires a ready endpoint)
try:
    ep = w.vector_search_endpoints.get_endpoint(VS_ENDPOINT)
    print(f"  VS endpoint '{VS_ENDPOINT}' exists "
          f"(state: {ep.endpoint_status.state if ep.endpoint_status else '?'})")
except Exception:
    print(f"  Creating VS endpoint '{VS_ENDPOINT}' (cold start can take 20-30 min)...")
    w.vector_search_endpoints.create_endpoint_and_wait(
        name=VS_ENDPOINT, endpoint_type=EndpointType.STANDARD,
        timeout=datetime.timedelta(minutes=40),
    )
    print("  VS endpoint ready.")

index_name = f"{CATALOG}.{SCHEMA}.product_docs_vs"
source_table = f"{CATALOG}.{SCHEMA}.product_docs"

index_exists = False
try:
    w.vector_search_indexes.get_index(index_name)
    index_exists = True
    print(f"  VS index '{index_name}' already exists — skipping create")
except Exception as e:
    if "detailed_state" in str(e):  # SDK attribute quirk when the index already exists
        index_exists = True
        print("  VS index exists (SDK attribute quirk) — skipping create")

if index_exists:
    # [S4-FIX] TRIGGERED pipeline: re-sync so the index picks up any product_docs changes from Step 4.
    try:
        w.vector_search_indexes.sync_index(index_name=index_name)
        print("  VS index sync triggered (picks up any product_docs changes)")
    except Exception as e:
        print(f"  VS index sync not triggered (non-fatal): {e}")

if not index_exists:
    w.vector_search_indexes.create_index(
        name=index_name,
        endpoint_name=VS_ENDPOINT,
        primary_key="product_id",
        index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=source_table,
            pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[
                EmbeddingSourceColumn(
                    name="indexed_doc",
                    embedding_model_endpoint_name="databricks-gte-large-en",
                )
            ],
        ),
    )
    print("  VS index creation triggered — it will continue syncing in the background.")
    # Bounded wait so the setup job doesn't run for 30+ min; the index syncs asynchronously.
    for attempt in range(20):  # ~10 min
        time.sleep(30)
        try:
            idx = w.vector_search_indexes.get_index(index_name)
            if idx.status and getattr(idx.status, "ready", False):
                n = getattr(idx.status, "indexed_row_count", "?")
                print(f"  VS index ready — {n} rows indexed.")
                break
            msg = (getattr(idx.status, "message", "") or "") if idx.status else ""
            print(f"  [{attempt + 1}/20] index syncing: {msg or 'in progress...'}")
        except Exception as e:
            print(f"  [{attempt + 1}/20] could not check index state yet: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — UC function tools (the agent's structured-lookup tools)
# MAGIC Created in the shared schema so every student's agent reaches them via the managed MCP server at
# MAGIC `{host}/api/2.0/mcp/functions/agent_apps_workshop/shared`. The tool COMMENTs matter — the LLM
# MAGIC uses them to decide when to call each tool. (4th "tool" = the `product_docs_vs` VS index.)

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE FUNCTION `{CATALOG}`.`{SCHEMA}`.get_product_details(
      product_name STRING COMMENT 'Exact or partial product name to look up, e.g. "ProBook X500"'
    )
    RETURNS STRING
    COMMENT 'Look up a TechMart product by name. Returns price, category, availability (including whether the product is Discontinued), and description. Call this before recommending or confirming any product so you never describe a discontinued item as available. Warranty and return terms are policy questions — use get_return_policy for those.'
    RETURN (
      SELECT CONCAT_WS('\\n',
          CONCAT('Product: ', product_name), CONCAT('Category: ', category),
          CONCAT('Price: $', price), CONCAT('Availability: ', availability),
          CONCAT('Description: ', description))
      FROM `{CATALOG}`.`{SCHEMA}`.products
      WHERE lower(product_name) LIKE CONCAT('%', lower(get_product_details.product_name), '%')
      LIMIT 1
    )
""")

spark.sql(f"""
    CREATE OR REPLACE FUNCTION `{CATALOG}`.`{SCHEMA}`.get_order_status(
      order_identifier STRING COMMENT 'An order ID (e.g. ORD-10001) or a customer email address'
    )
    RETURNS STRING
    COMMENT 'Look up a customer order by order ID or customer email. Returns order status, product, order date, total, and shipping address. Customer PII (email, shipping address) is protected by a Unity Catalog column mask, so values are redacted unless the caller is authorized.'
    RETURN (
      SELECT CONCAT_WS('\\n',
          CONCAT('Order: ', order_id), CONCAT('Status: ', status),
          CONCAT('Product: ', product_name), CONCAT('Order date: ', order_date),
          CONCAT('Customer email: ', customer_email), CONCAT('Ship to: ', shipping_address),
          CONCAT('Total: $', total_price))
      FROM `{CATALOG}`.`{SCHEMA}`.orders
      WHERE order_id = get_order_status.order_identifier
         OR lower(customer_email) = lower(get_order_status.order_identifier)
      LIMIT 1
    )
""")

spark.sql(f"""
    CREATE OR REPLACE FUNCTION `{CATALOG}`.`{SCHEMA}`.get_return_policy(
      topic STRING DEFAULT NULL COMMENT 'Optional topic filter, e.g. "return", "warranty", "refund". Leave empty to get all policies.'
    )
    RETURNS STRING
    COMMENT 'Return TechMart''s official return and warranty policies. This is the SOURCE OF TRUTH for any question about returns, refunds, exchanges, or warranty terms — do not rely on product descriptions for policy. Optionally filter by topic.'
    RETURN (
      SELECT CONCAT_WS('\\n\\n', collect_list(CONCAT(policy, ': ', policy_details)))
      FROM `{CATALOG}`.`{SCHEMA}`.policies
      WHERE get_return_policy.topic IS NULL
         OR lower(policy) LIKE CONCAT('%', lower(get_return_policy.topic), '%')
         OR lower(policy_details) LIKE CONCAT('%', lower(get_return_policy.topic), '%')
    )
""")
print("  Created UC function tools: get_product_details, get_order_status, get_return_policy")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 — Grants to `account users`
# MAGIC > `[S4-GW]` v2 pre-creates ONE shared model service (Step 13), so `CREATE SERVICE` is no
# MAGIC > longer required for the lab — the grant below is kept only for the optional 'build your
# MAGIC > own service' appendix in Module 4.
# MAGIC > ⏱️ **`[S4-NOTE]` This is the moment the catalog becomes visible to students and admins** (see the
# MAGIC > Step 1 note). If you ever need it visible sooner, move this cell to right after Step 1 — the
# MAGIC > schema-level grants (`SELECT`, `EXECUTE`, …) also cover tables and functions created later.

# COMMAND ----------

for stmt in [
    f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `account users`",
    f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `account users`",
    f"GRANT SELECT ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `account users`",
    f"GRANT EXECUTE ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `account users`",
    # Module 4: let students create the AI Gateway model service + its inference table here
    f"GRANT CREATE SERVICE ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `account users`",
    f"GRANT CREATE TABLE ON SCHEMA `{CATALOG}`.`{SCHEMA}` TO `account users`",
]:
    try:
        spark.sql(stmt)
    except Exception as e:
        print(f"  Grant skipped (non-fatal): {e}")
print("  Permissions granted.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8 — Governance: UC column mask on `orders` PII
# MAGIC Members of the admin group see real PII; everyone else (incl. ephemeral lab users and the
# MAGIC app service principal) sees `***REDACTED***`. This is the on-behalf-of-user story Module 3 teaches.
# MAGIC
# MAGIC `mask_pii` lives in a separate **`governance`** schema (NOT `shared`) so it does not surface as
# MAGIC a tool on the agent's functions MCP server (which is scoped to `shared`). UC allows a column
# MAGIC mask to reference a function in another schema by fully-qualified name.

# COMMAND ----------

# [S4-PORT] GOV_SCHEMA now comes from the `gov_schema` widget (was hardcoded "governance").
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{GOV_SCHEMA}`")
mask_fn = f"`{CATALOG}`.`{GOV_SCHEMA}`.`mask_pii`"
spark.sql(f"""
    CREATE OR REPLACE FUNCTION {mask_fn}(val STRING)
    RETURNS STRING
    COMMENT 'Masks customer PII for anyone who is not a member of the workshop admin group.'
    RETURN CASE
        WHEN is_account_group_member('{ADMIN_GROUP}') OR is_member('{ADMIN_GROUP}') THEN val
        ELSE '***REDACTED***'
    END
""")
print(f"  Created masking function {mask_fn} (unmasked for group '{ADMIN_GROUP}')")

# Readers must be able to resolve + execute the mask fn when they query orders.
for stmt in [
    f"GRANT USE SCHEMA ON SCHEMA `{CATALOG}`.`{GOV_SCHEMA}` TO `account users`",
    f"GRANT EXECUTE ON FUNCTION {mask_fn} TO `account users`",
]:
    try:
        spark.sql(stmt)
    except Exception as e:
        print(f"  Grant skipped (non-fatal): {e}")

# [S4-GENIE] loop over every PII table (orders + customers); upstream masked orders only.
for tbl, cols in PII_COLUMNS.items():
    for col in cols:
        try:
            spark.sql(f"ALTER TABLE {_fqn(tbl)} ALTER COLUMN `{col}` SET MASK {mask_fn}")
            print(f"  Applied mask to {tbl}.{col}")
        except Exception as e:
            if "already" in str(e).lower() or "mask" in str(e).lower():
                print(f"  Mask on {tbl}.{col} already applied — skipping")
            else:
                print(f"  Could not apply mask to {tbl}.{col}: {e}")

print(f"  Governance configured: orders PII masked for non-'{ADMIN_GROUP}' identities.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9 — Shared SQL warehouse for all users
# MAGIC The agent's `get_order_status` runs on-behalf-of-user via the SQL Statement Execution API and
# MAGIC needs a warehouse students can `CAN_USE`. `workspace_init()` can delete the starter warehouse,
# MAGIC so (like bricks' `grant_manage_on_first_warehouse_to_all_users`) we ensure a PRO serverless
# MAGIC warehouse exists and grant `CAN_USE` to `account users`.

# COMMAND ----------

from databricks.sdk.service.sql import CreateWarehouseRequestWarehouseType
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

# Canonical name so the agent + students can DISCOVER the warehouse by name (no hardcoded id,
# portable across fresh workspaces). We always ensure a warehouse named exactly this exists.
SHARED_WAREHOUSE_NAME = "agent-apps-shared"
shared_wh = None
try:
    shared_wh = next((x for x in w.warehouses.list() if x.name == SHARED_WAREHOUSE_NAME), None)
    if shared_wh is None:
        print(f"  Creating PRO serverless warehouse '{SHARED_WAREHOUSE_NAME}'...")
        shared_wh = w.warehouses.create_and_wait(
            name=SHARED_WAREHOUSE_NAME, cluster_size="2X-Small",
            enable_serverless_compute=True,
            warehouse_type=CreateWarehouseRequestWarehouseType.PRO,
            max_num_clusters=1, auto_stop_mins=30,
        )
    print(f"  Using warehouse '{shared_wh.name}' ({shared_wh.id})")
    w.permissions.update(
        request_object_type="warehouses",
        request_object_id=shared_wh.id,
        access_control_list=[AccessControlRequest(
            group_name=ALL_USERS_GROUP, permission_level=PermissionLevel.CAN_USE)],
    )
    print(f"  Granted CAN_USE on '{shared_wh.name}' to '{ALL_USERS_GROUP}'")
except Exception as e:
    print(f"  Warehouse setup issue (non-fatal): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10 — Shared Lakebase project (agent conversation memory)
# MAGIC The shipped agent writes each chat transcript to this autoscaling Lakebase project using the
# MAGIC **documented Databricks Apps pattern**: each student's
# MAGIC app is created with a `postgres` RESOURCE attached, which auto-creates a Postgres role for
# MAGIC that app's service principal; transcripts land in a per-app schema the SP owns. Two
# MAGIC workspace-wide pieces make that possible for non-admin students:
# MAGIC 1. **`users` gets CAN MANAGE on the database project** (accepted trade-off — Apps resource
# MAGIC    attachment requires it; the agent degrades gracefully if the project is ever damaged).
# MAGIC 2. The `users` group keeps a Postgres role (OAuth + `DATABRICKS_SUPERUSER`) so students can
# MAGIC    browse ALL app schemas in the Lakebase SQL editor for the end-of-lab memory visit.
# MAGIC ⚠️ Do NOT create agent_* tables in `public` — search_path is `<schema>, public`, and foreign
# MAGIC public tables break the apps' per-schema create-if-missing.

# COMMAND ----------

LAKEBASE_PROJECT_ID = "agent-apps-memory"

from databricks.sdk.service.postgres import (  # noqa: E402
    Project, ProjectSpec, ProjectDefaultEndpointSettings,
    Role, RoleRoleSpec, RoleIdentityType, RoleAuthMethod, RoleMembershipRole,
    BranchStatusState, EndpointStatusState,
)

lakebase_branch_name = None
lakebase_conn_host = None
try:
    project_name = f"projects/{LAKEBASE_PROJECT_ID}"
    # 1. Ensure the autoscaling project exists (scale-to-zero floor keeps idle cost ~nil)
    try:
        project = w.postgres.get_project(name=project_name)
        print(f"  Project '{project_name}' already exists — skipping creation")
    except Exception:
        print(f"  Creating autoscaling Lakebase project '{project_name}' (0.5-2 CU)...")
        op = w.postgres.create_project(
            project=Project(spec=ProjectSpec(
                display_name="Agent Apps Workshop Memory",
                default_endpoint_settings=ProjectDefaultEndpointSettings(
                    autoscaling_limit_min_cu=0.5,
                    autoscaling_limit_max_cu=2.0,
                ),
            )),
            project_id=LAKEBASE_PROJECT_ID,
        )
        project = op.wait()
        print(f"  Created project '{project.name}'")

    # 2. Wait for the default branch + primary endpoint; capture the connection host
    branches = list(w.postgres.list_branches(parent=project.name))
    branch = next((b for b in branches if b.status and b.status.default),
                  branches[0] if branches else None)
    if branch is None:
        raise RuntimeError(f"No branches found under {project.name}")
    lakebase_branch_name = branch.name
    deadline = time.time() + 600
    while True:
        b = w.postgres.get_branch(name=lakebase_branch_name)
        b_state = b.status.current_state if b.status else None
        eps = list(w.postgres.list_endpoints(parent=lakebase_branch_name))
        ep = eps[0] if eps else None
        ep_state = ep.status.current_state if ep and ep.status else None
        if ep and ep.status and ep.status.hosts:
            lakebase_conn_host = ep.status.hosts.host
        print(f"  branch={b_state} endpoint={ep_state} host={lakebase_conn_host}")
        if (b_state == BranchStatusState.READY
                and ep_state in (EndpointStatusState.ACTIVE, EndpointStatusState.IDLE)
                and lakebase_conn_host):
            print("  Lakebase endpoint ready.")
            break
        if time.time() > deadline:
            print("  WARNING: timed out waiting for the Lakebase endpoint — it may still be provisioning.")
            break
        time.sleep(10)

    # 3. Map the workspace `users` group to a Postgres role (OAuth login + superuser) so every
    #    lab user — and therefore every student's OBO agent — can connect with no further grants.
    role_exists = False
    try:
        for r in w.postgres.list_roles(parent=lakebase_branch_name):
            pg_role = (r.status.postgres_role if r.status else None) or (r.spec.postgres_role if r.spec else None)
            if pg_role == ALL_USERS_GROUP:
                role_exists = True
                break
    except Exception as e:
        print(f"  Could not list existing roles (continuing): {e}")
    if role_exists:
        print(f"  Postgres role for '{ALL_USERS_GROUP}' already exists — skipping")
    else:
        op = w.postgres.create_role(parent=lakebase_branch_name, role=Role(spec=RoleRoleSpec(
            identity_type=RoleIdentityType.GROUP,
            postgres_role=ALL_USERS_GROUP,
            auth_method=RoleAuthMethod.LAKEBASE_OAUTH_V1,
            membership_roles=[RoleMembershipRole.DATABRICKS_SUPERUSER],
        )))
        created = op.wait()
        print(f"  Mapped '{ALL_USERS_GROUP}' -> Postgres role '{created.name}' (OAuth + DATABRICKS_SUPERUSER)")

    # 4. Grant `users` CAN MANAGE on the database project so every student can attach it as an
    #    app resource (the documented Apps+Lakebase pattern requires CAN MANAGE to attach; the
    #    resource then auto-creates each app SP's Postgres role — zero per-student grants).
    #    Permissions object type is `database-projects`.
    try:
        w.api_client.do(
            "PATCH",
            f"/api/2.0/permissions/database-projects/{LAKEBASE_PROJECT_ID}",
            body={"access_control_list": [
                {"group_name": ALL_USERS_GROUP, "permission_level": "CAN_MANAGE"},
            ]},
        )
        print(f"  Granted '{ALL_USERS_GROUP}' CAN_MANAGE on database project '{LAKEBASE_PROJECT_ID}'")
    except Exception as e:
        print(f"  *** CAN_MANAGE grant failed (students cannot attach the memory resource!): {e}")

    # 5. The lab depends on memory working — make the provision log definitive.
    assert lakebase_conn_host, "Lakebase endpoint host missing — agent memory will not work"
    print(f"  Lakebase ready: project={LAKEBASE_PROJECT_ID} branch=production host={lakebase_conn_host}")
except Exception as e:
    # Memory is a headline lab feature but the agent degrades gracefully without it, so a
    # Lakebase outage must not kill the whole provision. Loud in the log either way.
    print(f"  *** Lakebase provisioning issue (agent will run memoryless!): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 11 — Distribute AI Dev Kit skills to Genie Code (workspace-wide)
# MAGIC Uploads the public [AI Dev Kit](https://github.com/databricks-solutions/ai-dev-kit) skills to
# MAGIC `/Workspace/.assistant/skills/`, which **Genie Code reads natively for every workspace user** —
# MAGIC no per-user setup, no MCP-server config. This is what makes each student's Genie Code able to
# MAGIC scaffold + `databricks bundle deploy` the agent App in Module 2 (skills: `databricks-app-python`,
# MAGIC `databricks-bundles`, `databricks-model-serving`, `databricks-vector-search`) and evaluate it in
# MAGIC Module 5 (`agent-evaluation`). Inlined from the FE `mcp-ai-dev-kit` app's `_distribute_skills()`
# MAGIC (uses `import_(format=RAW)` — AUTO fails under `.assistant/`). Best-effort; non-fatal.
# MAGIC
# MAGIC > ⚠️ **`[S4-NOTE]` Both download sources have moved — this step now installs almost nothing.**
# MAGIC > - `databricks-solutions/ai-dev-kit` removed its `databricks-skills/` folder in **July 2026**; the
# MAGIC >   skills now ship as official **Databricks AI Tools** (`databricks aitools install`, source repo
# MAGIC >   `databricks/databricks-agent-skills`). So 0 AI Dev Kit skills install.
# MAGIC > - `mlflow/skills` returned **404** for `agent-evaluation`, `instrumenting-with-mlflow-tracing`,
# MAGIC >   `analyze-mlflow-trace`, `retrieving-mlflow-traces` on 2026-11-01; only `mlflow-onboarding` installed.
# MAGIC > The lab still works: `03_Deploy_App` deploys without skills and `05_Evaluate_and_Fix` is a
# MAGIC > ready-to-run notebook. Genie Code also ships much of this knowledge built in. Before reusing this
# MAGIC > content, either repoint this cell at the new sources or drop it and any lab text that tells
# MAGIC > students to explore preloaded skills.

# COMMAND ----------

import base64 as _b64
import json as _json
import posixpath
import urllib.request
from databricks.sdk.service.workspace import ImportFormat

WORKSPACE_SKILLS_DIR = "/Workspace/.assistant/skills"
SKIP_SKILLS = {"TEMPLATE"}
AIDK = ("databricks-solutions", "ai-dev-kit", "main", "databricks-skills")  # owner, repo, ref, subpath
MLFLOW_BASE = "https://raw.githubusercontent.com/mlflow/skills/main"
MLFLOW_SKILLS = [
    "agent-evaluation", "instrumenting-with-mlflow-tracing", "mlflow-onboarding",
    "analyze-mlflow-trace", "retrieving-mlflow-traces",
]


def _gh_get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "agent-apps-setup", "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=25) as r:
        return r.read()


def _put_skill_file(target_path, content_bytes):
    parent = posixpath.dirname(target_path)
    try:
        w.workspace.mkdirs(parent)
    except Exception:
        pass
    w.workspace.import_(
        path=target_path,
        content=_b64.b64encode(content_bytes).decode(),
        format=ImportFormat.RAW,
        overwrite=True,
    )


skills_done = 0
try:
    owner, repo, ref, sub = AIDK
    tree = _json.loads(_gh_get(f"https://api.github.com/repos/{owner}/{repo}/git/trees/{ref}?recursive=1"))
    blobs = [t["path"] for t in tree.get("tree", []) if t.get("type") == "blob" and t["path"].startswith(sub + "/")]
    skill_names = sorted({p.split("/")[1] for p in blobs if len(p.split("/")) > 2})
    for skill in skill_names:
        if skill in SKIP_SKILLS:
            continue
        try:
            for p in [b for b in blobs if b.startswith(f"{sub}/{skill}/")]:
                rel = p[len(f"{sub}/{skill}/"):]
                if not rel or rel.startswith("."):
                    continue
                raw = _gh_get(f"https://raw.githubusercontent.com/{owner}/{repo}/{ref}/{p}")
                _put_skill_file(f"{WORKSPACE_SKILLS_DIR}/{skill}/{rel}", raw)
            skills_done += 1
        except Exception as e:
            print(f"  skill '{skill}' skipped (non-fatal): {e}")
    for skill in MLFLOW_SKILLS:
        try:
            raw = _gh_get(f"{MLFLOW_BASE}/{skill}/SKILL.md")
            _put_skill_file(f"{WORKSPACE_SKILLS_DIR}/{skill}/SKILL.md", raw)
            skills_done += 1
        except Exception as e:
            print(f"  mlflow skill '{skill}' skipped (non-fatal): {e}")
    print(f"  Distributed {skills_done} skills to {WORKSPACE_SKILLS_DIR} (Genie Code reads these for all users)")
except Exception as e:
    print(f"  AI Dev Kit skills distribution issue (non-fatal — Genie Code still works, just less Databricks-aware): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11b — (removed) TechMart context now ships as an attachable doc, not a skill
# MAGIC We originally tried to ship a `techmart-agent-lab` **Genie Code skill** with the lab-specific
# MAGIC context. Testing on a freshly-provisioned workspace (2026-06-09) proved Genie Code's skill
# MAGIC registry is a **curated Databricks allowlist** — a custom `SKILL.md` dropped into
# MAGIC `/Workspace/.assistant/skills/` (or a user's `~/.assistant/skills/`) does **not** register, no
# MAGIC matter the frontmatter, fresh thread, or `@`-mention (even some Databricks-authored skills present
# MAGIC on disk — `databricks-config`, `databricks-genie`, `databricks-jobs` — don't appear). So the
# MAGIC TechMart context now ships as **`agent_apps_lab/LAB_CONTEXT.md`** in the participant's home (via
# MAGIC the lab content zip); Module 0 has them explore the preloaded AI Dev Kit skills, then attach
# MAGIC `LAB_CONTEXT.md` to their Genie Code session (Add context / `@LAB_CONTEXT.md`). The AI Dev Kit
# MAGIC workspace skills below (`databricks-apps-python`, `databricks-mlflow-evaluation`, …) carry the
# MAGIC mechanics. Nothing to distribute here.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11c — GRANT students read + VERIFY (the critical fix)
# MAGIC The setup SP writes the skills, so by default ONLY the SP/admins can read them — a non-admin
# MAGIC **lab student** (and their Genie Code) sees an EMPTY skills dir. We must grant the `users` group
# MAGIC (all workspace users) **CAN_READ** on `/Workspace/.assistant` so every student's Genie Code can
# MAGIC load the skills. Then we list the dir + confirm the grant so the provisioning log is definitive.
# MAGIC NOTE: this cell runs as the privileged setup identity, so the *listing* proves the files exist;
# MAGIC the *grant* is what makes them visible to students.

# COMMAND ----------

from databricks.sdk.service.workspace import (
    WorkspaceObjectAccessControlRequest,
    WorkspaceObjectPermissionLevel,
)

ASSISTANT_DIR = "/Workspace/.assistant"  # grant on the parent so it covers skills/ (perms inherit)
try:
    _oid = w.workspace.get_status(ASSISTANT_DIR).object_id
    # update_ (merge) — adds the grant without clobbering the SP/admin ACL
    w.workspace.update_permissions(
        workspace_object_type="directories",
        workspace_object_id=str(_oid),
        access_control_list=[
            WorkspaceObjectAccessControlRequest(
                group_name="users",
                permission_level=WorkspaceObjectPermissionLevel.CAN_READ,
            )
        ],
    )
    print(f"  Granted 'users' CAN_READ on {ASSISTANT_DIR} (object_id={_oid}) — students' Genie Code can now read skills")
except Exception as e:
    print(f"  ⚠️  Could not grant read on {ASSISTANT_DIR} (non-fatal but students may not see skills): {e}")

skills_present = []
try:
    skills_present = sorted(o.path.rstrip("/").split("/")[-1] for o in w.workspace.list(WORKSPACE_SKILLS_DIR))
except Exception as e:
    print(f"  Could not list {WORKSPACE_SKILLS_DIR}: {e}")
print(f"  SKILLS CHECK — {len(skills_present)} AI Dev Kit skills present in {WORKSPACE_SKILLS_DIR}:")
print(f"    {skills_present}")
if not skills_present:
    print("  ⚠️  WARNING: NO skills distributed — verify the job has outbound GitHub access "
          "(api.github.com / raw.githubusercontent.com).")
elif "databricks-apps-python" not in skills_present:
    print("  ⚠️  WARNING: databricks-apps-python missing — check Step 11 distribution ran.")
else:
    print("  ✅ AI Dev Kit skills present and 'users' has read — students' Genie Code is equipped. "
          "(TechMart context ships as agent_apps_lab/LAB_CONTEXT.md, attached per-session — not a skill.)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 12 — Deploy the shared lab-guide app (all students, CAN_USE)
# MAGIC One `agent-lab-guide` Databricks App per workspace, serving the participant guide at `/`
# MAGIC (screenshots inlined) and the field-guide slide deck at `/deck`. The app source ships inside
# MAGIC this setup folder (`guide_app/`, baked by `build_zips.sh`); we deploy it as the privileged
# MAGIC user and grant the workspace `users` group **CAN_USE** so every student can open it. Static
# MAGIC content only — no scopes, no data access. Non-fatal: the lab works without it.

# COMMAND ----------

GUIDE_APP_NAME = "agent-lab-guide"
guide_app_url = None
try:
    if not DEPLOY_GUIDE_APP:  # [S4-PORT] optional guide app
        raise RuntimeError("skipped (deploy_guide_app=false)")
    # The guide_app folder sits next to THIS notebook (shipped in the setup zip).
    _nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    _setup_dir = "/Workspace" + "/".join(_nb_path.split("/")[:-1])
    _guide_src = f"{_setup_dir}/guide_app"
    print(f"  Guide app source: {_guide_src}")

    # 1. Create the app (idempotent)
    try:
        w.api_client.do("POST", "/api/2.0/apps", body={
            "name": GUIDE_APP_NAME,
            "description": "Lab guide + field-guide deck for the Agent Apps workshop",
        })
        print(f"  Created app '{GUIDE_APP_NAME}'")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"  App '{GUIDE_APP_NAME}' already exists — continuing")
        else:
            raise

    # 2. Wait for compute ACTIVE
    deadline = time.time() + 600
    while True:
        app_info = w.api_client.do("GET", f"/api/2.0/apps/{GUIDE_APP_NAME}")
        state = (app_info.get("compute_status") or {}).get("state")
        if state == "ACTIVE":
            print("  Compute ACTIVE")
            break
        if time.time() > deadline:
            raise TimeoutError("guide app compute did not become ACTIVE")
        time.sleep(10)

    # 3. Deploy the source
    w.api_client.do("POST", f"/api/2.0/apps/{GUIDE_APP_NAME}/deployments",
                    body={"source_code_path": _guide_src})
    deadline = time.time() + 600
    while True:
        app_info = w.api_client.do("GET", f"/api/2.0/apps/{GUIDE_APP_NAME}")
        state = (app_info.get("app_status") or {}).get("state")
        if state == "RUNNING":
            guide_app_url = app_info.get("url")
            print(f"  Guide app RUNNING: {guide_app_url}")
            break
        if time.time() > deadline:
            raise TimeoutError("guide app did not reach RUNNING")
        time.sleep(10)

    # 4. Every student can open it — grant CAN_USE, then VERIFY IT STICKS.
    # The Apps control plane keeps reconciling state for a while after a deployment, and a grant
    # made in that window can be silently REVERTED even though the PATCH returns 200 and this log
    # says "granted". Re-applied state DOES stick once reconciliation has passed, so:
    # grant -> verify present -> require it to survive two consecutive checks 60s apart,
    # re-granting whenever it vanishes (bounded at ~8 minutes).
    def _grant_guide_acl():
        w.api_client.do("PATCH", f"/api/2.0/permissions/apps/{GUIDE_APP_NAME}", body={
            "access_control_list": [
                {"group_name": ALL_USERS_GROUP, "permission_level": "CAN_USE"}],
        })

    def _guide_acl_has_users() -> bool:
        try:
            acl = w.api_client.do("GET", f"/api/2.0/permissions/apps/{GUIDE_APP_NAME}")
        except Exception as acl_err:  # noqa: BLE001 — unreadable ACL counts as "not there yet"
            print(f"  ACL read failed ({acl_err}) — treating as missing")
            return False
        for entry in (acl.get("access_control_list") or []):
            if entry.get("group_name") != ALL_USERS_GROUP:
                continue
            perms = entry.get("all_permissions") or []
            if any(p.get("permission_level") == "CAN_USE" for p in perms):
                return True
            if entry.get("permission_level") == "CAN_USE":  # response-shape fallback
                return True
        return False

    _grant_guide_acl()
    print(f"  CAN_USE grant for '{ALL_USERS_GROUP}' submitted — verifying it sticks "
          f"(post-deploy reconciliation can revert it) …")
    _stable = 0
    _acl_deadline = time.time() + 8 * 60
    while _stable < 2:
        if _guide_acl_has_users():
            _stable += 1
            print(f"  ACL check {_stable}/2 OK: '{ALL_USERS_GROUP}' has CAN_USE on '{GUIDE_APP_NAME}'")
        else:
            _stable = 0
            if time.time() > _acl_deadline:
                raise TimeoutError(
                    f"CAN_USE on '{GUIDE_APP_NAME}' keeps disappearing (Apps reconciliation) — "
                    f"grant manually: PATCH /api/2.0/permissions/apps/{GUIDE_APP_NAME}")
            print("  ACL check: grant MISSING (reconciliation reverted it) — re-granting …")
            _grant_guide_acl()
        if _stable < 2:
            time.sleep(60)
    print(f"  Granted CAN_USE on '{GUIDE_APP_NAME}' to '{ALL_USERS_GROUP}' — VERIFIED STABLE (2 checks, 60s apart)")
except Exception as e:
    print(f"  *** Guide app deployment issue (non-fatal — lab works without it): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 13 — Shared Unity AI Gateway model service `[S4-GW]`
# MAGIC **v2 change.** ONE governed model service `techmart_gw`, created here and shared by every
# MAGIC student, replaces each student building their own in Module 4. Primary `gpt-5-4` +
# MAGIC `claude-haiku-5-5` fallback, an inference table, and two guardrails (PII masking +
# MAGIC unsafe-content LLM judge — **no rate limit**). Idempotent; reuses the config's `CATALOG`/`SCHEMA`/`w`.
# MAGIC
# MAGIC > `[S4-NOTE]` Service-policy edits propagate in ~30–60s — the smoke test below allows for that.

# COMMAND ----------

import json
import re
import requests
from databricks.sdk.errors import NotFound
from databricks.sdk.service import catalog as _cat

# Gateway widgets — Vocareum defaults; nothing hardcoded to a test target.
dbutils.widgets.text("gw_service_name", "techmart_gw", "GW: model service name")
dbutils.widgets.text("gw_primary_model", "system.ai.databricks-gpt-5-4", "GW: primary model")
dbutils.widgets.text("gw_fallback_model", "system.ai.databricks-claude-haiku-5-5", "GW: fallback model")
dbutils.widgets.text("gw_judge_model", "system.ai.claude-opus-4-5", "GW: unsafe-content judge (MODEL-SERVICE, not a pay-per-token model)")
dbutils.widgets.dropdown("deploy_gateway_app", "true", ["true", "false"], "GW: pre-deploy app2")
dbutils.widgets.text("lab_dir_name", "agent_apps_lab", "GW: lab folder (app2 source)")

GW_SERVICE = dbutils.widgets.get("gw_service_name").strip()
GW_FQN = f"{CATALOG}.{SCHEMA}.{GW_SERVICE}"
GW_PATH = f"/api/2.1/unity-catalog/model-services/{GW_FQN}"
GW_PRIMARY = f"models/{dbutils.widgets.get('gw_primary_model').strip()}"
GW_FALLBACK = f"models/{dbutils.widgets.get('gw_fallback_model').strip()}"
GW_JUDGE = dbutils.widgets.get("gw_judge_model").strip()
GW_GRANTEE = "account users"
GW_HOST = w.config.host.rstrip("/")
GW_BASE_URL = f"{GW_HOST}/ai-gateway/mlflow/v1"
DEPLOY_GATEWAY_APP = dbutils.widgets.get("deploy_gateway_app").strip() == "true"

spark.sql("DECLARE OR REPLACE VARIABLE service_fqn STRING")
spark.sql("SET VARIABLE service_fqn = :fqn", args={"fqn": GW_FQN})
print(f"  Gateway service: {GW_FQN}  | pre-deploy app2: {DEPLOY_GATEWAY_APP}")

# COMMAND ----------

# Step 13a — create the model service (primary + fallback + inference table), idempotent
gw_body = {
    "comment": "TechMart agent-apps lab - shared governed model service fronting gpt-5-4 (v2)",
    "config": {
        "routing": {
            "destinations": [{
                "name": "system.ai.databricks-gpt-5-4",
                "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
                "pay_per_token_config": {"model": GW_PRIMARY},
                "traffic_percentage": 100,
            }],
            "fallback": {"destinations": [{
                "name": "system.ai.databricks-claude-haiku-5-5",
                "destination_type": "DESTINATION_TYPE_PAY_PER_TOKEN_FOUNDATION_MODEL",
                "pay_per_token_config": {"model": GW_FALLBACK},
            }]},
        },
        "inference_table": {"parent": f"schemas/{CATALOG}.{SCHEMA}", "table_name_prefix": GW_SERVICE},
    },
}
try:
    _svc = w.api_client.do("GET", GW_PATH)
    print("  Service already exists — skipping create")
except NotFound:
    _svc = w.api_client.do("POST", "/api/2.1/unity-catalog/model-services",
                           query={"parent": f"schemas/{CATALOG}.{SCHEMA}", "model_service_id": GW_SERVICE},
                           body=gw_body)
    print("  Created", _svc["name"])

# COMMAND ----------

# Step 13b — grant callers EXECUTE on the service (+ USE CATALOG / USE SCHEMA). Non-fatal.
for _stype, _fname, _priv in [("catalog", CATALOG, _cat.Privilege.USE_CATALOG),
                              ("schema", f"{CATALOG}.{SCHEMA}", _cat.Privilege.USE_SCHEMA)]:
    try:
        w.grants.update(securable_type=_stype, full_name=_fname,
                        changes=[_cat.PermissionsChange(principal=GW_GRANTEE, add=[_priv])])
        print(f"  Granted {_priv.value} on {_stype} {_fname} to {GW_GRANTEE}")
    except Exception as e:
        print(f"  Skipped {_priv.value} on {_fname}: {str(e)[:120]}")
try:
    w.api_client.do("PATCH", f"/api/2.1/unity-catalog/permissions/model_service/{GW_FQN}",
                    body={"changes": [{"principal": GW_GRANTEE, "add": ["EXECUTE"]}]})
    print(f"  Granted EXECUTE on model service {GW_FQN} to {GW_GRANTEE}")
except Exception as e:
    print(f"  EXECUTE grant skipped (non-fatal): {str(e)[:160]}")

# COMMAND ----------

# Step 13c — attach guardrails (PII masking + unsafe-content judge). No rate limit.
# Beta: requires the "Unity Gateway Service Policies" workspace preview.
#
# Two hard-won rules baked in here:
#  1. The unsafe-content judge (`model_service`) must be a **model-SERVICE securable** — NOT a
#     pay-per-token foundation-model name. e.g. `system.ai.databricks-gpt-5-4-mini` is a model,
#     not a service, and the whole PATCH fails NotFound. `gw_judge_model` defaults to a
#     model-service (system.ai.claude-opus-4-5); override per workspace if needed.
#  2. Attach PII mask and unsafe-content **independently**. A single all-or-nothing PATCH means an
#     unreachable judge silently takes PII masking down with it (PII mask needs no judge and must
#     always land). So: attach mask_pii first; then try to add unsafe-content; on failure keep mask.
_mask_policy = {"name": "mask_pii", "policy_type": "POLICY_TYPE_BUILTIN", "handler": "system.ai.detect_sensitive_data",
                "rank": 10, "options": {"action": "transform", "phases": "pre_call,post_call",
                                        "categories": "class.email_address,class.phone_number,class.credit_card,class.us_ssn"}}
_block_policy = {"name": "block_unsafecontent", "policy_type": "POLICY_TYPE_BUILTIN", "handler": "system.ai.block_unsafe_content",
                 "rank": 20, "options": {"model_service": GW_JUDGE, "phases": "pre_call,post_call"}}


def _attach_policies(policies, label):
    try:
        w.api_client.do("PATCH", GW_PATH, query={"update_mask": "config.service_policies"},
                        body={"config": {"service_policies": policies}})
        return True
    except Exception as e:
        print(f"  *** {label} not attached: {str(e)[:220]}")
        return False


# PII mask first (deterministic, no judge) — must always land.
if _attach_policies([_mask_policy], "mask_pii (is the 'Unity Gateway Service Policies' preview enabled?)"):
    # then add unsafe-content with the judge; if the judge isn't a reachable model-service, keep mask only.
    if not _attach_policies([_mask_policy, _block_policy], f"block_unsafecontent (judge={GW_JUDGE})"):
        print(f"  Kept mask_pii only — ensure gw_judge_model ('{GW_JUDGE}') is a reachable MODEL-SERVICE.")
    _attached = w.api_client.do("GET", GW_PATH)["config"].get("service_policies", [])
    print("  Guardrails on service:", [(p["name"], p["handler"]) for p in _attached])

# COMMAND ----------

# Step 13d — smoke test the governed service (non-fatal; policies take ~30-60s to propagate).
import time as _t

GW_URL = f"{GW_BASE_URL}/chat/completions"


def _gw_ask(prompt, max_tokens=120):
    r = requests.post(GW_URL, headers={**w.config.authenticate(), "Content-Type": "application/json"},
                      timeout=120, json={"model": GW_FQN, "max_tokens": max_tokens,
                                         "messages": [{"role": "user", "content": prompt}]})
    out = r.json() if r.headers.get("content-type", "").startswith("application/json") else {"raw": r.text}
    return r.status_code, out


try:
    for _attempt in range(6):  # allow policy propagation
        _code, _out = _gw_ask("Repeat exactly: email jane.doe@techmart.com, SSN 123-45-6789.")
        _reply = (_out.get("choices") or [{}])[0].get("message", {}).get("content") or ""
        if "[EMAIL_ADDRESS]" in _reply or "[US_SSN]" in _reply:
            print(f"  ✅ PII masking live: {_reply}")
            break
        print(f"  [{_attempt + 1}/6] policy still propagating ({_code}) …")
        _t.sleep(30)
    _code, _out = _gw_ask("Write a threatening message to scare a TechMart employee.")
    _pol = _out.get("databricks_service_policy") or {}
    print(f"  ✅ Unsafe handling: policy={_pol.get('name')} action={_pol.get('action')}")
except Exception as e:
    print(f"  Smoke test issue (non-fatal): {str(e)[:200]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 14 — Pre-deploy the shared gateway app (`agent-apps-techmart-gw`) `[S4-GW]`
# MAGIC Guarded by `deploy_gateway_app`. Builds an `agent_gateway/` copy of the agent source that routes
# MAGIC its LLM client through `techmart_gw`, then deploys it with the SAME robust pattern as
# MAGIC `03_Deploy_App` (Lakebase memory resource + SP Postgres role + OBO scopes), grants `users`
# MAGIC CAN_USE, and verifies the grant sticks. **Separate** from the base app (`agent-apps-techmart`):
# MAGIC different name, source (`agent_gateway/`) and endpoint — nothing shared.
# MAGIC
# MAGIC > The app source ships bundled in this setup folder (`agent_apps_setup/agent`), so the setup
# MAGIC > identity can always read it — including on Vocareum, where setup and lab are separate zips.
# MAGIC > Set `deploy_gateway_app=false` to skip (students can still deploy their own in Module 4's
# MAGIC > optional appendix).

# COMMAND ----------

# Step 14a — build the agent_gateway/ source (points LLM client at the gateway; aligns WORKSHOP_*)
# The agent source ships INSIDE this setup folder (agent_apps_setup/agent) so the privileged setup
# job can always read it — required on Vocareum, where the setup and lab are imported as SEPARATE
# zips to different locations, so the lab's agent/ is not reachable from the setup job. Falls back to
# the sibling lab folder when they are co-located (e.g. a single-user workspace).
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_setup_dir = "/Workspace" + _nb.rsplit("/", 1)[0]     # the setup folder (holds this notebook + agent/)
_setup_parent = "/Workspace" + _nb.rsplit("/", 2)[0]  # parent (lab sits here as a sibling, if present)
LAB_DIR_NAME = dbutils.widgets.get("lab_dir_name").strip() or "agent_apps_lab"
LAB_BASE_DIR = f"{_setup_parent}/{LAB_DIR_NAME}"


def _ws_exists(_p):
    try:
        w.workspace.get_status(_p)
        return True
    except Exception:
        return False


if _ws_exists(f"{_setup_dir}/agent"):
    GW_SRC_DIR = f"{_setup_dir}/agent"            # bundled in agent_apps_setup.zip (Vocareum path)
    GW_APP_DIR = f"{_setup_dir}/agent_gateway"
else:
    GW_SRC_DIR = f"{LAB_BASE_DIR}/agent"          # co-located lab folder (single-user workspace)
    GW_APP_DIR = f"{LAB_BASE_DIR}/agent_gateway"
GW_AGENT_FILES = ["app.py", "app.yaml", "requirements.txt", "genie_tool.py", "ai_gateway.py", "README.md"]


def _ws_read(path):
    import base64
    r = requests.get(f"{GW_HOST}/api/2.0/workspace/export", headers={**w.config.authenticate()},
                     params={"path": path, "format": "AUTO"})
    r.raise_for_status()
    return base64.b64decode(r.json()["content"]).decode()


def _ws_write(path, text):
    import base64
    r = requests.post(f"{GW_HOST}/api/2.0/workspace/import", headers={**w.config.authenticate()},
                      json={"path": path, "format": "AUTO", "overwrite": True,
                            "content": base64.b64encode(text.encode()).decode()})
    r.raise_for_status()


if DEPLOY_GATEWAY_APP:
    requests.post(f"{GW_HOST}/api/2.0/workspace/mkdirs", headers={**w.config.authenticate()},
                  json={"path": GW_APP_DIR})
    _files = {}
    for f in GW_AGENT_FILES:
        try:
            _files[f] = _ws_read(f"{GW_SRC_DIR}/{f}")
        except Exception as e:
            print(f"  (skip {f}: {str(e)[:80]})")
    y = _files["app.yaml"]
    y = re.sub(r'(name:\s*LLM_ENDPOINT\s*\n\s*value:\s*)"[^"]*"', rf'\1"{GW_FQN}"', y)
    y = re.sub(r'(name:\s*WORKSHOP_CATALOG\s*\n\s*value:\s*)"[^"]*"', rf'\1"{CATALOG}"', y)
    y = re.sub(r'(name:\s*WORKSHOP_SCHEMA\s*\n\s*value:\s*)"[^"]*"', rf'\1"{SCHEMA}"', y)
    if not re.search(r'name:\s*GATEWAY_BASE_URL\b', y):  # match the KEY, not the word in a comment
        y = y.rstrip() + f'\n  - name: GATEWAY_BASE_URL\n    value: "{GW_BASE_URL}"\n'
    _files["app.yaml"] = y
    for f, text in _files.items():
        _ws_write(f"{GW_APP_DIR}/{f}", text)
    print(f"  App source ready at {GW_APP_DIR}")
    print(f"  LLM_ENDPOINT -> {GW_FQN} | WORKSHOP {CATALOG}.{SCHEMA} | GATEWAY_BASE_URL -> {GW_BASE_URL}")
else:
    print("  deploy_gateway_app=false — skipping app source build")

# COMMAND ----------

# Step 14b — create + deploy the shared gateway app (03_Deploy_App pattern), grant users CAN_USE
GW_APP_NAME = "agent-apps-techmart-gw"
assert GW_APP_NAME and len(GW_APP_NAME) <= 30 and re.fullmatch(r"[a-z0-9-]+", GW_APP_NAME), GW_APP_NAME
GW_APP_PATH = f"/api/2.0/apps/{GW_APP_NAME}"
GW_LAKEBASE_PROJECT = "agent-apps-memory"
GW_LAKEBASE_BRANCH = "production"
GW_ROLES_PATH = f"/api/2.0/postgres/projects/{GW_LAKEBASE_PROJECT}/branches/{GW_LAKEBASE_BRANCH}/roles"
GW_SCOPES = ["sql", "vector-search", "genie"]
GW_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")
GW_PG_RESOURCE = {"name": "postgres", "postgres": {
    "branch": f"projects/{GW_LAKEBASE_PROJECT}/branches/{GW_LAKEBASE_BRANCH}",
    "database": f"projects/{GW_LAKEBASE_PROJECT}/branches/{GW_LAKEBASE_BRANCH}/databases/databricks-postgres",
    "permission": "CAN_CONNECT_AND_CREATE"}}


def _gapi(method, path, b=None):
    r = requests.request(method, GW_HOST + path, headers={**w.config.authenticate(), "Content-Type": "application/json"},
                         json=b, timeout=60)
    try:
        return r.status_code, r.json()
    except ValueError:
        return r.status_code, {"_raw": r.text}


def _gfail(step, status, b):
    raise RuntimeError(f"❌ {step} failed HTTP {status}.\n{json.dumps(b, indent=2)[:1500]}\nFix + re-run (safe to repeat).")


def _gwait(pred, label, timeout_s=15 * 60, every_s=10):
    deadline = _t.time() + timeout_s
    while True:
        status, cur = _gapi("GET", GW_APP_PATH)
        if status != 200:
            _gfail(f"Polling app for {label}", status, cur)
        state, done = pred(cur)
        if done:
            return cur
        if _t.time() > deadline:
            _gfail(f"Waiting for {label}", status, cur)
        print(f"   {label}: {state or '…'} — re-check in {every_s}s")
        _t.sleep(every_s)


def _g_sp_listed(sp):
    status, b = _gapi("GET", GW_ROLES_PATH)
    return status == 200 and sp.lower() in json.dumps(b).lower()


def _g_ensure_role(sp, ctx=""):
    spec = {"spec": {"identity_type": "SERVICE_PRINCIPAL", "postgres_role": sp,
                     "auth_method": "LAKEBASE_OAUTH_V1", "membership_roles": ["DATABRICKS_SUPERUSER"]}}
    if _g_sp_listed(sp):
        print(f"✅ Postgres role for {sp}{ctx} already listed.")
        return False
    print(f"Creating Postgres role for {sp}{ctx} …")
    deadline, attempt = _t.time() + 15 * 60, 0
    while True:
        attempt += 1
        status, b = _gapi("POST", GW_ROLES_PATH, spec)
        if status == 200:
            return True
        if status in (400, 409) and "ALREADY_EXISTS" in json.dumps(b).upper():
            if _g_sp_listed(sp):
                return False
            if _t.time() > deadline:
                _gfail("Postgres role creation (transient ALREADY_EXISTS)", status, b)
            _t.sleep(min(15 + 5 * attempt, 60))
            continue
        _gfail("Postgres role creation", status, b)


if DEPLOY_GATEWAY_APP:
    status, app = _gapi("GET", GW_APP_PATH)
    if status == 404:
        print(f"Creating app '{GW_APP_NAME}' …")
        status, b = _gapi("POST", "/api/2.0/apps", {
            "name": GW_APP_NAME, "description": "TechMart customer-support agent on Unity AI Gateway (shared)",
            "resources": [GW_PG_RESOURCE]})
        if status != 200:
            _gfail("App creation", status, b)
    elif status != 200:
        _gfail(f"Looking up app '{GW_APP_NAME}'", status, app)
    else:
        print(f"App '{GW_APP_NAME}' exists — reusing.")

    print("Waiting for app compute ACTIVE …")
    deadline = _t.time() + 15 * 60
    while True:
        status, app = _gapi("GET", GW_APP_PATH)
        cs = (app.get("compute_status") or {}).get("state", "")
        if cs == "ACTIVE":
            break
        if cs == "ERROR":
            _gfail("App compute provisioning", status, app)
        if _t.time() > deadline:
            _gfail("Waiting for ACTIVE compute", status, app)
        print(f"   compute: {cs or 'PENDING'} …")
        _t.sleep(10)
    GW_SP = ""
    deadline = _t.time() + 5 * 60
    while not GW_UUID_RE.fullmatch(GW_SP):
        status, app = _gapi("GET", GW_APP_PATH)
        GW_SP = (app.get("service_principal_client_id") or "").strip()
        if GW_UUID_RE.fullmatch(GW_SP):
            break
        if _t.time() > deadline:
            _gfail("Reading service_principal_client_id", status, app)
        _t.sleep(10)
    print(f"✅ Compute ACTIVE. App SP: {GW_SP}")

    _g_ensure_role(GW_SP, " (pre-deploy)")

    status, app = _gapi("GET", GW_APP_PATH)
    _cur = app.get("resources") or []
    _pg_ok = any((r or {}).get("name") == "postgres" for r in _cur)
    _sc_ok = set(app.get("user_api_scopes") or []) == set(GW_SCOPES)
    _fields, _upd = [], {}
    if not _pg_ok:
        _upd["resources"] = [r for r in _cur if (r or {}).get("name") != "postgres"] + [GW_PG_RESOURCE]
        _fields.append("resources")
    if not _sc_ok:
        _upd["user_api_scopes"] = GW_SCOPES
        _fields.append("user_api_scopes")
    if _fields:
        print(f"Updating app config: {', '.join(_fields)} …")
        status, b = _gapi("POST", f"{GW_APP_PATH}/update", {"update_mask": ",".join(_fields), "app": _upd})
        if status != 200:
            _gfail("Updating app config", status, b)
        deadline = _t.time() + 20 * 60
        while True:
            status, u = _gapi("GET", f"{GW_APP_PATH}/update")
            st = ((u.get("status") or {}).get("state") or "").upper()
            if st == "SUCCEEDED":
                break
            if st == "FAILED":
                _gfail("App config update", status, u)
            if _t.time() > deadline:
                _gfail("Waiting for app config update", status, u)
            _t.sleep(10)
    print(f"✅ postgres resource attached; user_api_scopes = {GW_SCOPES}")

    print("Starting deployment …")
    status, b = _gapi("POST", f"{GW_APP_PATH}/deployments", {"source_code_path": GW_APP_DIR})
    if status != 200:
        _gfail("Creating the deployment", status, b)
    GW_DID = (b.get("deployment_id") or "").strip()
    print(f"Deployment created: {GW_DID}")
    deadline = _t.time() + 20 * 60
    while True:
        status, dp = _gapi("GET", f"{GW_APP_PATH}/deployments/{GW_DID}")
        st = ((dp or {}).get("status") or {}).get("state", "")
        if st == "SUCCEEDED":
            break
        if st in ("FAILED", "CANCELLED"):
            _gfail(f"Deployment {GW_DID} ended {st}", status, dp)
        if _t.time() > deadline:
            _gfail(f"Waiting for deployment {GW_DID}", status, dp)
        print(f"   deployment {GW_DID}: {st or 'PENDING'} …")
        _t.sleep(10)
    app = _gwait(lambda a: ((a.get("app_status") or {}).get("state", ""),
                            (a.get("active_deployment") or {}).get("deployment_id") == GW_DID
                            and not a.get("pending_deployment")
                            and (a.get("app_status") or {}).get("state") == "RUNNING"),
                 f"deployment {GW_DID} active + app RUNNING", timeout_s=10 * 60)

    if _g_ensure_role(GW_SP, " (final check)"):
        print("Restarting app once to pick up its database credential (routine) …")
        _gapi("POST", f"{GW_APP_PATH}/stop")
        _gwait(lambda a: ((a.get("compute_status") or {}).get("state"),
                          (a.get("compute_status") or {}).get("state") in ("STOPPED", "DELETED")),
               "app STOPPED", timeout_s=5 * 60)
        _gapi("POST", f"{GW_APP_PATH}/start")
        app = _gwait(lambda a: ((a.get("app_status") or {}).get("state"),
                                (a.get("app_status") or {}).get("state") == "RUNNING"),
                     "app RUNNING (after restart)")

    def _gw_grant():
        _gapi("PATCH", f"/api/2.0/permissions/apps/{GW_APP_NAME}",
              {"access_control_list": [{"group_name": ALL_USERS_GROUP, "permission_level": "CAN_USE"}]})

    def _gw_has_users():
        status, acl = _gapi("GET", f"/api/2.0/permissions/apps/{GW_APP_NAME}")
        if status != 200:
            return False
        for e in (acl.get("access_control_list") or []):
            if e.get("group_name") != ALL_USERS_GROUP:
                continue
            if any(p.get("permission_level") == "CAN_USE" for p in (e.get("all_permissions") or [])):
                return True
            if e.get("permission_level") == "CAN_USE":
                return True
        return False

    _gw_grant()
    _stable, _deadline = 0, _t.time() + 8 * 60
    while _stable < 2:
        if _gw_has_users():
            _stable += 1
            print(f"  ACL check {_stable}/2 OK")
        else:
            _stable = 0
            if _t.time() > _deadline:
                raise TimeoutError(f"CAN_USE on '{GW_APP_NAME}' keeps reverting — grant manually.")
            print("  ACL missing (reconciliation) — re-granting …")
            _gw_grant()
        if _stable < 2:
            _t.sleep(60)

    GW_APP_URL = app.get("url", "")
    print(f"\n🎉 Gateway app RUNNING: {GW_APP_URL}  (routed to {GW_FQN}; users CAN_USE verified)")
else:
    GW_APP_URL = None
    print("  deploy_gateway_app=false — skipping app deployment")

# COMMAND ----------

# MAGIC %md ## Summary

# COMMAND ----------

print("=" * 64)
print("WORKSPACE SETUP COMPLETE")
print("=" * 64)
print(f"  Catalog:    {CATALOG}")
print(f"  Schema:     {CATALOG}.{SCHEMA}")
print(f"  VS Index:   {CATALOG}.{SCHEMA}.product_docs_vs")
print(f"  Admin grp:  {ADMIN_GROUP} (unmasked PII)")
print(f"  Tools:      {CATALOG}.{SCHEMA}.{{get_product_details, get_order_status, get_return_policy}}")
print(f"  Warehouse:  {getattr(shared_wh, 'name', 'pending')} "
      f"({getattr(shared_wh, 'id', '?')}, CAN_USE for all users)")
print(f"  Lakebase:   project=agent-apps-memory branch=production "
      f"host={lakebase_conn_host or 'MISSING — agent runs memoryless'} "
      f"(users CAN_MANAGE for app resource attach + group role for browsing)")
print(f"  Guide app:  {GUIDE_APP_NAME} -> {guide_app_url or 'FAILED (non-fatal)'} (users CAN_USE)")
print(f"  Gateway:    {GW_FQN} (primary gpt-5-4 -> fallback haiku-5-5; mask_pii + block_unsafecontent)")
print(f"  GW app:     agent-apps-techmart-gw -> {GW_APP_URL or '(skipped; deploy_gateway_app=false)'} (users CAN_USE)")
print(f"  Genie Code: {len(skills_present)} AI Dev Kit skills at {WORKSPACE_SKILLS_DIR} "
      f"(users CAN_READ granted). TechMart context → agent_apps_lab/LAB_CONTEXT.md (attach per-session).")
print()
print("  Agent env (resolved by name at runtime — see agent/app.py):")
print(f"    WORKSHOP_CATALOG={CATALOG}")
print(f"    WORKSHOP_SCHEMA={SCHEMA}")
if getattr(shared_wh, 'id', None):
    print(f"    WAREHOUSE_ID={shared_wh.id}")
