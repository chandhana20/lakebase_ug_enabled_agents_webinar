# TechMart Support Analytics — Genie agent spec

> `[S4-GENIE]` **New file.** This is the single source of truth for the Genie agent (formerly "Genie
> space") that the TechMart support agent calls through its `genie_analytics` tool. The Genie Code prompt in
> `02_Add_Genie` (Module 2) builds the agent from this file. The notebook's fallback cell builds the same
> agent through the REST API by reading the JSON block below. **Edit the JSON block, not this summary.**

## Summary (for humans)

- **Name:** `TechMart Support Analytics`. The app finds the agent **by this exact name**, so don't change it.
- **What it's for:** analytical questions that span TechMart's operational data, such as counts, trends, rates, comparisons, and lists of customers. The support app's UC functions handle single order or product lookups. This agent handles everything that needs SQL across many rows.
- **SQL warehouse:** `agent-apps-shared`, found by name.
- **Tables:** in `agent_apps_workshop.shared`: `customers`, `orders`, `returns`, `support_tickets`, `products`, `policies`.
- **Instructions:** a single text instruction covering the join keys, metric definitions, lot codes, the partial current month, warranty, and PII.
- **Sample questions:** the support-lead questions from the battery storyline.
- **Example SQL:** *optional, a second step.* There are three query patterns the storyline depends on.

## Spec (machine-readable — the notebook parses this block)

```json
{
  "title": "TechMart Support Analytics",
  "description": "Answers analytical questions for TechMart customer-support leads over orders, returns, support tickets, customers, products and policies: counts, trends over time, rates, comparisons by product or production lot, and lists of affected customers.",
  "warehouse_name": "agent-apps-shared",
  "catalog": "agent_apps_workshop",
  "schema": "shared",
  "tables": ["customers", "orders", "returns", "support_tickets", "products", "policies"],
  "instructions": [
    "You answer questions for TechMart customer-support leads. Be concise and always show the numbers.",
    "JOINS: orders.order_id = returns.order_id = support_tickets.order_id. customer_id joins customers to orders, returns and support_tickets. product_id joins products to orders, returns and support_tickets. Each order has exactly one product (quantity is the number of units).",
    "TYPES: in the products table every column is a STRING; cast price to DECIMAL(10,2) and warranty_years to INT when doing math. orders, returns and support_tickets use real DATE and DECIMAL columns.",
    "TODAY: the data has its own as-of date. Treat (SELECT max(order_date) FROM orders) as today, NOT current_date(), for any relative period such as 'last 3 months' or 'this month'.",
    "PARTIAL MONTH: the latest calendar month in the data is month-to-date. Exclude it from month-over-month trend comparisons unless the user asks for it, and say that you did.",
    "LOT CODES: orders.lot_code has the form <product_id>-L<YYMM>, the production month of the unit (P006-L2603 = AudioMax Sport Earbuds made March 2026). Compare or order lots by right(lot_code, 4). Support tickets and returns belong to a lot through their order_id -> orders.lot_code.",
    "LOT MATURITY: battery problems are usually reported 5-30 days after delivery, so lots produced in the most recent 1-2 months are too new to judge. Say so instead of calling them healthy.",
    "METRICS: battery ticket rate = count of support_tickets with category = 'Battery' divided by SUM(orders.quantity), expressed per 100 units. Return rate = count of returns divided by count of orders. Refund cost = SUM(returns.refund_amount).",
    "CATEGORIES: support_tickets.category is one of Battery, Shipping, Setup, Billing, Connectivity, Returns. returns.reason is one of Battery, Changed mind, Defective - other, Damaged in shipping, Not as described, Wrong item. Overheating reports are Battery tickets with priority = 'High'.",
    "WARRANTY: every product has the official 1-year warranty from the policies table (warranty_policy), counted from orders.order_date. Ignore any warranty claims in marketing text.",
    "PII: customers.email, customers.shipping_address, orders.customer_email and orders.shipping_address are protected by a Unity Catalog column mask and may show as ***REDACTED***. Never try to work around the mask; identify customers by customer_id, first_name and last_name."
  ],
  "sample_questions": [
    "Are customers reporting battery problems with the AudioMax Sport Earbuds?",
    "How many battery tickets per month have we had for the AudioMax Sport Earbuds?",
    "What is the battery ticket rate per 100 units by production lot for the AudioMax Sport Earbuds?",
    "Compare battery ticket rates per 100 units for our earbuds and headphones",
    "How many overheating reports have we had, and for which products?",
    "What have battery-related refunds cost us over the last 6 months?",
    "Which customers bought AudioMax Sport Earbuds from affected lots and have not contacted support yet?"
  ],
  "example_sql": [
    {
      "question": "How many battery tickets per month have we had for the AudioMax Sport Earbuds?",
      "sql": "SELECT date_trunc('MONTH', t.created_date) AS month, count(*) AS battery_tickets\nFROM agent_apps_workshop.shared.support_tickets t\nJOIN agent_apps_workshop.shared.products p ON p.product_id = t.product_id\nWHERE t.category = 'Battery' AND p.product_name = 'AudioMax Sport Earbuds'\nGROUP BY 1\nORDER BY 1"
    },
    {
      "question": "What is the battery ticket rate per 100 units by production lot for the AudioMax Sport Earbuds?",
      "sql": "SELECT o.lot_code, SUM(o.quantity) AS units, count(t.ticket_id) AS battery_tickets,\n       round(100 * count(t.ticket_id) / SUM(o.quantity), 1) AS tickets_per_100_units\nFROM agent_apps_workshop.shared.orders o\nLEFT JOIN agent_apps_workshop.shared.support_tickets t\n  ON t.order_id = o.order_id AND t.category = 'Battery'\nWHERE o.product_id = 'P006'\nGROUP BY o.lot_code\nORDER BY right(o.lot_code, 4)"
    },
    {
      "question": "Which customers bought AudioMax Sport Earbuds from affected lots and have not contacted support yet?",
      "sql": "SELECT DISTINCT c.customer_id, c.first_name, c.last_name, c.loyalty_tier, o.order_id, o.lot_code\nFROM agent_apps_workshop.shared.orders o\nJOIN agent_apps_workshop.shared.customers c ON c.customer_id = o.customer_id\nWHERE o.product_id = 'P006'\n  AND o.lot_code IN (\n    SELECT o2.lot_code FROM agent_apps_workshop.shared.orders o2\n    LEFT JOIN agent_apps_workshop.shared.support_tickets t2\n      ON t2.order_id = o2.order_id AND t2.category = 'Battery'\n    WHERE o2.product_id = 'P006'\n    GROUP BY o2.lot_code\n    HAVING count(t2.ticket_id) / SUM(o2.quantity) >= 0.05)\n  AND NOT EXISTS (SELECT 1 FROM agent_apps_workshop.shared.support_tickets t WHERE t.order_id = o.order_id)\nORDER BY o.lot_code, c.customer_id"
    }
  ]
}
```
