"""Static facts about the source tables."""

PRIMARY_KEYS = {"orders": "order_id", "customers": "customer_id"}
STATUSES = ("new", "paid", "shipped", "delivered", "cancelled")
COUNTRIES = ("US", "GB", "DE", "FR", "PK", "CA", "AU", "NL")
TIERS = ("free", "plus", "pro")
