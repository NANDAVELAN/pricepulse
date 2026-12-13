from dataclasses import dataclass

STORES_SEED = [
    {"id": "S001", "name": "Anna Nagar", "city": "Chennai", "m": 3.2, "f": 1.0, "avg": 486, "inv": 482, "cashier": "Priya"},
    {"id": "S002", "name": "Velachery", "city": "Chennai", "m": 2.6, "f": 0.85, "avg": 452, "inv": 311, "cashier": "Arun"},
    {"id": "S003", "name": "RS Puram", "city": "Coimbatore", "m": 2.0, "f": 0.7, "avg": 418, "inv": 207, "cashier": "Kavya"},
    {"id": "S004", "name": "Indiranagar", "city": "Bengaluru", "m": 3.8, "f": 1.2, "avg": 534, "inv": 655, "cashier": "Rahul"},
]


@dataclass(frozen=True)
class ProductSeed:
    id: str
    name: str
    sku: str
    category: str
    supplier: str
    price: float
    cost: float
    stock: int
    reorder: int
    competitor: float
    base: int


PRODUCTS_SEED: list[ProductSeed] = [
    ProductSeed("p1", "Bananas (Robusta) 1 kg", "PRD-0101", "Produce", "Green Valley Farms", 58, 38, 140, 40, 62, 46),
    ProductSeed("p2", "Tomatoes 1 kg", "PRD-0102", "Produce", "Green Valley Farms", 34, 21, 22, 35, 32, 38),
    ProductSeed("p3", "Onions 1 kg", "PRD-0103", "Produce", "Green Valley Farms", 42, 28, 210, 60, 45, 52),
    ProductSeed("p4", "Toned Milk 500 ml", "DRY-0201", "Dairy", "Southern Dairy Co-op", 27, 23, 96, 60, 27, 88),
    ProductSeed("p5", "Curd 400 g", "DRY-0202", "Dairy", "Southern Dairy Co-op", 45, 33, 12, 25, 48, 31),
    ProductSeed("p6", "Paneer 200 g", "DRY-0203", "Dairy", "Southern Dairy Co-op", 95, 72, 34, 15, 99, 14),
    ProductSeed("p7", "Whole Wheat Bread 400 g", "BAK-0301", "Bakery", "Hearth Bakers", 50, 34, 18, 20, 52, 27),
    ProductSeed("p8", "Basmati Rice 5 kg", "STP-0401", "Staples", "Kaveri Traders", 645, 520, 41, 15, 669, 9),
    ProductSeed("p9", "Toor Dal 1 kg", "STP-0402", "Staples", "Kaveri Traders", 168, 138, 63, 25, 172, 17),
    ProductSeed("p10", "Sunflower Oil 1 L", "STP-0403", "Staples", "Kaveri Traders", 152, 126, 8, 20, 149, 12),
    ProductSeed("p11", "Whole Wheat Atta 5 kg", "STP-0404", "Staples", "Kaveri Traders", 285, 236, 52, 20, 279, 11),
    ProductSeed("p12", "Filter Coffee 200 g", "BEV-0501", "Beverages", "Nilgiri Estates", 210, 150, 37, 12, 225, 8),
    ProductSeed("p13", "Masala Tea 250 g", "BEV-0502", "Beverages", "Nilgiri Estates", 145, 98, 0, 15, 150, 0),
    ProductSeed("p14", "Potato Chips 90 g", "SNK-0601", "Snacks", "Crunch Foods", 30, 19, 120, 40, 30, 41),
    ProductSeed("p15", "Glucose Biscuits 250 g", "SNK-0602", "Snacks", "Crunch Foods", 25, 18, 160, 50, 25, 36),
    ProductSeed("p16", "Dishwash Liquid 500 ml", "HSH-0701", "Household", "CleanHome Supplies", 109, 78, 29, 15, 115, 7),
    ProductSeed("p17", "Laundry Detergent 1 kg", "HSH-0702", "Household", "CleanHome Supplies", 135, 101, 14, 18, 129, 6),
    ProductSeed("p18", "Bath Soap, pack of 4", "PRC-0801", "Personal care", "CleanHome Supplies", 160, 118, 44, 20, 168, 10),
]

CATEGORY_COLORS = {
    "Produce": "#2e9e5b",
    "Staples": "#d9a400",
    "Dairy": "#3b7dd8",
    "Bakery": "#e0603e",
    "Beverages": "#8a5a3c",
    "Snacks": "#c2417a",
    "Household": "#64748b",
    "Personal care": "#20a39e",
}

HOURLY_WEIGHTS = [2, 4, 6, 7, 7, 8, 9, 7, 6, 7, 9, 11, 12, 10, 6]  # 8..22
SOFAR_WEIGHT = sum(HOURLY_WEIGHTS[:10])
DAY_WEIGHT = sum(HOURLY_WEIGHTS)

# Sun=0..Sat=6 in JS getDay(); Python weekday(): Mon=0..Sun=6
WEEKDAY_FACTORS_JS = [1.25, 0.9, 0.92, 0.95, 1.0, 1.1, 1.3]
SEASONALITY_MONTH = [0.94, 0.92, 0.97, 1.0, 1.02, 0.96, 0.95, 0.98, 1.03, 1.22, 1.12, 1.1]
