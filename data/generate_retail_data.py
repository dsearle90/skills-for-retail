#!/usr/bin/env python3
"""Generate realistic synthetic Australian retail dataset for BigQuery (Skills for Retail).

Tables produced (gzipped CSV in OUT_DIR):
  1. articles.csv.gz                      (6,050 rows: 6,000 ACTIVE + 50 CANDIDATE_NPD)
  2. stores.csv.gz                        (100 rows: Australian stores across 8 states/territories)
  3. store_stock_ranging_current.csv.gz   (600,000 rows: 100 stores x 6,000 ACTIVE SKUs, capacity-valid)
  4. sales.csv.gz                         (~1,250,000 item-level rows across 18 months with causal promo/price lift)
  5. commercial_plan.csv.gz               (504,000 rows: 28-day future price & promo plan x 6,000 SKUs x 3 clusters)
"""

import bisect
import csv
import datetime
import gzip
import math
import os
import random

SEED = 42
random.seed(SEED)

OUT_DIR = os.environ.get("OUT_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "bq_data"))
os.makedirs(OUT_DIR, exist_ok=True)

SNAPSHOT_DATE = datetime.date(2026, 11, 22)
START_DATE = SNAPSHOT_DATE - datetime.timedelta(days=547)  # 548 days (~18 months)
PLAN_HORIZON_DAYS = 28

# ---------------------------------------------------------------------------
# 1. STORES (100 Australian stores)
# ---------------------------------------------------------------------------
AU_LOCATIONS = [
    ("NSW", 2000, [
        ("Sydney CBD", "Metro", 2000), ("Parramatta", "Metro", 2150), ("Bondi Junction", "Metro", 2022),
        ("Chatswood", "Metro", 2067), ("Penrith", "Suburban", 2750), ("Liverpool", "Suburban", 2170),
        ("Blacktown", "Suburban", 2148), ("Hornsby", "Suburban", 2077), ("Miranda", "Suburban", 2228),
        ("Castle Hill", "Suburban", 2154), ("Macquarie Park", "Metro", 2113), ("Burwood", "Metro", 2134),
        ("Hurstville", "Suburban", 2220), ("Bankstown", "Suburban", 2200), ("Campbelltown", "Suburban", 2560),
        ("Newcastle", "Regional", 2300), ("Wollongong", "Regional", 2500), ("Central Coast Gosford", "Regional", 2250),
        ("Wagga Wagga", "Regional", 2650), ("Albury", "Regional", 2640), ("Tamworth", "Regional", 2340),
        ("Coffs Harbour", "Regional", 2450), ("Port Macquarie", "Regional", 2444), ("Dubbo", "Regional", 2830),
        ("Orange", "Regional", 2800), ("Bathurst", "Regional", 2795), ("Byron Bay", "Regional", 2481),
        ("Manly", "Metro", 2095), ("Neutral Bay", "Metro", 2089), ("Randwick", "Metro", 2031),
    ]),
    ("VIC", 3000, [
        ("Melbourne CBD", "Metro", 3000), ("South Yarra", "Metro", 3141), ("Chadstone", "Suburban", 3148),
        ("Doncaster", "Suburban", 3108), ("Box Hill", "Suburban", 3128), ("Footscray", "Metro", 3011),
        ("St Kilda", "Metro", 3182), ("Richmond", "Metro", 3121), ("Carlton", "Metro", 3053),
        ("Brunswick", "Metro", 3056), ("Ringwood", "Suburban", 3134), ("Frankston", "Suburban", 3199),
        ("Dandenong", "Suburban", 3175), ("Werribee", "Suburban", 3030), ("Craigieburn", "Suburban", 3064),
        ("Preston", "Suburban", 3072), ("Glen Waverley", "Suburban", 3150), ("Brighton", "Metro", 3186),
        ("Geelong", "Regional", 3220), ("Ballarat", "Regional", 3350), ("Bendigo", "Regional", 3550),
        ("Shepparton", "Regional", 3630), ("Mildura", "Regional", 3500), ("Warrnambool", "Regional", 3280),
        ("Traralgon", "Regional", 3844), ("Mornington", "Regional", 3931),
    ]),
    ("QLD", 4000, [
        ("Brisbane CBD", "Metro", 4000), ("Chermside", "Suburban", 4032), ("Indooroopilly", "Suburban", 4068),
        ("Carindale", "Suburban", 4152), ("South Bank", "Metro", 4101), ("Newstead", "Metro", 4006),
        ("Mount Gravatt", "Suburban", 4122), ("Loganholme", "Suburban", 4129), ("Ipswich", "Suburban", 4305),
        ("North Lakes", "Suburban", 4509), ("Surfers Paradise", "Metro", 4217), ("Robina", "Suburban", 4226),
        ("Southport", "Suburban", 4215), ("Maroochydore", "Regional", 4558), ("Noosa Heads", "Regional", 4567),
        ("Toowoomba", "Regional", 4350), ("Townsville", "Regional", 4810), ("Cairns", "Regional", 4870),
        ("Mackay", "Regional", 4740), ("Rockhampton", "Regional", 4700),
    ]),
    ("WA", 6000, [
        ("Perth CBD", "Metro", 6000), ("Subiaco", "Metro", 6008), ("Joondalup", "Suburban", 6027),
        ("Fremantle", "Metro", 6160), ("Carousel Cannington", "Suburban", 6107), ("Karrinyup", "Suburban", 6018),
        ("Midland", "Suburban", 6056), ("Mandurah", "Regional", 6210), ("Bunbury", "Regional", 6230),
        ("Albany", "Regional", 6330),
    ]),
    ("SA", 5000, [
        ("Adelaide CBD", "Metro", 5000), ("Norwood", "Metro", 5067), ("Marion", "Suburban", 5043),
        ("Tea Tree Plaza", "Suburban", 5092), ("Glenelg", "Metro", 5045), ("Mount Barker", "Regional", 5251),
        ("Mount Gambier", "Regional", 5290),
    ]),
    ("TAS", 7000, [
        ("Hobart CBD", "Metro", 7000), ("Launceston", "Regional", 7250), ("Devonport", "Regional", 7310),
    ]),
    ("ACT", 2600, [
        ("Canberra Civic", "Metro", 2601), ("Belconnen", "Suburban", 2617),
    ]),
    ("NT", 800, [
        ("Darwin CBD", "Metro", 800), ("Alice Springs", "Regional", 870),
    ]),
]

STREET_NAMES = [
    "George St", "Collins St", "Queen St", "King St", "Elizabeth St", "High St",
    "Victoria Ave", "Pacific Hwy", "Princes Hwy", "Station Rd", "Main Rd", "Church St",
    "Flinders St", "Bourke St", "Pitt St", "Albert St", "Hay St", "Rundle Mall"
]

AREA_CODES = {"NSW": "02", "ACT": "02", "VIC": "03", "TAS": "03", "QLD": "07", "WA": "08", "SA": "08", "NT": "08"}

stores = []
store_idx = 1
for state, _, suburbs in AU_LOCATIONS:
    for suburb, cluster, postcode in suburbs:
        store_id = f"STR{store_idx:03d}"
        if cluster == "Metro" and store_idx % 3 == 0:
            store_type = "Metro Express"
            store_category = "Small Format"
            size_sqm = random.randint(550, 1100)
            facings_cap = random.randint(3600, 5200)
            weight = 0.75
        elif cluster == "Suburban" and store_idx % 4 == 0:
            store_type = "Hypermarket"
            store_category = "Flagship Large"
            size_sqm = random.randint(3400, 4800)
            facings_cap = random.randint(10500, 13500)
            weight = 1.45
        else:
            store_type = "Supermarket"
            store_category = "Standard Full-Line"
            size_sqm = random.randint(1800, 3200)
            facings_cap = random.randint(6800, 9800)
            weight = 1.05 if cluster != "Regional" else 0.85

        street_num = random.randint(10, 480)
        street = random.choice(STREET_NAMES)
        address = f"{street_num} {street}, {suburb} {state} {postcode:04d}"
        contact = f"({AREA_CODES[state]}) 9{store_idx:03d} {random.randint(1000,9999)} | {store_id.lower()}@banksiaretailsim.com.au"

        # Track store-level demographic/format demand profile for realistic cluster heterogeneity
        stores.append({
            "store_id": store_id,
            "store_name": f"Banksia {suburb}",
            "store_type": store_type,
            "store_category": store_category,
            "store_country": "Australia",
            "store_state": state,
            "store_postcode": f"{postcode:04d}",
            "store_address": address,
            "store_contact": contact,
            "region_cluster": cluster,
            "store_size_sqm": size_sqm,
            "total_shelf_facings_capacity": facings_cap,
            "_sales_weight": weight,
        })
        store_idx += 1

assert len(stores) == 100, f"Expected 100 stores, got {len(stores)}"

with gzip.open(os.path.join(OUT_DIR, "stores.csv.gz"), "wt", newline="") as f:
    cols = [
        "store_id", "store_name", "store_type", "store_category",
        "store_country", "store_state", "store_postcode", "store_address",
        "store_contact", "region_cluster", "store_size_sqm", "total_shelf_facings_capacity"
    ]
    w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
    w.writeheader()
    w.writerows(stores)

print(f"Wrote {len(stores)} stores.")

# ---------------------------------------------------------------------------
# 2. ARTICLES (6,000 ACTIVE + 50 CANDIDATE_NPD = 6,050 rows)
# ---------------------------------------------------------------------------
CATEGORIES = [
    ("CAT01", "Beverages", True, (2.20, 18.00), (0.30, 0.44), (60, 180), [
        ("SUB0101", "Functional & Energy Drinks", ["Prebiotic Sodas", "Electrolyte Hydration", "Clean Energy"]),
        ("SUB0102", "Sparkling & Still Water", ["Flavoured Sparkling", "Natural Spring", "Mineral Water"]),
        ("SUB0103", "Soft Drinks & Mixers", ["Cola & Lemonade", "Craft Mixers", "Zero Sugar CSD"]),
        ("SUB0104", "Juices & Smoothies", ["Cold Pressed Juice", "Breakfast Juice", "Kombucha & Probiotic"]),
        ("SUB0105", "Coffee & Tea Ready-to-Drink", ["Iced Coffee", "Iced Matcha & Tea", "Cold Brew"]),
    ]),
    ("CAT02", "Snacks & Confectionery", False, (2.50, 14.50), (0.34, 0.48), (120, 300), [
        ("SUB0201", "Better-For-You Snacks", ["Protein Crisps", "Chickpea & Lentil Puffs", "Seaweed & Veggie Chips"]),
        ("SUB0202", "Potato & Corn Chips", ["Kettle Cooked", "Corn Tortilla", "Multipack Chips"]),
        ("SUB0203", "Nuts, Seeds & Trail Mix", ["Roasted Almonds & Cashews", "Functional Trail Mix", "Seed Crackers"]),
        ("SUB0204", "Chocolate & Confectionery", ["Artisan Dark Chocolate", "Milk Chocolate Blocks", "Low-Sugar Gummies"]),
        ("SUB0205", "Muesli & Protein Bars", ["High-Protein Bars", "Wholefood Nut Bars", "Kids Lunchbox Bars"]),
    ]),
    ("CAT03", "Dairy & Chilled", True, (2.80, 16.50), (0.24, 0.36), (14, 45), [
        ("SUB0301", "Milk & Plant Alternatives", ["Full Cream & Lite Milk", "Oat & Almond Milk", "Barista Plant Milk"]),
        ("SUB0302", "Yoghurt & Probiotics", ["Greek Style Yoghurt", "High-Protein Yoghurt", "Plant-Based Yoghurt"]),
        ("SUB0303", "Cheese & Deli Dairy", ["Block Cheddar", "Specialty Soft Cheese", "Shredded & Sliced"]),
        ("SUB0304", "Butter, Spreads & Cream", ["Cultured Butter", "Plant Spreads", "Cooking Cream"]),
        ("SUB0305", "Chilled Ready Meals & Dips", ["Hummus & Guacamole", "Fresh Pasta Sauces", "Protein Ready Meals"]),
    ]),
    ("CAT04", "Fresh Produce", True, (1.80, 12.00), (0.28, 0.42), (5, 14), [
        ("SUB0401", "Salad Kits & Leafy Greens", ["Asian & Caesar Kits", "Baby Spinach & Rocket", "Organic Microgreens"]),
        ("SUB0402", "Fresh Fruit", ["Berries & Cherries", "Apples & Pears", "Citrus & Tropical"]),
        ("SUB0403", "Fresh Vegetables", ["Tomatoes & Capsicums", "Root Vegetables", "Asian Greens"]),
        ("SUB0404", "Fresh Herbs & Aromatics", ["Potted Herbs", "Cut Culinary Herbs", "Garlic & Ginger"]),
        ("SUB0405", "Organic Produce", ["Organic Fruit Packs", "Organic Veg Boxes", "Organic Salad Mix"]),
    ]),
    ("CAT05", "Pantry & Cooking", False, (2.00, 22.00), (0.28, 0.42), (240, 540), [
        ("SUB0501", "Pasta, Rice & Grains", ["Artisan Dry Pasta", "Microwave Rice Pouches", "Ancient Grains & Quinoa"]),
        ("SUB0502", "Cooking Sauces & Oils", ["Extra Virgin Olive Oil", "Simmer & Curry Sauces", "Condiments & Dressings"]),
        ("SUB0503", "Breakfast Cereals & Spreads", ["Granola & Clusters", "Rolled Oats", "Nut Butters & Honey"]),
        ("SUB0504", "Canned & Jarred Goods", ["Legumes & Beans", "Tinned Seafood", "Tomatoes & Passata"]),
        ("SUB0505", "Baking & Hot Beverages", ["Specialty Coffee Beans", "Herbal & Black Tea", "Gluten-Free Flours"]),
    ]),
    ("CAT06", "Meat, Poultry & Seafood", True, (6.50, 32.00), (0.22, 0.34), (5, 12), [
        ("SUB0601", "Beef & Lamb", ["Grass-Fed Steaks", "Lean Mince", "Slow Cook Cuts"]),
        ("SUB0602", "Poultry", ["Free-Range Chicken Breast", "Marinated Thighs", "Turkey & Duck"]),
        ("SUB0603", "Fresh Seafood", ["Tasmanian Salmon", "Australian Prawns", "White Fish Fillets"]),
        ("SUB0604", "Deli & Smallgoods", ["Shaved Ham & Turkey", "Artisan Salami", "Free-Range Bacon"]),
        ("SUB0605", "Plant-Based Proteins", ["Plant Burgers & Sausages", "Organic Tofu & Tempeh", "Meat-Free Mince"]),
    ]),
    ("CAT07", "Bakery", False, (2.50, 11.50), (0.35, 0.50), (4, 14), [
        ("SUB0701", "Artisan Breads", ["Sourdough Loaves", "Seeded Multigrain", "Brioche & Rolls"]),
        ("SUB0702", "Wraps & Flatbreads", ["High-Protein Wraps", "Wholemeal Pita", "Gluten-Free Wraps"]),
        ("SUB0703", "Sweet Bakery", ["Croissants & Pastries", "Muffins & Banana Bread", "Artisan Cookies"]),
        ("SUB0704", "Breakfast Bakery", ["Crumpets & English Muffins", "Bagels", "Fruit Toast"]),
        ("SUB0705", "Crackers & Crispbreads", ["Seeded Lavosh", "Rice Cakes", "Water Crackers"]),
    ]),
    ("CAT08", "Frozen Foods", True, (4.00, 18.50), (0.28, 0.40), (180, 365), [
        ("SUB0801", "Frozen Meals", ["High-Protein Frozen Meals", "Plant-Based Bowls", "Family Pies"]),
        ("SUB0802", "Frozen Vegetables & Fruit", ["Frozen Berries", "Steam-Fresh Veg", "Sweet Potato Fries"]),
        ("SUB0803", "Ice Cream & Desserts", ["Artisan Gelato Tubs", "Low-Calorie Ice Cream", "Dairy-Free Sticks"]),
        ("SUB0804", "Frozen Pizza & Sides", ["Woodfired Pizza", "Dumplings & Gyoza", "Garlic Bread"]),
        ("SUB0805", "Frozen Seafood & Meat", ["Crumbed Fish", "Frozen Prawns", "Chicken Tenders"]),
    ]),
    ("CAT09", "Health & Beauty", False, (4.50, 34.00), (0.36, 0.52), (365, 730), [
        ("SUB0901", "Vitamins & Supplements", ["Magnesium & Sleep", "Collagen & Greens", "Probiotics & Immunity"]),
        ("SUB0902", "Skincare & Suncare", ["SPF50+ Sunscreen", "Botanical Cleansers", "Hydrating Serums"]),
        ("SUB0903", "Haircare & Bodywash", ["Sulfate-Free Shampoo", "Natural Body Wash", "Deodorants"]),
        ("SUB0904", "Oral Care", ["Whitening Toothpaste", "Bamboo Toothbrushes", "Mouthwash"]),
        ("SUB0905", "Baby & Personal Care", ["Organic Baby Pouches", "Eco Nappies", "Sensitive Wipes"]),
    ]),
    ("CAT10", "Household & Pet", False, (3.50, 28.00), (0.30, 0.45), (365, 730), [
        ("SUB1001", "Laundry & Cleaning", ["Eco Laundry Liquid", "Dishwasher Tablets", "Surface Sprays"]),
        ("SUB1002", "Paper & Kitchen", ["Recycled Toilet Tissue", "Paper Towel", "Compostable Bags"]),
        ("SUB1003", "Dog Food & Treats", ["Grain-Free Dry Dog Food", "Natural Dog Treats", "Wet Dog Pouches"]),
        ("SUB1004", "Cat Food & Litter", ["Premium Cat Pouches", "Dry Cat Food", "Tofu Cat Litter"]),
        ("SUB1005", "Home & Outdoor", ["Soy Candles", "BBQ Charcoal & Foils", "Storage Containers"]),
    ]),
]

BRANDS_BY_CAT = {
    "CAT01": ["Banksia Refresh", "Byron Botanics", "Tasman Springs", "Koala Fizz", "Southern Vitality", "Bondi Brew", "Kookaburra Craft", "Apex Hydration", "Yarra Press", "Pure Oz"],
    "CAT02": ["Banksia Pantry", "Outback Crunch", "Byron Wholefoods", "Melbourne Cacao", "Red Rock Harvest", "Kangaroo Valley Snacks", "CrispCo AU", "FitBite", "Golden Grain", "Nullarbor Nuts"],
    "CAT03": ["Banksia Dairy", "Gippsland Gold", "Tasman Valley", "Barossa Creamery", "OatCraft AU", "Margaret River Dairy", "Yarra Farmhouse", "ProBio Fresh", "Murray Mist", "King Island Co"],
    "CAT04": ["Banksia Fresh", "Riverina Farms", "Sunraysia Growers", "Adelaide Hills Organics", "Tamar Harvest", "Bowen Valley", "Hawkesbury Greens", "Lockyer Produce"],
    "CAT05": ["Banksia Kitchen", "Murray River Co", "Cobram Grove", "Fremantle Mill", "Adelaide Pantry", "Hunter Harvest", "Kangaroo Island Honey", "RoastHaus Melb", "Daintree Tea"],
    "CAT06": ["Banksia Butcher", "Cape Grim Pasture", "Tassal Bay", "Darling Downs Beef", "Lilydale Free Range", "Fremantle Catch", "PlantCraft AU", "Gippsland Lamb"],
    "CAT07": ["Banksia Bakery", "Surry Hills Bakehouse", "Fitzroy Sourdough", "Noosa Artisan", "Bakers Valley", "PureGrain AU", "Harbour Crust"],
    "CAT08": ["Banksia Frozen", "Snowy Peak Foods", "Gelato Messina Style", "Fremantle Freezer", "Zen Dumpling Co", "BerryCool TAS", "FitBowl Frozen"],
    "CAT09": ["Banksia Wellness", "Bondi Botanicals", "Sukin Nature", "Byron SunCare", "Aussie VitaLab", "Eucalyptus Pure", "Tasman Apothecary"],
    "CAT10": ["Banksia Home", "Ecostore ANZ", "Koala Eco Clean", "Outback Hound", "Whisker & Paw AU", "GreenLeaf Paper", "Bushcraft Home"],
}

SUPPLIERS_BY_CAT = {
    "CAT01": [("SUP002", "Southern Cross Beverages Pty Ltd"), ("SUP018", "Kookaburra Craft Drinks Pty Ltd"), ("SUP007", "Byron Bay Wellness Distributors")],
    "CAT02": [("SUP008", "Melbourne Artisan Roasters & Snacks"), ("SUP006", "Pacific Rim FMCG Distribution"), ("SUP001", "Australis Food Group Pty Ltd")],
    "CAT03": [("SUP003", "Gippsland Dairy Cooperative"), ("SUP010", "Perth Fresh & Chilled Logistics"), ("SUP004", "Tasmanian Fine Foods")],
    "CAT04": [("SUP005", "Riverina Agricultural Suppliers"), ("SUP011", "Queensland Tropical Produce Co"), ("SUP012", "Adelaide Hills Organic Co-op")],
    "CAT05": [("SUP009", "Murray Valley Wholesale"), ("SUP023", "Hunter Valley Pantry Partners"), ("SUP019", "Yarra Valley Gourmet Provisions")],
    "CAT06": [("SUP015", "Great Southern Meat & Seafood"), ("SUP010", "Perth Fresh & Chilled Logistics")],
    "CAT07": [("SUP013", "Sydney Harbour Bakery Group"), ("SUP001", "Australis Food Group Pty Ltd")],
    "CAT08": [("SUP022", "Fremantle Marine & Frozen Co"), ("SUP004", "Tasmanian Fine Foods")],
    "CAT09": [("SUP020", "Gold Coast Health & Beauty Dist"), ("SUP007", "Byron Bay Wellness Distributors")],
    "CAT10": [("SUP016", "Outback Natural Pet Nutrition"), ("SUP017", "ANZ Sustainable Homewares")],
}

# Category-appropriate pack sizes so beverages use ml/L/packs and food uses g/kg
PACKS_BY_CAT = {
    "CAT01": [
        ("250ml", 265, (5.8, 13.5, 5.8)), ("330ml", 355, (6.6, 12.2, 6.6)), ("500ml", 530, (7.0, 21.0, 7.0)),
        ("750ml", 790, (7.4, 24.0, 7.4)), ("1L", 1050, (7.8, 23.5, 7.8)), ("4pk", 1380, (13.5, 13.0, 13.5)),
        ("6pk", 2050, (19.5, 13.0, 13.5)), ("1.25L", 1310, (8.8, 28.0, 8.8)),
    ],
    "CAT02": [
        ("90g", 100, (12.0, 19.0, 4.5)), ("120g", 132, (13.0, 20.5, 5.0)), ("150g", 165, (14.0, 22.0, 5.5)),
        ("180g", 196, (14.5, 22.5, 5.8)), ("200g", 215, (15.0, 23.0, 6.0)), ("250g", 270, (15.5, 23.5, 6.5)),
        ("350g", 375, (16.0, 24.0, 7.0)), ("6pk", 240, (14.0, 18.0, 5.5)),
    ],
    "CAT03": [
        ("170g", 185, (8.5, 8.0, 8.5)), ("250g", 270, (11.0, 7.5, 9.0)), ("500g", 530, (11.5, 11.5, 11.5)),
        ("700g", 740, (12.5, 13.0, 12.5)), ("1L", 1060, (7.5, 23.5, 7.5)), ("2L", 2100, (10.5, 26.0, 10.5)),
    ],
    "CAT04": [
        ("120g", 130, (15.0, 21.0, 6.0)), ("200g", 215, (16.0, 22.0, 7.0)), ("300g", 320, (17.0, 23.0, 8.0)),
        ("500g", 525, (16.0, 18.0, 9.0)), ("1kg", 1030, (18.0, 22.0, 10.0)), ("Bunch", 180, (10.0, 24.0, 8.0)),
    ],
    "CAT05": [
        ("250g", 275, (10.0, 16.0, 6.0)), ("375g", 410, (11.0, 18.0, 7.0)), ("400g", 440, (7.5, 11.5, 7.5)),
        ("500g", 530, (12.0, 18.0, 8.0)), ("750ml", 820, (7.8, 25.0, 7.8)), ("1kg", 1050, (15.0, 24.0, 9.0)),
    ],
    "CAT06": [
        ("250g", 270, (16.0, 19.0, 3.5)), ("400g", 425, (17.0, 21.0, 4.0)), ("500g", 530, (18.0, 22.0, 4.5)),
        ("600g", 635, (18.5, 23.0, 5.0)), ("750g", 790, (19.0, 24.0, 5.5)), ("1kg", 1040, (20.0, 25.0, 6.0)),
    ],
    "CAT07": [
        ("200g", 215, (14.0, 18.0, 6.0)), ("350g", 370, (16.0, 22.0, 7.5)), ("450g", 475, (15.0, 24.0, 9.0)),
        ("650g", 680, (13.0, 26.0, 11.0)), ("750g", 785, (13.5, 27.0, 11.5)), ("6pk", 420, (17.0, 23.0, 7.0)),
    ],
    "CAT08": [
        ("350g", 380, (17.0, 22.0, 4.5)), ("450g", 480, (18.0, 23.0, 5.0)), ("500g", 535, (16.0, 22.0, 6.0)),
        ("750g", 795, (18.0, 24.0, 7.0)), ("1L", 720, (13.0, 16.0, 13.0)), ("1kg", 1045, (19.0, 25.0, 8.0)),
    ],
    "CAT09": [
        ("50ml", 95, (5.0, 12.0, 5.0)), ("100ml", 145, (6.0, 14.5, 5.0)), ("250ml", 290, (6.8, 19.0, 5.5)),
        ("500ml", 560, (8.0, 22.0, 6.5)), ("60 Caps", 120, (6.0, 11.5, 6.0)), ("120g", 145, (16.0, 5.0, 4.5)),
    ],
    "CAT10": [
        ("500ml", 560, (9.0, 23.0, 6.5)), ("1L", 1080, (10.5, 25.0, 7.5)), ("2L", 2120, (13.0, 28.0, 9.0)),
        ("12pk", 1450, (22.0, 21.0, 16.0)), ("1.5kg", 1560, (18.0, 26.0, 10.0)), ("3kg", 3100, (22.0, 32.0, 12.0)),
    ],
}

VARIANTS_BY_CAT = {
    "CAT01": [
        "Ginger & Yuzu", "Blood Orange", "Lime & Mint", "Mango Passionfruit", "Berry Hibiscus",
        "Lemon Myrtle", "Kakadu Plum", "Finger Lime", "Watermelon Sea Salt", "Raspberry Ginger",
        "Peach Iced", "Classic Cola", "Zero Sugar Crisp", "Matcha Mint", "Cold Brew Oat",
        "Tropical Guava", "Grapefruit Tonic", "Apple Cider Fizz", "Pineapple Coconut", "Blackcurrant Boost",
    ],
    "CAT02": [
        "Sea Salt", "Lime & Chilli", "Smoky BBQ", "Sweet Chilli", "Roasted Garlic",
        "Salted Caramel", "Dark Choc Almond", "Honey Macadamia", "Cheddar & Chive", "Salt & Vinegar",
        "Sour Cream & Herb", "Jalapeno Lime", "Miso Sesame", "Truffle Sea Salt", "Cinnamon Oat",
        "Peanut Butter Crunch", "Berry Chia", "Wasabi Nori", "Paprika Spice", "Original Classic",
    ],
    "CAT03": [
        "Original", "No Added Sugar", "High Protein", "Organic", "Vanilla Bean",
        "Greek Natural", "Honey & Fig", "Barista Blend", "Unsweetened", "Vintage Sharp",
        "Garlic & Herb", "Sea Salt Cultured", "Lactose Free", "Light & Smooth", "Triple Cream",
        "Mixed Berry", "Mango Passion", "Roasted Capsicum", "Basil Pesto", "Classic Full Cream",
    ],
    "CAT04": [
        "Organic", "Baby Leaf", "Crisp Classic", "Australian Grown", "Vine Ripened",
        "Sweet Crunch", "Washed & Ready", "Heirloom Mix", "Hydroponic Fresh", "Local Harvest",
        "Season's Best", "Family Pack", "Snack Size", "Gourmet Blend", "Garden Fresh",
        "Premium Select", "Sun Ripened", "Market Pick", "Trimmed & Ready", "Farmhouse Cut",
    ],
    "CAT05": [
        "Extra Virgin", "Organic", "Roasted Garlic", "Tomato & Basil", "Smoky Chipotle",
        "Honey Macadamia", "Dark Roast", "Smooth Classic", "Crunchy Natural", "No Added Sugar",
        "Ancient Grain", "Slow Simmer", "Butter Chicken", "Green Curry", "Sea Salt",
        "Italian Herb", "Chilli & Olive", "Golden Blend", "Wholemeal", "Gluten Free",
    ],
    "CAT06": [
        "Grass Fed", "Free Range", "MSA Graded", "Herb & Garlic", "Smoky BBQ",
        "Lemon Pepper", "Honey Soy", "Lean Trim", "Thick Cut", "Naturally Smoked",
        "Tasmanian Cut", "Organic", "Family Pack", "Chef's Reserve", "Slow Cook",
        "Chargrill Ready", "Peri Peri", "Sea Salt Crusted", "Traditional", "Plant Based",
    ],
    "CAT07": [
        "Country Sourdough", "Seeded Multigrain", "High Protein", "Wholemeal", "Gluten Free",
        "Cinnamon Raisin", "Brioche Butter", "Olive & Rosemary", "Ancient Grain", "Classic White",
        "Sesame Crust", "Dark Rye", "Double Choc", "Blueberry", "Apple Cinnamon",
        "Sea Salt", "Everything Seed", "Stonebaked", "Soft & Fluffy", "Artisan Batch",
    ],
    "CAT08": [
        "High Protein", "Plant Based", "Woodfired Margherita", "Teriyaki Chicken", "Salted Caramel",
        "Dark Choc Mint", "Mixed Berry", "Garlic & Herb", "Crispy Tempura", "Sweet Potato",
        "Classic Vanilla", "Mango Sorbet", "Prawn & Ginger", "Pork & Chive", "Thai Green Curry",
        "BBQ Meatlovers", "Spinach & Ricotta", "Southern Style", "Lemon Pepper", "Family Classic",
    ],
    "CAT09": [
        "Sensitive", "Botanical Fresh", "SPF50+ Invisible", "Hydrating", "Deep Clean",
        "Eucalyptus Mint", "Kakadu Plum Glow", "Collagen Boost", "Night Restore", "Daily Defense",
        "Sulfate Free", "Fragrance Free", "Aloe & Oat", "Tea Tree Clear", "Whitening Fresh",
        "Vitamin C Bright", "Magnesium Calm", "Probiotic Daily", "Natural Mineral", "Gentle Care",
    ],
    "CAT10": [
        "Eucalyptus Fresh", "Lemon Myrtle", "Fragrance Free", "Ultra Concentrate", "Eco Refill",
        "Sensitive Formula", "Heavy Duty", "3-Ply Soft", "Compostable", "Grain Free Lamb",
        "Ocean Fish", "Free Range Chicken", "Natural Beef", "Clumping Tofu", "Odour Control",
        "Lavender Mist", "Citrus Burst", "Biodegradable", "Family Value", "Multi-Surface",
    ],
}

articles = []
sku_counter = 100001
seen_names = set()

for cat_id, cat_name, cat_cold, (p_lo, p_hi), (m_lo, m_hi), (sl_lo, sl_hi), subcats in CATEGORIES:
    brands = BRANDS_BY_CAT[cat_id]
    cat_sups = SUPPLIERS_BY_CAT[cat_id]
    cat_packs = PACKS_BY_CAT[cat_id]
    cat_variants = VARIANTS_BY_CAT[cat_id]
    skus_per_sub = 600 // len(subcats)  # 120 per subcategory
    for sub_id, sub_name, segments in subcats:
        skus_per_seg = skus_per_sub // len(segments)  # 40 per segment
        for seg_idx, seg_name in enumerate(segments, start=1):
            seg_id = f"SEG{sub_id[3:]}{seg_idx:02d}"
            for n in range(skus_per_seg):
                sku_nbr = f"SKU{sku_counter}"
                sku_counter += 1

                brand = brands[(n + seg_idx) % len(brands)]
                is_pl = brand.startswith("Banksia ")
                variant = cat_variants[(n * 3 + seg_idx * 5) % len(cat_variants)]
                pack_label, base_w, (dx, dy, dz) = cat_packs[(n + seg_idx * 2) % len(cat_packs)]

                sku_name = f"{brand} {seg_name} {variant} {pack_label}"
                # Guarantee globally unique sku_name across all 6,050 rows
                if sku_name in seen_names:
                    alt_pack_idx = (n + seg_idx * 2 + 1) % len(cat_packs)
                    pack_label, base_w, (dx, dy, dz) = cat_packs[alt_pack_idx]
                    sku_name = f"{brand} {seg_name} {variant} {pack_label}"
                if sku_name in seen_names:
                    sku_name = f"{brand} {seg_name} {variant} Ed.{n+1} {pack_label}"
                seen_names.add(sku_name)

                price = round(random.uniform(p_lo, p_hi) * (0.88 if is_pl else 1.0), 2)
                margin_pct = round(random.uniform(m_lo, m_hi) + (0.06 if is_pl else 0.0), 4)
                margin_pct = min(margin_pct, 0.58)
                unit_cost = round(price * (1.0 - margin_pct), 2)
                margin_pct = round((price - unit_cost) / price, 4)

                is_cold = cat_cold
                if cat_id == "CAT01" and sub_id in ("SUB0102", "SUB0103") and (n % 2 == 0):
                    is_cold = False

                dim_x = round(dx * random.uniform(0.94, 1.06), 1)
                dim_y = round(dy * random.uniform(0.94, 1.06), 1)
                dim_z = round(dz * random.uniform(0.94, 1.06), 1)
                vol = round(dim_x * dim_y * dim_z, 1)
                weight = round(base_w * random.uniform(0.96, 1.04), 1)

                if is_pl:
                    sup_id, sup_name = "SUP014", "Banksia Private Label Sourcing"
                    vendor_funding_pct = 0.0
                else:
                    sup_id, sup_name = cat_sups[(sku_counter + n) % len(cat_sups)]
                    vendor_funding_pct = round(random.uniform(0.015, 0.075), 4)

                shelf_life_days = random.randint(sl_lo, sl_hi)
                default_facings = random.choices([1, 2, 3, 4], weights=[48, 34, 13, 5])[0]
                case_pack = random.choice([6, 12, 24])

                articles.append({
                    "sku_nbr": sku_nbr,
                    "sku_name": sku_name,
                    "category_id": cat_id,
                    "category_name": cat_name,
                    "subcategory_id": sub_id,
                    "subcategory_name": sub_name,
                    "segment_id": seg_id,
                    "segment_name": seg_name,
                    "brand_name": brand,
                    "is_private_label": is_pl,
                    "price": price,
                    "unit_cost": unit_cost,
                    "gross_margin_pct": margin_pct,
                    "is_cold_chain": is_cold,
                    "sku_dim_x": dim_x,
                    "sku_dim_y": dim_y,
                    "sku_dim_z": dim_z,
                    "sku_volume": vol,
                    "sku_weight": weight,
                    "default_facings": default_facings,
                    "case_pack_qty": case_pack,
                    "supplier_id": sup_id,
                    "supplier_name": sup_name,
                    "article_status": "ACTIVE",
                    "shelf_life_days": shelf_life_days,
                    "vendor_funding_pct": vendor_funding_pct,
                })

# Engineer 6 clear "Hero" SKUs with 100% consistent brand, segment, dimensions, and cold-chain metadata
HERO_SPECS = [
    (0, "Byron Botanics Prebiotic Soda Ginger & Yuzu 330ml", "Byron Botanics", "SUB0101", "Functional & Energy Drinks", "SEG010101", "Prebiotic Sodas", 4.50, 2.35, True, (6.6, 12.2, 6.6), 355.0, 90),
    (1, "Byron Botanics Prebiotic Soda Blood Orange 330ml", "Byron Botanics", "SUB0101", "Functional & Energy Drinks", "SEG010101", "Prebiotic Sodas", 4.50, 2.35, True, (6.6, 12.2, 6.6), 355.0, 90),
    (40, "Apex Hydration Electrolyte Watermelon 500ml", "Apex Hydration", "SUB0101", "Functional & Energy Drinks", "SEG010102", "Electrolyte Hydration", 4.80, 2.50, True, (7.0, 21.0, 7.0), 530.0, 120),
    (80, "Bondi Brew Clean Energy Yuzu Matcha 250ml", "Bondi Brew", "SUB0101", "Functional & Energy Drinks", "SEG010103", "Clean Energy", 5.20, 2.85, True, (5.8, 13.5, 5.8), 265.0, 120),
    (600, "Outback Crunch Protein Crisps Sea Salt 150g", "Outback Crunch", "SUB0201", "Better-For-You Snacks", "SEG020101", "Protein Crisps", 5.50, 2.90, False, (14.0, 22.0, 5.5), 165.0, 180),
    (640, "Byron Wholefoods Chickpea Puffs Lime & Chilli 150g", "Byron Wholefoods", "SUB0201", "Better-For-You Snacks", "SEG020102", "Chickpea & Lentil Puffs", 4.90, 2.55, False, (14.0, 22.0, 5.5), 165.0, 180),
]
HERO_STOCKOUT_SKUS = set()
for target_idx, new_name, brand, sub_id, sub_name, seg_id, seg_name, price, cost, is_cold, (dx, dy, dz), wt, sl in HERO_SPECS:
    a = articles[target_idx]
    a["sku_name"] = new_name
    a["brand_name"] = brand
    a["is_private_label"] = False
    a["subcategory_id"] = sub_id
    a["subcategory_name"] = sub_name
    a["segment_id"] = seg_id
    a["segment_name"] = seg_name
    a["price"] = price
    a["unit_cost"] = cost
    a["gross_margin_pct"] = round((price - cost) / price, 4)
    a["is_cold_chain"] = is_cold
    a["sku_dim_x"] = dx
    a["sku_dim_y"] = dy
    a["sku_dim_z"] = dz
    a["sku_volume"] = round(dx * dy * dz, 1)
    a["sku_weight"] = wt
    a["default_facings"] = 3
    a["shelf_life_days"] = sl
    a["vendor_funding_pct"] = 0.045
    HERO_STOCKOUT_SKUS.add(a["sku_nbr"])

# 50 CANDIDATE_NPD SKUs (30 Beverages across 3 functional segments + 20 Snacks across 2 BFY segments = 10 per segment)
NPD_TEMPLATES = [
    ("CAT01", "Beverages", "SUB0101", "Functional & Energy Drinks", "SEG010101", "Prebiotic Sodas", True),
    ("CAT01", "Beverages", "SUB0101", "Functional & Energy Drinks", "SEG010102", "Electrolyte Hydration", True),
    ("CAT01", "Beverages", "SUB0101", "Functional & Energy Drinks", "SEG010103", "Clean Energy", True),
    ("CAT02", "Snacks & Confectionery", "SUB0201", "Better-For-You Snacks", "SEG020101", "Protein Crisps", False),
    ("CAT02", "Snacks & Confectionery", "SUB0201", "Better-For-You Snacks", "SEG020102", "Chickpea & Lentil Puffs", False),
]
NPD_ADJECTIVES_BEV = [
    "Finger Lime & Mint", "Kakadu Plum & Berry", "Yuzu & Matcha", "Passionfruit Collagen",
    "Coconut Electrolyte", "Raspberry Gut-Health", "Mango Nootropic", "Turmeric Ginger Shot",
    "Lemon Myrtle Fizz", "Blackcurrant Recovery", "Acai Adaptogen", "Espresso Mushroom Brew",
    "Guava Prebiotic", "Watermelon Sea Salt", "Blood Orange Ginger", "Hibiscus Rosehip",
    "Pineapple Coconut", "Charcoal Detox Fizz", "Cucumber Dill Spritz", "Peach Green Tea",
    "Tart Cherry Sleep", "Lychee Electrolyte", "Grapefruit Rosemary", "Blueberry Ashwagandha",
    "Apple Cider Botanical",
]
NPD_ADJECTIVES_SNACK = [
    "Smoked Paprika Protein", "Truffle & Sea Salt", "Spicy Jalapeno Crunch", "Maple Cinnamon Oat",
    "Dark Choc Chia", "Hemp & Pumpkin Seed", "Miso Caramel Crisp", "Sweet Potato & Chia",
    "Salted Honey Almond", "Wasabi Edamame Puff", "Chai Protein Bite", "Roasted Garlic Herb",
    "Lime & Chilli Crunch", "Peanut Butter Cacao", "Sea Salt Vinegar", "Cheddar & Chive Protein",
    "BBQ Lentil Puff", "Matcha Almond Cluster", "Rosemary Olive Oil", "Tahini Sesame Crisp",
    "Sriracha Lime Puff", "Salted Caramel Crunch", "Everything Bagel Seed", "Smoky Chipotle Bean",
    "Ginger Turmeric Nut",
]

npd_articles = []
for i in range(50):
    cat_id, cat_name, sub_id, sub_name, seg_id, seg_name, is_cold = NPD_TEMPLATES[i % len(NPD_TEMPLATES)]
    sku_nbr = f"NPD{900001 + i}"
    brand = BRANDS_BY_CAT[cat_id][(i * 3 + 1) % len(BRANDS_BY_CAT[cat_id])]
    is_pl = brand.startswith("Banksia ")
    adj_pool = NPD_ADJECTIVES_BEV if cat_id == "CAT01" else NPD_ADJECTIVES_SNACK
    adj = adj_pool[i % len(adj_pool)]
    wave_suffix = "" if i < 25 else " Zero"
    pack_label, base_w, (dx, dy, dz) = ("330ml", 355, (6.6, 12.2, 6.6)) if cat_id == "CAT01" else ("150g", 165, (14.0, 22.0, 5.5))
    price = round(random.uniform(3.90, 6.80), 2)
    margin_pct = round(random.uniform(0.38, 0.52), 4)
    unit_cost = round(price * (1.0 - margin_pct), 2)
    margin_pct = round((price - unit_cost) / price, 4)
    if is_pl:
        sup_id, sup_name = "SUP014", "Banksia Private Label Sourcing"
        vendor_funding_pct = 0.0
    else:
        cat_sups = SUPPLIERS_BY_CAT[cat_id]
        sup_id, sup_name = cat_sups[i % len(cat_sups)]
        vendor_funding_pct = round(random.uniform(0.03, 0.08), 4)
    npd_articles.append({
        "sku_nbr": sku_nbr,
        "sku_name": f"{brand} {seg_name} {adj}{wave_suffix} {pack_label} (NPD)",
        "category_id": cat_id,
        "category_name": cat_name,
        "subcategory_id": sub_id,
        "subcategory_name": sub_name,
        "segment_id": seg_id,
        "segment_name": seg_name,
        "brand_name": brand,
        "is_private_label": is_pl,
        "price": price,
        "unit_cost": unit_cost,
        "gross_margin_pct": margin_pct,
        "is_cold_chain": is_cold,
        "sku_dim_x": dx,
        "sku_dim_y": dy,
        "sku_dim_z": dz,
        "sku_volume": round(dx * dy * dz, 1),
        "sku_weight": base_w,
        "default_facings": 2,
        "case_pack_qty": 12,
        "supplier_id": sup_id,
        "supplier_name": sup_name,
        "article_status": "CANDIDATE_NPD",
        "shelf_life_days": 90 if is_cold else 210,
        "vendor_funding_pct": vendor_funding_pct,
    })

all_articles = articles + npd_articles
assert len(articles) == 6000
assert len(all_articles) == 6050

article_cols = [
    "sku_nbr", "sku_name", "category_id", "category_name",
    "subcategory_id", "subcategory_name", "segment_id", "segment_name",
    "brand_name", "is_private_label", "price", "unit_cost", "gross_margin_pct",
    "is_cold_chain", "sku_dim_x", "sku_dim_y", "sku_dim_z", "sku_volume", "sku_weight",
    "default_facings", "case_pack_qty", "supplier_id", "supplier_name", "article_status",
    "shelf_life_days", "vendor_funding_pct",
]
with gzip.open(os.path.join(OUT_DIR, "articles.csv.gz"), "wt", newline="") as f:
    w = csv.DictWriter(f, fieldnames=article_cols)
    w.writeheader()
    w.writerows(all_articles)

print(f"Wrote {len(all_articles)} articles (6,000 ACTIVE + 50 CANDIDATE_NPD).")

# ---------------------------------------------------------------------------
# 3. STORE_STOCK_RANGING_CURRENT (600,000 rows, capacity-valid for 100/100 stores)
# ---------------------------------------------------------------------------
sku_velocity = {}
for idx, a in enumerate(articles):
    if a["sku_nbr"] in HERO_STOCKOUT_SKUS:
        sku_velocity[a["sku_nbr"]] = 18.0
    elif idx % 600 < 30:
        sku_velocity[a["sku_nbr"]] = random.uniform(4.5, 9.0)
    elif idx % 600 < 150:
        sku_velocity[a["sku_nbr"]] = random.uniform(1.5, 4.0)
    elif idx % 600 < 480:
        sku_velocity[a["sku_nbr"]] = random.uniform(0.4, 1.4)
    else:
        sku_velocity[a["sku_nbr"]] = random.uniform(0.08, 0.35)

# Rank articles by velocity descending so smaller stores drop slowest C/D movers first
articles_by_vel = sorted(articles, key=lambda a: sku_velocity[a["sku_nbr"]], reverse=True)
article_index_by_sku = {a["sku_nbr"]: i for i, a in enumerate(articles)}

ranging_cols = [
    "store_id", "sku_nbr", "ranging_status", "soh",
    "current_facings", "on_order_qty", "reorder_point", "lead_time_days", "snapshot_date",
    "oos_days_13w",
]
snap_str = SNAPSHOT_DATE.isoformat()

ranging_count = 0
ranged_skus_by_store = {}
# Map (store_id, sku_nbr) -> (oos_start_day_offset, oos_end_day_offset) inside trailing 91 days
# so historical sales in sales.csv.gz are genuinely censored on the exact OOS days recorded in oos_days_13w.
num_days = (SNAPSHOT_DATE - START_DATE).days + 1  # 548 days
l13w_start_offset = num_days - 91
oos_windows = {}

with gzip.open(os.path.join(OUT_DIR, "store_stock_ranging_current.csv.gz"), "wt", newline="") as f:
    w = csv.writer(f)
    w.writerow(ranging_cols)
    for st in stores:
        sid = st["store_id"]
        s_wt = st["_sales_weight"]
        cap = st["total_shelf_facings_capacity"]
        used_facings = 0
        store_rows = []
        ranged_set = set()

        for a in articles_by_vel:
            sku = a["sku_nbr"]
            vel = sku_velocity[sku]
            r = random.random()

            if sku in HERO_STOCKOUT_SKUS:
                facings = min(a["default_facings"], max(1, cap - used_facings))
                soh = random.randint(0, 3)
                status = "OOS" if soh == 0 else "LOW"
                reorder_pt = 45
                on_order = random.choice([0, 0, 12, 24])
                lead = random.randint(4, 7)
                oos_days_13w = random.randint(10, 22)
            elif r < 0.03:
                status = "D"
                soh = 0
                facings = 0
                reorder_pt = 0
                on_order = 0
                lead = 0
                oos_days_13w = random.randint(18, 60)
            else:
                remaining = cap - used_facings
                if remaining <= 0:
                    status = "NR"
                    soh = 0
                    facings = 0
                    reorder_pt = 0
                    on_order = 0
                    lead = 5
                    oos_days_13w = 0
                else:
                    # Compress facings when store capacity gets tight so more SKUs fit before NR cutoff
                    desired_f = a["default_facings"]
                    if remaining < 1200:
                        desired_f = 1
                    elif remaining < 2500:
                        desired_f = min(desired_f, 2)
                    facings = min(desired_f, remaining)

                    if r < 0.08:
                        status = "OOS"
                        soh = 0
                        reorder_pt = max(6, int(vel * s_wt * 5))
                        on_order = a["case_pack_qty"] * random.choice([1, 2])
                        lead = random.randint(2, 8)
                        oos_days_13w = random.randint(7, 24)
                    elif r < 0.15:
                        status = "LOW"
                        reorder_pt = max(8, int(vel * s_wt * 6))
                        soh = random.randint(1, max(2, reorder_pt - 1))
                        on_order = a["case_pack_qty"]
                        lead = random.randint(3, 7)
                        oos_days_13w = random.randint(2, 12)
                    else:
                        status = "RA"
                        reorder_pt = max(8, int(vel * s_wt * 6))
                        soh = random.randint(reorder_pt, max(reorder_pt + 15, int(vel * s_wt * 22)))
                        on_order = 0 if soh > reorder_pt * 1.5 else a["case_pack_qty"]
                        lead = random.randint(2, 7)
                        oos_days_13w = random.choices([0, 1, 2, 3], weights=[70, 18, 8, 4])[0]

            used_facings += facings
            if status in ("RA", "LOW", "OOS"):
                ranged_set.add(sku)
                if oos_days_13w > 0:
                    if status == "OOS":
                        # Active stockout spell ending on snapshot_date
                        oos_end = num_days - 1
                        oos_start = max(l13w_start_offset, oos_end - oos_days_13w + 1)
                    else:
                        # Historical spell inside L13W ending before snapshot_date
                        max_start = max(l13w_start_offset, num_days - 2 - oos_days_13w)
                        oos_start = random.randint(l13w_start_offset, max_start)
                        oos_end = oos_start + oos_days_13w - 1
                    oos_windows[(sid, sku)] = (oos_start, oos_end)
            store_rows.append((article_index_by_sku[sku], [sid, sku, status, soh, facings, on_order, reorder_pt, lead, snap_str, oos_days_13w]))

        assert used_facings <= cap, f"Store {sid} exceeded capacity: {used_facings} > {cap}"
        store_rows.sort(key=lambda x: x[0])
        for _, row in store_rows:
            w.writerow(row)
            ranging_count += 1
        ranged_skus_by_store[sid] = ranged_set

assert ranging_count == 600000
print(f"Wrote {ranging_count:,} store_stock_ranging_current rows (100/100 stores within facing capacity).")

# ---------------------------------------------------------------------------
# 4. COMMERCIAL PLAN (Historical + 28-Day Future Price & Promo Calendar)
# ---------------------------------------------------------------------------
# Promo mechanics with diminishing marginal lift as discount depth deepens:
#   promo_type -> (discount_depth, traffic_lift_mult, units_per_basket_weights)
PROMO_SPECS = {
    "NONE":       (0.00, 1.00, [74, 18, 5, 3]),
    "TPR_15":     (0.15, 1.32, [58, 27, 11, 4]),
    "FEATURE_25": (0.25, 1.65, [44, 31, 17, 8]),
    "HALF_PRICE": (0.50, 2.15, [28, 32, 23, 17]),
}
CLUSTERS = ("Metro", "Suburban", "Regional")
num_hist_weeks = (num_days + 6) // 7              # 79 weeks
num_plan_weeks = (PLAN_HORIZON_DAYS + 6) // 7     # 4 weeks
total_weeks = num_hist_weeks + num_plan_weeks

# Permanent regular-price step-changes on ~15% of SKUs during historical months 4-14
# so regular-price elasticity can be estimated separately from temporary promotional depth.
reg_price_change = {}  # sku -> (change_week, old_regular_price)
for a in articles:
    sku = a["sku_nbr"]
    if sku in HERO_STOCKOUT_SKUS:
        continue
    if random.random() < 0.15:
        chg_wk = random.randint(16, 62)
        step = random.choice([-0.12, -0.08, 0.08, 0.10, 0.14])
        old_p = round(a["price"] / (1.0 + step), 2)
        reg_price_change[sku] = (chg_wk, old_p)

def get_regular_price(sku, base_price, week_idx):
    chg = reg_price_change.get(sku)
    if chg and week_idx < chg[0]:
        return chg[1]
    return base_price

# Weekly promo schedule: promo_sched[(week_idx, cluster)][sku] = promo_type (only non-NONE stored)
promo_sched = {}
for wk in range(total_weeks):
    for cl in CLUSTERS:
        promo_sched[(wk, cl)] = {}

# Assign realistic weekly promo cadences with post-HALF_PRICE cool-down weeks
for a in articles:
    sku = a["sku_nbr"]
    vel = sku_velocity[sku]
    is_hero = sku in HERO_STOCKOUT_SKUS
    base_promo_prob = 0.20 if (vel >= 2.0 or is_hero) else 0.11
    for cl in CLUSTERS:
        prev_was_half = False
        for wk in range(total_weeks):
            if prev_was_half:
                prev_was_half = False
                continue
            if random.random() < base_promo_prob:
                ptype = random.choices(
                    ["TPR_15", "FEATURE_25", "HALF_PRICE"],
                    weights=[55, 30, 15],
                )[0]
                promo_sched[(wk, cl)][sku] = ptype
                prev_was_half = (ptype == "HALF_PRICE")

# Schedule upcoming promotions on flagship hero SKUs in the 28-day commercial_plan
# (including cluster-differentiated depths across Metro, Suburban, and Regional)
hero_sorted = sorted(HERO_STOCKOUT_SKUS)
first_future_wk = num_hist_weeks
promo_sched[(first_future_wk, "Metro")][hero_sorted[0]] = "HALF_PRICE"
promo_sched[(first_future_wk, "Suburban")][hero_sorted[0]] = "FEATURE_25"
promo_sched[(first_future_wk, "Regional")][hero_sorted[0]] = "FEATURE_25"
promo_sched[(first_future_wk, "Suburban")][hero_sorted[3]] = "HALF_PRICE"
promo_sched[(first_future_wk + 1, "Metro")][hero_sorted[-1]] = "FEATURE_25"
promo_sched[(first_future_wk + 1, "Suburban")][hero_sorted[-1]] = "FEATURE_25"
promo_sched[(first_future_wk + 1, "Regional")][hero_sorted[-1]] = "TPR_15"

# Write 5th table: commercial_plan.csv.gz (6,000 ACTIVE SKUs x 3 clusters x 28 future days = 504,000 rows)
plan_cols = [
    "plan_date", "sku_nbr", "region_cluster",
    "regular_price", "planned_price", "is_promo", "promo_type", "promo_depth_pct",
]
plan_rows_written = 0
with gzip.open(os.path.join(OUT_DIR, "commercial_plan.csv.gz"), "wt", newline="") as f:
    w = csv.writer(f)
    w.writerow(plan_cols)
    for d_off in range(1, PLAN_HORIZON_DAYS + 1):
        p_date = SNAPSHOT_DATE + datetime.timedelta(days=d_off)
        p_str = p_date.isoformat()
        wk_idx = num_hist_weeks + ((d_off - 1) // 7)
        for cl in CLUSTERS:
            wk_promos = promo_sched[(wk_idx, cl)]
            for a in articles:
                sku = a["sku_nbr"]
                reg_p = a["price"]
                ptype = wk_promos.get(sku, "NONE")
                depth = PROMO_SPECS[ptype][0]
                planned_p = round(reg_p * (1.0 - depth), 2)
                w.writerow([
                    p_str, sku, cl,
                    f"{reg_p:.2f}", f"{planned_p:.2f}",
                    "true" if ptype != "NONE" else "false",
                    ptype, f"{depth:.2f}",
                ])
                plan_rows_written += 1

assert plan_rows_written == 6000 * 3 * PLAN_HORIZON_DAYS
print(f"Wrote {plan_rows_written:,} commercial_plan rows ({PLAN_HORIZON_DAYS} future days x 6,000 SKUs x 3 clusters).")

# ---------------------------------------------------------------------------
# 5. SALES (~1,250,000 item-level rows across 18 months with demographic cluster
#    heterogeneity, symmetric regular-price elasticity, additive promo lift,
#    post-promo pantry-loading trough, and coupled historical OOS censoring)
# ---------------------------------------------------------------------------
sku_list = [a["sku_nbr"] for a in articles]
sku_meta = {
    a["sku_nbr"]: (
        a["price"], a["unit_cost"], a["category_id"],
        a["subcategory_id"], a["is_private_label"], a["is_cold_chain"],
    )
    for a in articles
}

# Realistic demographic / store-cluster affinity multipliers:
# Metro over-indexes on functional beverages, BFY snacks, chilled convenience;
# Regional over-indexes on private label & core pantry staples;
# Suburban over-indexes on family pantry, meat, household & multipacks.
def cluster_sku_affinity(cluster, store_type, sub_id, cat_id, is_pl):
    mult = 1.0
    if cluster == "Metro" or store_type == "Metro Express":
        if sub_id in ("SUB0101", "SUB0201", "SUB0305", "SUB0105"):
            mult *= 1.32
        elif cat_id in ("CAT05", "CAT10"):
            mult *= 0.80
        if is_pl:
            mult *= 0.85
    elif cluster == "Regional":
        if is_pl:
            mult *= 1.35
        if cat_id in ("CAT05", "CAT06", "CAT10"):
            mult *= 1.15
        elif sub_id in ("SUB0101", "SUB0201"):
            mult *= 0.78
    else:  # Suburban / Hypermarket
        if cat_id in ("CAT03", "CAT06", "CAT08", "CAT10"):
            mult *= 1.12
    return mult

cat_to_top_skus = {}
for a in articles:
    cid = a["category_id"]
    if sku_velocity[a["sku_nbr"]] >= 2.0:
        cat_to_top_skus.setdefault(cid, []).append(a["sku_nbr"])

HALO_PAIRS = {
    "CAT01": "CAT02", "CAT02": "CAT01",
    "CAT03": "CAT07", "CAT07": "CAT03",
    "CAT04": "CAT06", "CAT06": "CAT04",
    "CAT05": "CAT03",
}

store_ids = [s["store_id"] for s in stores]
store_clusters = {s["store_id"]: s["region_cluster"] for s in stores}
store_types = {s["store_id"]: s["store_type"] for s in stores}
store_weights = [s["_sales_weight"] for s in stores]

def build_cdf(weights):
    cdf = []
    tot = 0.0
    for wt in weights:
        tot += wt
        cdf.append(tot)
    return cdf, tot

# Build cluster-specific baseline SKU CDFs reflecting demographic demand heterogeneity
cluster_sku_cdfs = {}
for cl in CLUSTERS:
    rep_type = "Metro Express" if cl == "Metro" else ("Hypermarket" if cl == "Suburban" else "Supermarket")
    wts = [
        sku_velocity[a["sku_nbr"]] * cluster_sku_affinity(cl, rep_type, a["subcategory_id"], a["category_id"], a["is_private_label"])
        for a in articles
    ]
    cluster_sku_cdfs[cl] = build_cdf(wts)

store_cdf, store_tot = build_cdf(store_weights)
hero_sku_list = sorted(HERO_STOCKOUT_SKUS)

# Pre-build per-(week, cluster) additive promo sampling CDFs weighted by
# affinity-adjusted velocity * (traffic_lift_mult - 1.0).
# Additive promo share scales with actual promo intensity (p_tot / base_tot) so running
# additional promotions adds incremental traffic rather than diluting existing promos.
promo_cdfs = {}
for wk in range(num_hist_weeks):
    for cl in CLUSTERS:
        p_map = promo_sched[(wk, cl)]
        base_tot = cluster_sku_cdfs[cl][1]
        if p_map:
            p_skus = list(p_map.keys())
            rep_type = "Metro Express" if cl == "Metro" else ("Hypermarket" if cl == "Suburban" else "Supermarket")
            p_wts = []
            for s in p_skus:
                _, _, cid, sub_id, is_pl, _ = sku_meta[s]
                aff = cluster_sku_affinity(cl, rep_type, sub_id, cid, is_pl)
                p_wts.append(sku_velocity[s] * aff * (PROMO_SPECS[p_map[s]][1] - 1.0))
            p_cdf, p_tot = build_cdf(p_wts)
            # Incremental promo traffic fraction scales cleanly with total promo intensity
            promo_baskets_ratio = p_tot / max(base_tot, 1.0)
            promo_cdfs[(wk, cl)] = (p_skus, p_cdf, p_tot, promo_baskets_ratio)
        else:
            promo_cdfs[(wk, cl)] = None

def is_oos_on_day(sid, sku, day_offset):
    win = oos_windows.get((sid, sku))
    return win is not None and win[0] <= day_offset <= win[1]

def reg_price_demand_factor(sku, wk_idx, cluster):
    """Symmetric regular-price demand elasticity relative to initial shelf price."""
    chg = reg_price_change.get(sku)
    if not chg:
        return 1.0
    chg_wk, old_p = chg
    cur_p = sku_meta[sku][0]
    if wk_idx < chg_wk:
        return 1.0
    # After the step change, demand responds symmetrically to price increases and cuts
    eta = -1.55 if cluster == "Regional" else -1.35
    return (cur_p / max(old_p, 0.01)) ** eta

sales_cols = [
    "basket_key", "transaction_dt", "transaction_total",
    "sku_nbr", "sku_price", "sku_units_sold", "sku_subtotal",
    "store_id", "loyalty_member_id", "is_promo", "unit_cost", "gross_margin",
    "regular_price", "promo_type",
]

total_item_rows = 0
basket_seq = 1

with gzip.open(os.path.join(OUT_DIR, "sales.csv.gz"), "wt", newline="") as f:
    w = csv.writer(f)
    w.writerow(sales_cols)

    for day_offset in range(num_days):
        cur_date = START_DATE + datetime.timedelta(days=day_offset)
        wk_idx = day_offset // 7
        dow = cur_date.weekday()
        dow_mult = [0.85, 0.88, 0.92, 0.98, 1.15, 1.28, 1.18][dow]
        day_of_year = cur_date.timetuple().tm_yday
        season_mult = 1.0 + 0.14 * math.cos(2.0 * math.pi * (day_of_year - 15) / 365.0)
        growth_mult = 1.0 + 0.18 * (day_offset / num_days)

        # Compute additive promotional traffic lift across clusters for today
        avg_promo_ratio = sum(
            (promo_cdfs[(wk_idx, cl)][3] if promo_cdfs[(wk_idx, cl)] is not None else 0.0)
            for cl in CLUSTERS
        ) / len(CLUSTERS)
        base_baskets_today = 540 * dow_mult * season_mult * growth_mult
        baskets_today = int(round(base_baskets_today * (1.0 + min(0.35, avg_promo_ratio))))
        date_prefix = cur_date.isoformat()

        for _ in range(baskets_today):
            st_idx = bisect.bisect_left(store_cdf, random.random() * store_tot)
            if st_idx >= 100:
                st_idx = 99
            sid = store_ids[st_idx]
            cl = store_clusters[sid]
            ranged_set = ranged_skus_by_store[sid]
            wk_promos = promo_sched[(wk_idx, cl)]
            prev_wk_promos = promo_sched[(wk_idx - 1, cl)] if wk_idx > 0 else {}
            cl_cdf, cl_tot = cluster_sku_cdfs[cl]
            p_info = promo_cdfs[(wk_idx, cl)]

            hour = random.choices(
                range(7, 22),
                weights=[3, 5, 7, 9, 10, 12, 11, 9, 10, 13, 15, 14, 10, 6, 3]
            )[0]
            minute = random.randint(0, 59)
            second = random.randint(0, 59)
            ts_str = f"{date_prefix} {hour:02d}:{minute:02d}:{second:02d} UTC"

            loyalty_id = f"LYL{random.randint(100001, 145000)}" if random.random() < 0.65 else ""
            n_items = random.choices([1, 2, 3, 4, 5, 6, 7], weights=[10, 20, 25, 20, 13, 7, 5])[0]

            chosen_skus = []
            chosen_set = set()

            # First item: hero velocity trend OR additive promo traffic draw OR cluster-weighted draw
            hero_prob = 0.025 + 0.055 * (day_offset / num_days)
            promo_prob = (p_info[3] / (1.0 + p_info[3])) if p_info is not None else 0.0
            p_draw = random.random()
            if p_draw < hero_prob:
                first_sku = random.choice(hero_sku_list)
            elif p_draw < hero_prob + promo_prob and p_info is not None:
                p_skus, p_cdf, p_tot, _ = p_info
                k = bisect.bisect_left(p_cdf, random.random() * p_tot)
                first_sku = p_skus[min(k, len(p_skus) - 1)]
            else:
                k = bisect.bisect_left(cl_cdf, random.random() * cl_tot)
                first_sku = sku_list[min(k, 5999)]

            # Apply OOS censoring, post-HALF_PRICE pantry-loading trough, and symmetric regular-price elasticity
            if (first_sku not in ranged_set) or is_oos_on_day(sid, first_sku, day_offset):
                # Substitute to an in-stock ranged item if primary draw is OOS/NR
                k = bisect.bisect_left(cl_cdf, random.random() * cl_tot)
                first_sku = sku_list[min(k, 5999)]
                if (first_sku not in ranged_set) or is_oos_on_day(sid, first_sku, day_offset):
                    continue

            if prev_wk_promos.get(first_sku) == "HALF_PRICE" and wk_promos.get(first_sku, "NONE") == "NONE" and random.random() < 0.18:
                continue

            rp_fac_first = reg_price_demand_factor(first_sku, wk_idx, cl)
            if rp_fac_first < 1.0 and random.random() > rp_fac_first:
                continue

            chosen_skus.append(first_sku)
            chosen_set.add(first_sku)

            first_cat = sku_meta[first_sku][2]
            for item_pos in range(1, n_items):
                if item_pos == 1 and first_cat in HALO_PAIRS and random.random() < 0.42:
                    partner_cat = HALO_PAIRS[first_cat]
                    cand = random.choice(cat_to_top_skus[partner_cat])
                else:
                    k = bisect.bisect_left(cl_cdf, random.random() * cl_tot)
                    cand = sku_list[min(k, 5999)]
                if cand in ranged_set and cand not in chosen_set and not is_oos_on_day(sid, cand, day_offset):
                    if prev_wk_promos.get(cand) == "HALF_PRICE" and wk_promos.get(cand, "NONE") == "NONE" and random.random() < 0.18:
                        continue
                    rp_fac = reg_price_demand_factor(cand, wk_idx, cl)
                    if rp_fac < 1.0 and random.random() > rp_fac:
                        continue
                    chosen_skus.append(cand)
                    chosen_set.add(cand)

            basket_key = f"BSK{cur_date.strftime('%Y%m%d')}{basket_seq:07d}"
            basket_seq += 1

            line_rows = []
            basket_total = 0.0
            for sku in chosen_skus:
                base_price, unit_cost, _, _, _, _ = sku_meta[sku]
                reg_price = get_regular_price(sku, base_price, wk_idx)
                ptype = wk_promos.get(sku, "NONE")
                is_promo = ptype != "NONE"
                depth, _, unit_weights = PROMO_SPECS[ptype]
                sell_price = round(reg_price * (1.0 - depth), 2)
                units = random.choices([1, 2, 3, 4], weights=unit_weights)[0]
                # Symmetric regular-price boost on permanent regular-price cuts
                rp_fac = reg_price_demand_factor(sku, wk_idx, cl)
                if rp_fac > 1.0 and random.random() < min(0.5, rp_fac - 1.0):
                    units += 1
                if sku in HERO_STOCKOUT_SKUS and day_offset > num_days - 90 and not is_promo:
                    units = random.choices([1, 2, 3, 4], weights=[45, 30, 15, 10])[0]
                sub = round(sell_price * units, 2)
                gm = round(sub - (unit_cost * units), 2)
                basket_total += sub
                line_rows.append((sku, sell_price, units, sub, is_promo, unit_cost, gm, reg_price, ptype))

            basket_total = round(basket_total, 2)
            for sku, sell_price, units, sub, is_promo, unit_cost, gm, reg_price, ptype in line_rows:
                w.writerow([
                    basket_key, ts_str, f"{basket_total:.2f}",
                    sku, f"{sell_price:.2f}", units, f"{sub:.2f}",
                    sid, loyalty_id, "true" if is_promo else "false",
                    f"{unit_cost:.2f}", f"{gm:.2f}",
                    f"{reg_price:.2f}", ptype,
                ])
                total_item_rows += 1

print(f"Wrote {total_item_rows:,} sales item rows across {basket_seq - 1:,} baskets ({num_days} days).")
