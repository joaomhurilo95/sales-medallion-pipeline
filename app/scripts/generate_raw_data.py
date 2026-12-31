"""Gera os arquivos de entrada (camada raw) com dados de vendas fictícios e problemas de propósito.

Uso: python app/scripts/generate_raw_data.py
Saída: input_data/customers/customers_2026-12-20.csv
       input_data/orders/orders_2026-12-20.csv
       input_data/orders/orders_2026-12-20_marketplace.json  (mesma entidade, outro formato e outra ordem de colunas)

Tudo é inventado (seed fixa, então o resultado é sempre o mesmo). Os problemas inseridos estão listados em
docs/data-issues.md, para o README mostrar o que cada camada corrige.
"""
import csv, json, random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)
ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "input_data"

FIRST = ["Ana", "Bruno", "Carla", "Diego", "Elisa", "Felipe", "Gabriela", "Henrique", "Isabela", "João", "Karina",
         "Leonardo", "Marina", "Nicolas", "Olivia", "Paulo", "Renata", "Samuel", "Tatiana", "Vinicius"]
LAST = ["Silva", "Souza", "Oliveira", "Pereira", "Costa", "Rodrigues", "Almeida", "Nascimento", "Lima", "Araújo"]
CITIES = [("São Paulo", "SP"), ("Campinas", "SP"), ("Rio de Janeiro", "RJ"), ("Belo Horizonte", "MG"),
          ("Curitiba", "PR"), ("Porto Alegre", "RS"), ("Recife", "PE"), ("Salvador", "BA")]
SEGMENTS = ["Retail", "SMB", "Enterprise"]
PRODUCTS = [  # sku, nome, categoria, preço
    ("SKU-1001", "Notebook Pro 14", "Electronics", 6499.90), ("SKU-1002", "Wireless Mouse", "Electronics", 129.90),
    ("SKU-1003", "Mechanical Keyboard", "Electronics", 459.00), ("SKU-2001", "Office Chair", "Furniture", 1299.00),
    ("SKU-2002", "Standing Desk", "Furniture", 2899.00), ("SKU-3001", "Coffee Beans 1kg", "Grocery", 89.90),
    ("SKU-3002", "Green Tea Box", "Grocery", 34.50), ("SKU-4001", "Running Shoes", "Sports", 549.99),
    ("SKU-4002", "Yoga Mat", "Sports", 149.00), ("SKU-5001", "LED Desk Lamp", "Home", 219.90)]
PAYMENTS = ["credit_card", "pix", "boleto", "debit_card"]
STATUSES = ["delivered", "shipped", "cancelled", "returned", "processing"]
CHANNELS = ["web", "app", "marketplace"]


def fmt_date(d: date, messy: bool) -> str:
    if not messy:
        return d.isoformat()
    return random.choice([d.strftime("%d/%m/%Y"), d.strftime("%Y/%m/%d"), d.strftime("%d-%m-%y"), d.isoformat() + " 00:00:00"])


def customers(n=40):
    rows = []
    for i in range(1, n + 1):
        fn, ln = random.choice(FIRST), random.choice(LAST)
        city, uf = random.choice(CITIES)
        birth = date(1960, 1, 1) + timedelta(days=random.randint(0, 15000))
        signup = date(2023, 1, 1) + timedelta(days=random.randint(0, 1000))
        email = f"{fn.lower()}.{ln.lower()}{i}@example.com".replace("ã", "a").replace("ú", "u").replace("ó", "o")
        r = {"customer_id": f"C{i:04d}", "full_name": f"{fn} {ln}", "email": email,
             "phone": f"(11) 90000-{i:04d}", "birth_date": fmt_date(birth, False), "city": city, "state": uf,
             "signup_date": fmt_date(signup, False), "segment": random.choice(SEGMENTS),
             "is_active": random.choice(["true", "false"])}
        # --- sujeira proposital ---
        if i % 7 == 0: r["full_name"] = "  " + r["full_name"].upper() + " "       # espaços e caixa alta
        if i % 9 == 0: r["email"] = r["email"].replace("@", "")                    # e-mail inválido
        if i % 11 == 0: r["phone"] = ""                                            # nulo
        if i % 5 == 0: r["signup_date"] = fmt_date(signup, True)                   # formatos de data mistos
        if i % 6 == 0: r["state"] = random.choice(["sp", " SP", "São Paulo", "N/A"]) if uf == "SP" else uf.lower()
        if i % 4 == 0: r["is_active"] = random.choice(["Y", "1", "yes", "N", "0", "", "TRUE"])
        if i % 13 == 0: r["segment"] = random.choice(["retail", "ENTERPRISE", None])
        if i == 17: r["birth_date"] = "2031-02-30"                                 # data impossível
        rows.append(r)
    rows.append(dict(rows[2]))                                                     # duplicado exato
    dup = dict(rows[9]); dup["city"] = "Santos"; rows.append(dup)                  # mesmo id, versão mais nova
    return rows


def orders(n=100, n_customers=40):
    rows = []
    for i in range(1, n + 1):
        sku, name, cat, price = random.choice(PRODUCTS)
        d = date(2026, 9, 1) + timedelta(days=random.randint(0, 110))
        qty = random.choice([1, 1, 1, 2, 2, 3, 5])
        disc = random.choice([0, 0, 0, 0.05, 0.1, 0.15])
        r = {"order_id": f"ORD-{20000 + i}", "order_date": fmt_date(d, False),
             "customer_id": f"C{random.randint(1, n_customers):04d}", "product_sku": sku, "product_name": name,
             "category": cat, "quantity": str(qty), "unit_price": f"{price:.2f}", "discount_pct": str(disc),
             "payment_method": random.choice(PAYMENTS), "status": random.choice(STATUSES),
             "channel": random.choice(CHANNELS), "shipping_city": random.choice(CITIES)[0]}
        # --- sujeira proposital ---
        if i % 8 == 0: r["unit_price"] = "R$ " + f"{price:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        if i % 10 == 0: r["order_date"] = fmt_date(d, True)
        if i % 12 == 0: r["quantity"] = random.choice(["-1", "0", "two", ""])      # inválido
        if i % 15 == 0: r["customer_id"] = random.choice(["C9999", "", "c0003"])   # órfão, nulo, caixa errada
        if i % 9 == 0: r["status"] = random.choice(["Delivered", "DELIVERED ", "shiped", "canceled"])
        if i % 14 == 0: r["discount_pct"] = random.choice(["10%", "", "1.5"])      # % como texto, nulo, fora da faixa
        if i % 16 == 0: r["product_name"] = r["product_name"] + "  "
        if i % 19 == 0: r["payment_method"] = None
        rows.append(r)
    rows.append(dict(rows[4]))                                                     # pedido duplicado
    return rows


def main():
    (RAW / "customers").mkdir(parents=True, exist_ok=True)
    (RAW / "orders").mkdir(parents=True, exist_ok=True)
    cust = customers()
    with open(RAW / "customers" / "customers_2026-12-20.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(cust[0].keys())); w.writeheader(); w.writerows(cust)
    ords = orders()
    csv_part, json_part = ords[:80], ords[80:]
    with open(RAW / "orders" / "orders_2026-12-20.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(ords[0].keys())); w.writeheader(); w.writerows(csv_part)
    # entrega do marketplace: JSON, colunas em outra ordem e uma coluna extra que o contrato deve ignorar
    reordered = [{"channel": r["channel"], **{k: v for k, v in reversed(list(r.items())) if k != "channel"},
                  "partner_ref": f"MKT-{random.randint(100000, 999999)}"} for r in json_part]
    (RAW / "orders" / "orders_2026-12-20_marketplace.json").write_text(json.dumps(reordered, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"customers: {len(cust)} linhas | orders: {len(csv_part)} CSV + {len(json_part)} JSON")


if __name__ == "__main__":
    main()
