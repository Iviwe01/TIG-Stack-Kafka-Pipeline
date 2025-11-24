import csv
import random
import time
from datetime import datetime, timedelta

products = [
    "Laptop", "Smartphone", "Tablet", "Headphones", "Keyboard",
    "Mouse", "Monitor", "Webcam", "Speaker", "Charger",
    "USB Cable", "Hard Drive", "SSD", "RAM", "Graphics Card"
]

categories = [
    "Electronics", "Computers", "Accessories", "Audio", "Storage"
]

cities = [
    "New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
    "Philadelphia", "San Antonio", "San Diego", "Dallas", "San Jose"
]

payment_methods = ["Credit Card", "Debit Card", "PayPal", "Cash", "Bank Transfer"]

def generate_transaction():
    transaction_id = random.randint(100000, 999999)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    product = random.choice(products)
    category = random.choice(categories)
    quantity = random.randint(1, 5)
    unit_price = round(random.uniform(10.0, 2000.0), 2)
    total_amount = round(quantity * unit_price, 2)
    customer_id = random.randint(1000, 9999)
    city = random.choice(cities)
    payment_method = random.choice(payment_methods)
    status = random.choices(["completed", "pending", "cancelled"], weights=[85, 10, 5])[0]
    
    return {
        "transaction_id": transaction_id,
        "timestamp": timestamp,
        "product": product,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "customer_id": customer_id,
        "city": city,
        "payment_method": payment_method,
        "status": status
    }

def main():
    filename = "transactions.csv"
    
    with open(filename, 'w', newline='') as f:
        fieldnames = ["transaction_id", "timestamp", "product", "category", "quantity", 
                     "unit_price", "total_amount", "customer_id", "city", "payment_method", "status"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
    
    print(f"Starting transaction generation. Writing to {filename}")
    print("Press Ctrl+C to stop")
    
    try:
        while True:
            transaction = generate_transaction()
            
            with open(filename, 'a', newline='') as f:
                writer = csv.DictWriter(f, fieldnames=transaction.keys())
                writer.writerow(transaction)
            
            print(f"Generated transaction {transaction['transaction_id']} - {transaction['product']} - ${transaction['total_amount']}")
            
            time.sleep(random.uniform(2, 5))
            
    except KeyboardInterrupt:
        print("\nStopped transaction generation")

if __name__ == "__main__":
    main()
