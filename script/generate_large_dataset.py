"""Generate larger datasets for benchmarking."""
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path
from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)


def generate_clients_large(n_clients: int, output_path: Path) -> list[int]:
    """
    Generate fake client data at scale.
    
    Args:
        n_clients: Number of clients to generate
        output_path: Path to save the CSV file
    
    Returns:
        List of client IDs
    """
    countries = ["France", "Germany", "Spain", "Italy", "Belgium", 
                 "Netherlands", "Switzerland", "UK", "Canada", "USA",
                 "Poland", "Portugal", "Austria", "Sweden", "Norway"]
    
    clients = []
    client_ids = []
    
    print(f"Generating {n_clients} clients...")
    
    for i in range(1, n_clients + 1):
        if i % 10000 == 0:
            print(f"  {i}/{n_clients} clients generated...")
        
        date_inscription = fake.date_between(start_date="-5y", end_date="-1d")
        clients.append({
            "id_client": i,
            "nom": fake.name(),
            "email": fake.email(),
            "date_inscription": date_inscription.strftime("%Y-%m-%d"),
            "pays": random.choice(countries)
        })
        client_ids.append(i)
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_client", "nom", "email", "date_inscription", "pays"])
        writer.writeheader()
        writer.writerows(clients)
    
    print(f"✓ Generated {n_clients} clients in {output_path}")
    return client_ids


def generate_achats_large(client_ids: list[int], achats_per_client_avg: int, output_path: Path):
    """
    Generate fake purchase data at scale.
    
    Args:
        client_ids: List of client IDs
        achats_per_client_avg: Average number of purchases per client
        output_path: Path to save the CSV file
    """
    products = [
        "Laptop", "Phone", "Tablet", "Headphones", "Monitor", 
        "Keyboard", "Mouse", "Webcam", "Speaker", "Charger",
        "USB Cable", "Hard Drive", "SSD", "RAM", "Graphics Card",
        "Microphone", "Camera", "Printer", "Scanner", "Router",
        "Switch", "Modem", "Dock", "Case", "Stand"
    ]
    
    achats = []
    achat_id = 1
    
    print(f"Generating purchases ({achats_per_client_avg} avg per client)...")
    
    for idx, client_id in enumerate(client_ids):
        if idx % 10000 == 0 and idx > 0:
            print(f"  Processed {idx}/{len(client_ids)} clients ({achat_id} achats)...")
        
        # Random number of purchases per client (Poisson-like distribution)
        nb_achats = max(1, int(random.gauss(achats_per_client_avg, achats_per_client_avg / 2)))
        nb_achats = min(nb_achats, achats_per_client_avg * 3)  # Cap outliers
        
        for _ in range(nb_achats):
            date_achat = fake.date_between(start_date="-3y", end_date="-1d")
            achats.append({
                "id_achat": achat_id,
                "client_id": client_id,
                "date_achat": date_achat.strftime("%Y-%m-%d"),
                "montant_achat": round(random.uniform(5.0, 2000.0), 2),
                "produit": random.choice(products)
            })
            achat_id += 1
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_achat", "client_id", "date_achat", "montant_achat", "produit"])
        writer.writeheader()
        writer.writerows(achats)
    
    print(f"✓ Generated {len(achats)} achats in {output_path}")


if __name__ == "__main__":
    output_dir = Path(__file__).parent.parent / "data" / "sources"
    
    print("\n" + "="*60)
    print("LARGE DATASET GENERATOR FOR BENCHMARKING")
    print("="*60 + "\n")
    
    # Generate different dataset sizes for testing
    presets = {
        "small": (1_500, 1),       # 1.5k clients, ~1.5k achats
        "medium": (10_000, 5),     # 10k clients, ~50k achats
        "large": (50_000, 10),     # 50k clients, ~500k achats
        "xlarge": (100_000, 15),   # 100k clients, ~1.5M achats
    }
    
    print("Available presets:")
    for name, (clients, achats) in presets.items():
        print(f"  {name}: {clients:,} clients, ~{clients * achats:,} achats")
    
    preset_choice = input("\nChoose preset (small/medium/large/xlarge) [medium]: ").strip().lower() or "medium"
    
    if preset_choice not in presets:
        print(f"Unknown preset '{preset_choice}', using 'medium'")
        preset_choice = "medium"
    
    n_clients, achats_per_client = presets[preset_choice]
    
    print(f"\nGenerating '{preset_choice}' dataset...")
    print(f"  Clients: {n_clients:,}")
    print(f"  Avg achats/client: {achats_per_client}")
    print(f"  Estimated total achats: ~{n_clients * achats_per_client:,}\n")
    
    # Generate data
    client_ids = generate_clients_large(
        n_clients=n_clients,
        output_path=output_dir / "clients.csv"
    )
    
    generate_achats_large(
        client_ids=client_ids,
        achats_per_client_avg=achats_per_client,
        output_path=output_dir / "achats.csv"
    )
    
    print("\n✅ Dataset generation complete!")
    print(f"📁 Files saved in: {output_dir}")
