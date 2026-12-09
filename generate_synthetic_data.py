
import csv
import random
from datetime import date, timedelta
from pathlib import Path

# -------------------------------------------------
# Configuration
# -------------------------------------------------

START_DATE = date(2026, 11, 1)
NUMBER_OF_DAYS = 30
AVERAGE_DAILY_TRANSACTIONS = 5000
RANDOM_SEED = 42

# Output directory: Banking_MIS_V2/data/inbound
BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / "data" / "inbound"

random.seed(RANDOM_SEED)

# -------------------------------------------------
# Banking transaction characteristics
# -------------------------------------------------

CHANNELS = ["MOBILE", "INTERNET", "BRANCH"]
CHANNEL_WEIGHTS = [0.65, 0.25, 0.10]

TRANSACTION_TYPES = ["UPI", "NEFT", "IMPS"]
TYPE_WEIGHTS = [0.60, 0.25, 0.15]

STATUSES = ["SUCCESS", "FAILED"]

CUSTOMER_IDS = [
    f"CUST{i:05d}" for i in range(1, 15001)
]

COLUMNS = [
    "Transaction_ID",
    "Customer_ID",
    "Transaction_Date",
    "Transaction_Type",
    "Amount",
    "Channel",
    "Status",
]


def generate_transaction(transaction_id, transaction_date):

    channel = random.choices(
        CHANNELS, weights=CHANNEL_WEIGHTS
    )[0]

    transaction_type = random.choices(
        TRANSACTION_TYPES, weights=TYPE_WEIGHTS
    )[0]

    # Approximately 3% failed transactions
    status = random.choices(
        STATUSES, weights=[0.97, 0.03]
    )[0]

    # Skewed transaction amount distribution
    amount = min(
        random.lognormvariate(8.2, 1.0),
        250000
    )

    return {
        "Transaction_ID": transaction_id,
        "Customer_ID": random.choice(CUSTOMER_IDS),
        "Transaction_Date": transaction_date.isoformat(),
        "Transaction_Type": transaction_type,
        "Amount": round(amount, 2),
        "Channel": channel,
        "Status": status,
    }


def generate_daily_files():

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    existing_files = list(
        OUTPUT_DIR.glob("transactions_202611*.csv")
    )

    if existing_files:
        raise FileExistsError(
            "November 2026 transaction files already exist. "
            "Move or remove them before regenerating."
        )

    total_transactions = 0

    for day_number in range(NUMBER_OF_DAYS):

        transaction_date = START_DATE + timedelta(
            days=day_number
        )

        # Daily volume varies around 5,000
        daily_count = round(
            random.gauss(AVERAGE_DAILY_TRANSACTIONS, 900)
        )

        daily_count = max(3500, min(daily_count, 7500))

        filename = (
            f"transactions_{transaction_date:%Y%m%d}.csv"
        )

        file_path = OUTPUT_DIR / filename

        with file_path.open(
            "w", newline="", encoding="utf-8"
        ) as csvfile:

            writer = csv.DictWriter(
                csvfile, fieldnames=COLUMNS
            )

            writer.writeheader()

            for sequence in range(1, daily_count + 1):

                transaction_id = (
                    f"TXN{transaction_date:%Y%m%d}{sequence:06d}"
                )

                transaction = generate_transaction(
                    transaction_id, transaction_date
                )

                writer.writerow(transaction)

        # Create completion marker only after CSV is closed
        marker_path = Path(str(file_path) + ".done")
        marker_path.write_text(
            f"Completed: {transaction_date.isoformat()}\n",
            encoding="utf-8"
        )

        total_transactions += daily_count

        print(
            f"Created {filename}: "
            f"{daily_count:,} transactions"
        )

    print("\n--------------------------------")
    print("SYNTHETIC DATA GENERATION COMPLETE")
    print("--------------------------------")
    print(f"Files generated       : {NUMBER_OF_DAYS}")
    print(f"Completion markers    : {NUMBER_OF_DAYS}")
    print(f"Total transactions    : {total_transactions:,}")
    print(f"Output directory      : {OUTPUT_DIR}")


if __name__ == "__main__":
    generate_daily_files()
