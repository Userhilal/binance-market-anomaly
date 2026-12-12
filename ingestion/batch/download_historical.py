
import hashlib
import re
import urllib.request
import zipfile

from pathlib import Path


# ==========================================
# CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BASE_URL = (
    "https://data.binance.vision/data/spot/monthly/klines"
)

SYMBOLS = ["BTCUSDT", "ETHUSDT"]
INTERVAL = "1m"

START_YEAR = 2025
START_MONTH = 12

TOTAL_MONTHS = 12

OUTPUT_ROOT = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "binance"
    / "spot"
    / "klines"
    / INTERVAL
    / "monthly"
)


# ==========================================
# DOWNLOAD
# ==========================================

def download_file(url, destination):

    destination.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    request = urllib.request.Request(
        url,
        headers={"User-Agent": "Binance-Market-Project/1.0"}
    )

    with urllib.request.urlopen(
        request,
        timeout=60
    ) as response:

        with destination.open("wb") as output:

            while True:

                chunk = response.read(1024 * 1024)

                if not chunk:
                    break

                output.write(chunk)

    return destination


# ==========================================
# SHA256 VERIFICATION
# ==========================================

def calculate_sha256(file_path):

    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):

            sha256.update(chunk)

    return sha256.hexdigest()


def verify_checksum(zip_path, checksum_path):

    content = checksum_path.read_text(
        encoding="utf-8"
    ).strip()

    match = re.match(
        r"^([a-fA-F0-9]{64})(?:\s+.*)?$",
        content
    )

    if not match:
        raise ValueError(
            f"Invalid checksum format: {checksum_path}"
        )

    expected = match.group(1).lower()

    actual = calculate_sha256(zip_path).lower()

    if actual != expected:

        raise ValueError(
            f"SHA256 mismatch: {zip_path.name}"
        )

    return actual


# ==========================================
# MONTH GENERATOR
# ==========================================

def generate_months():

    year = START_YEAR
    month = START_MONTH

    for _ in range(TOTAL_MONTHS):

        yield f"{year}-{month:02d}"

        month += 1

        if month > 12:
            month = 1
            year += 1


# ==========================================
# DOWNLOAD ONE ARCHIVE
# ==========================================

def process_archive(symbol, period):

    filename = f"{symbol}-{INTERVAL}-{period}.zip"

    zip_url = (
        f"{BASE_URL}/{symbol}/{INTERVAL}/{filename}"
    )

    checksum_url = f"{zip_url}.CHECKSUM"

    destination = (
        OUTPUT_ROOT
        / period
        / symbol
    )

    zip_path = destination / filename

    checksum_path = destination / f"{filename}.CHECKSUM"

    print(f"\nProcessing {symbol} | {period}")

    # Download original archive
    if not zip_path.exists():

        print("Downloading ZIP...")

        download_file(zip_url, zip_path)

    else:

        print("ZIP already exists.")

    # Download checksum
    if not checksum_path.exists():

        print("Downloading CHECKSUM...")

        download_file(checksum_url, checksum_path)

    else:

        print("CHECKSUM already exists.")

    # Verify integrity
    print("Verifying SHA256...")

    sha256 = verify_checksum(
        zip_path,
        checksum_path
    )

    print(f"SHA256 VERIFIED: {sha256}")

    # Extract only after successful verification
    with zipfile.ZipFile(zip_path, "r") as archive:

        csv_files = [
            name
            for name in archive.namelist()
            if name.endswith(".csv")
            and "/" not in name
            and "\\" not in name
        ]

        if len(csv_files) != 1:

            raise ValueError(
                f"Expected one CSV in {filename}, "
                f"found {len(csv_files)}"
            )

        csv_name = csv_files[0]

        csv_path = destination / csv_name

        if not csv_path.exists():

            print("Extracting CSV...")

            archive.extract(
                csv_name,
                destination
            )

        else:

            print("CSV already extracted.")

    print(f"SUCCESS: {symbol} {period}")

    return {
        "symbol": symbol,
        "period": period,
        "sha256": sha256,
        "zip_bytes": zip_path.stat().st_size,
        "csv_bytes": csv_path.stat().st_size,
        "status": "VERIFIED"
    }


# ==========================================
# MAIN
# ==========================================

def main():

    results = []

    print("=" * 60)
    print("BINANCE HISTORICAL DATA COLLECTION")
    print("Spot | Klines | 1m")
    print("December 2025 - November 2026")
    print("=" * 60)

    for symbol in SYMBOLS:

        for period in generate_months():

            result = process_archive(
                symbol,
                period
            )

            results.append(result)

    if len(results) != 24:

        raise RuntimeError(
            f"Expected 24 archives, got {len(results)}"
        )

    if not all(
        result["status"] == "VERIFIED"
        for result in results
    ):

        raise RuntimeError(
            "Some archives failed verification."
        )

    total_zip = sum(
        item["zip_bytes"]
        for item in results
    )

    total_csv = sum(
        item["csv_bytes"]
        for item in results
    )

    print("\n" + "=" * 60)
    print("COLLECTION SUMMARY")
    print("=" * 60)

    print(f"Verified archives: {len(results)}/24")

    print(
        f"Total ZIP size: {total_zip / 1024 / 1024:.2f} MB"
    )

    print(
        f"Total CSV size: {total_csv / 1024 / 1024:.2f} MB"
    )

    print("\nALL_ARCHIVES_SHA256_VERIFIED")
    print("HISTORICAL_DOWNLOAD_COMPLETED")


if __name__ == "__main__":
    main()
