import csv
from pathlib import Path
from openpyxl import load_workbook
from docx import Document

DATASET = Path(
    r"C:\Users\manal\Downloads\Pharma.Supply.Chain.Dataset\Pharma.Supply.Chain.Dataset"
)

print("=" * 80)
print("PHARMACEUTICAL SUPPLY CHAIN DATASET INSPECTION")
print("=" * 80)

# 1. Inspect CSV files
print("\n\n========== CSV FILES ==========")

for file in sorted(DATASET.glob("*.csv")):
    print(f"\nFILE: {file.name}")
    print(f"SIZE: {file.stat().st_size / (1024 * 1024):.2f} MB")

    try:
        with file.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, [])
            row_count = sum(1 for _ in reader)

        print(f"RECORD COUNT: {row_count:,}")
        print(f"COLUMN COUNT: {len(header)}")
        print("COLUMNS:")
        for column in header:
            print(f"  - {column}")

    except Exception as e:
        print(f"ERROR: {e}")

# 2. Inspect Excel workbook
print("\n\n========== EXCEL WORKBOOK ==========")

excel_file = DATASET / "Pharma_Supply_Chain_Source_Data.xlsx"

if excel_file.exists():
    try:
        workbook = load_workbook(
            excel_file,
            read_only=True,
            data_only=True
        )

        print("WORKSHEETS:")
        for sheet in workbook.worksheets:
            print(f"\nSHEET: {sheet.title}")
            print(f"ROWS: {sheet.max_row}")
            print(f"COLUMNS: {sheet.max_column}")

            first_row = next(
                sheet.iter_rows(min_row=1, max_row=1, values_only=True),
                ()
            )
            print("FIRST ROW / HEADERS:")
            for value in first_row:
                print(f"  - {value}")

        workbook.close()

    except Exception as e:
        print(f"EXCEL ERROR: {e}")
else:
    print("Excel workbook not found.")

# 3. Inspect Word relationship guide
print("\n\n========== WORD DOCUMENTATION ==========")

docx_file = DATASET / "Pharma Supply Chain Dataset Guide and Relationship Mapping.docx"

if docx_file.exists():
    try:
        document = Document(docx_file)

        for paragraph in document.paragraphs:
            text = paragraph.text.strip()
            if text:
                print(text)

        for table_number, table in enumerate(document.tables, start=1):
            print(f"\nTABLE {table_number}:")
            for row in table.rows:
                print(" | ".join(cell.text.strip() for cell in row.cells))

    except Exception as e:
        print(f"WORD DOCUMENT ERROR: {e}")
else:
    print("Word guide not found.")

print("\n\n========== INSPECTION COMPLETE ==========")
