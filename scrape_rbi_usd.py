import os
import re
import sys
import datetime
import pyodbc
from dotenv import load_dotenv
from playwright.sync_api import sync_playwright
from prefect import flow, task

# Load environment variables from .env file
script_dir = os.path.dirname(os.path.abspath(__file__))
dotenv_path = os.path.join(script_dir, ".env")
load_dotenv(dotenv_path)

# Database details
DB_SERVER = os.getenv("DB_SERVER")
DB_NAME = os.getenv("DB_NAME")
DB_UID = os.getenv("DB_UID")
DB_PWD = os.getenv("DB_PWD")

def get_db_connection():
    """Establishes connection to the SQL Server database."""
    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_NAME};"
        f"UID={DB_UID};"
        f"PWD={DB_PWD};"
        "TrustServerCertificate=yes;"
    )
    try:
        conn = pyodbc.connect(conn_str)
        print("Connected to database using ODBC Driver 17.")
        return conn
    except Exception as e:
        print(f"ODBC Driver 17 connection failed: {e}. Trying fallback 'SQL Server' driver...")
        fallback_conn_str = (
            f"DRIVER={{SQL Server}};"
            f"SERVER={DB_SERVER};"
            f"DATABASE={DB_NAME};"
            f"UID={DB_UID};"
            f"PWD={DB_PWD};"
        )
        conn = pyodbc.connect(fallback_conn_str)
        print("Connected to database using fallback 'SQL Server' driver.")
        return conn

@task(name="Insert rates into Database", cache_policy=None)
def insert_rates_task(data):
    """Inserts rates into the TBL_LME_USD database table, checking for duplicates."""
    if not data:
        print("No data to insert.")
        return
        
    conn = get_db_connection()
    cursor = conn.cursor()
    
    inserted_count = 0
    skipped_count = 0
    
    # Target insert query format
    insert_query = """
        INSERT INTO TBL_LME_USD (DATE, USD, CREATED_AT, CREATED_BY, UPDATED_AT, UPDATED_BY)
        VALUES (?, ?, GETDATE(), 'RPA', GETDATE(), 'RPA')
    """
    
    for date_val, usd_val in data:
        # Check if record with this DATE already exists
        cursor.execute("SELECT COUNT(*) FROM TBL_LME_USD WHERE DATE = ?", (date_val,))
        exists = cursor.fetchone()[0] > 0
        
        if not exists:
            cursor.execute(insert_query, (date_val, usd_val))
            print(f"Inserted: Date={date_val}, USD={usd_val}")
            inserted_count += 1
        else:
            print(f"Skipped (already exists): Date={date_val}, USD={usd_val}")
            skipped_count += 1
            
    conn.commit()
    cursor.close()
    conn.close()
    
    print(f"Database sync completed. Inserted: {inserted_count}, Skipped: {skipped_count}.")

@task(name="Scrape RBI USD rates", cache_policy=None)
def scrape_rbi_usd_task(from_date_str: str, to_date_str: str, headless: bool):
    """Navigates to RBI reference rate archive and parses the table rates."""
    extracted_data = []
    
    with sync_playwright() as p:
        print(f"Launching browser (headless={headless})...")
        # Support launching chromium or fallback to firefox (stealth compatible)
        try:
            browser = p.chromium.launch(headless=headless)
            print("Chromium launched successfully.")
        except Exception as e:
            print(f"Chromium launch failed: {e}. Trying Firefox...")
            browser = p.firefox.launch(headless=headless)
            print("Firefox launched successfully.")
            
        context = browser.new_context()
        page = context.new_page()
        
        url = "https://www.rbi.org.in/scripts/ReferenceRateArchive.aspx"
        print(f"Navigating to {url}...")
        page.goto(url, wait_until="domcontentloaded", timeout=60000)
        
        print("Removing 'readonly' attribute from date fields and filling dates...")
        page.locator("#txtFromDate").evaluate("el => el.removeAttribute('readonly')")
        page.locator("#txtFromDate").fill(from_date_str)
        
        page.locator("#txtToDate").evaluate("el => el.removeAttribute('readonly')")
        page.locator("#txtToDate").fill(to_date_str)
        
        print("Checking USD checkbox...")
        page.locator("#chkUSD").click()
        
        print("Clicking GO button...")
        page.locator("#btnSubmit").click()
        
        print("Waiting for page updates / network idle...")
        page.wait_for_load_state("networkidle")
        
        # Locate target tablebg table
        table = page.locator("table.tablebg")
        if table.count() == 0:
            print("Error: Could not find table.tablebg on page.")
            browser.close()
            return []
            
        rows = table.locator("tr").all()
        print(f"Found {len(rows)} table rows. Parsing data...")
        
        # Regex patterns to validate date and rate cells
        date_pattern = re.compile(r'^\d{2}/\d{2}/\d{4}$')
        rate_pattern = re.compile(r'^\d+(\.\d+)?$')
        
        for row in rows:
            cells = row.locator("td").all_inner_texts()
            if len(cells) >= 2:
                date_val = cells[0].strip()
                usd_val = cells[1].strip()
                
                # Verify date matches format DD/MM/YYYY and usd is a valid number
                if date_pattern.match(date_val) and rate_pattern.match(usd_val):
                    extracted_data.append((date_val, usd_val))
                    
        print(f"Extraction finished. Successfully parsed {len(extracted_data)} rates.")
        
        # Short timeout in headed mode before closing
        if not headless:
            page.wait_for_timeout(3000)
            
        browser.close()
        
    return extracted_data

@flow(name="RBI USD Reference Rate Scraping Flow", log_prints=True)
def rbi_usd_scraping_flow(from_date = None, to_date = None, headless = True):
    """Prefect Flow that runs the RBI reference rate automation and database sync."""
    # Calculate previous month's dates if not provided
    if not from_date or not to_date:
        today = datetime.date.today()
        first_day_this_month = today.replace(day=1)
        last_day_last_month = first_day_this_month - datetime.timedelta(days=1)
        first_day_last_month = last_day_last_month.replace(day=1)
        
        calculated_from = first_day_last_month.strftime("%d/%m/%Y")
        calculated_to = last_day_last_month.strftime("%d/%m/%Y")
        
        from_date = from_date or calculated_from
        to_date = to_date or calculated_to
        
    print("--------------------------------------------------")
    print(f"Execution Time: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Scraping Date Range: From {from_date} to {to_date}")
    print(f"Headless Mode: {headless}")
    print("--------------------------------------------------")
    
    # 1. Scrape rates
    extracted_data = scrape_rbi_usd_task(from_date, to_date, headless)
    
    # 2. Sync with database
    if extracted_data:
        insert_rates_task(extracted_data)
    else:
        print("No valid rates extracted from the webpage.")

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--deploy":
        print("Deploying flow to Prefect server...")
        rbi_usd_scraping_flow.from_source(
            source="/app/quark",
            entrypoint="pricol-limited/LME-USD-Extraction/scrape_rbi_usd.py:rbi_usd_scraping_flow"
        ).deploy(
            name="LME USD Extraction",
            work_pool_name="production",
            cron="30 4 1 * *",  # Run at 4:30 AM on the 1st of every month
        )
        print("Deployment completed successfully.")
    else:
        # Default behavior: run flow locally
        # Can toggle headless=False to debug visually
        rbi_usd_scraping_flow(headless=True)
