import json
import logging
import pandas as pd
import pyarrow
from pathlib import Path
from typing import Dict, List, Any

# --- Step 1: Setup Logging and Configuration ---

# Configure basic logging to print messages to the console
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# Define file paths
# Assumes the script is in the same directory as the data files
SOURCE_DATA_BLOCK = Path('data_blocks.json')
SOURCE_FAMILY_TREE = Path('family_tree.json')
OUTPUT_DIR = Path('output_parquet')

# --- Step 2: Safe Data Extraction with Helper Function ---

def get_nested(data: Dict, path: List[str], default: Any = None) -> Any:
    """
    Safely access a nested value in a dictionary.
    Handles missing keys and non-dictionary objects gracefully.
    
    Example: get_nested(data, ['primaryAddress', 'addressCountry', 'name'])
    """
    for key in path:
        try:
            data = data[key]
        except (KeyError, TypeError, IndexError):
            return default
    return data

# --- Step 3: Processing Logic, Extracting DataFrames from JSON ---

def process_family_tree(data: Dict) -> Dict[str, pd.DataFrame]:
    """
    Processes the family_tree.json data and extracts multiple DataFrames
    based on the target schema. This file primarily builds the hierarchy and
    the initial list of companies.
    """
    logging.info("Processing family_tree.json...")
    
    family_members = get_nested(data, ['familyTreeMembers'], [])
    if not family_members:
        logging.warning("No family tree members found in the source file.")
        return {}

    # Lists to hold records for each table
    companies_records = []
    addresses_records = []
    company_names_records = []
    company_roles_records = []
    # --- For Lookup Tables ---
    family_tree_roles_records = set() # Use a set to store unique roles

    for member in family_members:
        duns = member.get('duns')
        if not duns:
            continue  # Skip members without a DUNS number

        # --- Table: companies (initial creation) ---
        companies_records.append({
            'duns': duns,
            'primary_name': get_nested(member, ['primaryName']),
            'start_date': get_nested(member, ['startDate']),
            'hierarchy_level': get_nested(member, ['corporateLinkage', 'hierarchyLevel']),
            'parent_duns': get_nested(member, ['corporateLinkage', 'parent', 'duns']),
            'global_ultimate_duns': get_nested(data, ['globalUltimateDuns']),
            'domestic_ultimate_duns': get_nested(member, ['corporateLinkage', 'domesticUltimate', 'duns']),
            'country_iso_alpha2_code': get_nested(member, ['primaryAddress', 'addressCountry', 'isoAlpha2Code']),
        })

        # --- Table: addresses ---
        addr = member.get('primaryAddress', {})
        if addr:
            addresses_records.append({
                'company_duns': duns,
                'address_type': 'Primary',
                'street_line1': get_nested(addr, ['streetAddress', 'line1']),
                'locality_name': get_nested(addr, ['addressLocality', 'name']),
                'county_name': get_nested(addr, ['addressCounty', 'name']),
                'postal_code': get_nested(addr, ['postalCode']),
                'country_iso_alpha2_code': get_nested(addr, ['addressCountry', 'isoAlpha2Code']),
                'region_name': get_nested(addr, ['addressRegion', 'name']),
            })

        # --- Table: company_names (for Trade Styles) ---
        for name in get_nested(member, ['tradeStyleNames'], []):
            company_names_records.append({
                'company_duns': duns,
                'name': name.get('name'),
                'name_type': 'Trade Style',
                'priority': name.get('priority')
            })

        # --- Table: company_role_assignments ---
        for role in get_nested(member, ['corporateLinkage', 'familytreeRolesPlayed'], []):
            role_code = role.get('dnbCode')
            if role_code:
                company_roles_records.append({
                    'company_duns': duns,
                    'role_dnb_code': role_code
                })
                # --- Table: family_tree_roles (Lookup Table) ---
                family_tree_roles_records.add((role_code, role.get('description')))

    # --- Convert lists to DataFrames ---
    dataframes = {
        "companies": pd.DataFrame(companies_records),
        "addresses": pd.DataFrame(addresses_records),
        "company_names": pd.DataFrame(company_names_records),
        "company_role_assignments": pd.DataFrame(company_roles_records),
        "family_tree_roles": pd.DataFrame(list(family_tree_roles_records), columns=['dnb_code', 'description'])
    }
    
    # Add surrogate keys to tables that need them
    dataframes["addresses"].reset_index(inplace=True)
    dataframes["addresses"].rename(columns={'index': 'id'}, inplace=True)
    dataframes["company_names"].reset_index(inplace=True)
    dataframes["company_names"].rename(columns={'index': 'id'}, inplace=True)
    
    logging.info(f"Extracted {len(dataframes['companies'])} companies from family tree.")
    return dataframes

def process_data_block(data: Dict) -> Dict[str, pd.DataFrame]:
    """
    Processes the data_block.json file for a single company's details.
    This function creates DataFrames for the detailed enrichment tables.
    """
    logging.info("Processing data_block.json...")
    duns = data.get('duns')
    if not duns:
        logging.error("No DUNS number found in data_block.json, cannot process.")
        return {}
        
    # --- Prepare lists for all relevant tables ---
    company_enrichment_records = []
    addresses_records = []
    company_contacts_records = []
    company_industry_codes_records = []
    stock_listings_records = []
    company_reg_numbers_records = []
    company_status_records = []
    employee_counts_records = []
    financial_statements_records = []
    # --- Lookup Table Sets (for deduplication) ---
    dnb_codes = set()
    industry_systems = set()

    # --- Table: companies (enrichment data) ---
    # Collected separately to be merged later
    company_enrichment_records.append({
        'duns': duns,
        'registered_name': get_nested(data, ['registeredName']),
        'incorporated_date': get_nested(data, ['incorporatedDate']),
        'control_ownership_date': get_nested(data, ['controlOwnershipDate']),
        'fiscal_year_end': get_nested(data, ['fiscalYearEnd']),
        'is_standalone': get_nested(data, ['isStandalone']),
        'legal_entity_identifier': get_nested(data, ['legalEntityIdentifier']),
        'default_currency': get_nested(data, ['defaultCurrency']),
        'business_entity_type_dnb_code': get_nested(data, ['businessEntityType', 'dnbCode']),
        'legal_form_dnb_code': get_nested(data, ['legalForm', 'dnbCode']),
    })
    dnb_codes.add((get_nested(data, ['businessEntityType', 'dnbCode']), get_nested(data, ['businessEntityType', 'description']), 'EntityType'))
    dnb_codes.add((get_nested(data, ['legalForm', 'dnbCode']), get_nested(data, ['legalForm', 'description']), 'LegalForm'))

    # --- Table: addresses (for Mailing and Registered) ---
    for addr_type, addr_path in [('Mailing', ['mailingAddress']), ('Registered', ['registeredAddress'])]:
        addr = get_nested(data, addr_path)
        if addr:
            addresses_records.append({
                'company_duns': duns, 'address_type': addr_type,
                'street_line1': get_nested(addr, ['streetAddress', 'line1']),
                'locality_name': get_nested(addr, ['addressLocality', 'name']),
                'county_name': get_nested(addr, ['addressCounty', 'name']),
                'postal_code': get_nested(addr, ['postalCode']),
                'country_iso_alpha2_code': get_nested(addr, ['addressCountry', 'isoAlpha2Code']),
                'latitude': get_nested(data, ['primaryAddress','latitude']),
                'longitude': get_nested(data, ['primaryAddress','longitude']),
            })
            
    # --- Table: company_contacts ---
    for telephone in get_nested(data, ['telephone'], []):
        company_contacts_records.append({'company_duns': duns, 'contact_type': 'Telephone', 'value': telephone.get('telephoneNumber'), 'isd_code': telephone.get('isdCode')})
    for website in get_nested(data, ['websiteAddress'], []):
        company_contacts_records.append({'company_duns': duns, 'contact_type': 'Website', 'value': website.get('url')})
    if get_nested(data, ['email']):
        company_contacts_records.append({'company_duns': duns, 'contact_type': 'Email', 'value': get_nested(data, ['email','address'])})

    # --- Table: company_industry_codes ---
    primary_code = get_nested(data, ['primaryIndustryCode', 'usSicV4'])
    for code in get_nested(data, ['industryCodes'], []):
        is_primary = True if code.get('code') == primary_code else False
        company_industry_codes_records.append({
            'company_duns': duns, 'industry_code': code.get('code'),
            'system_dnb_code': code.get('typeDnBCode'), 'description': code.get('description'),
            'priority': code.get('priority'), 'is_primary': is_primary
        })
        industry_systems.add((code.get('typeDnBCode'), code.get('typeDescription')))
        
    # --- Table: stock_listings ---
    for listing in get_nested(data, ['stockExchanges'], []):
        stock_listings_records.append({
            'company_duns': duns, 'ticker_name': listing.get('tickerName'),
            'exchange_name': get_nested(listing, ['exchangeName', 'description']),
            'exchange_country_iso_code': get_nested(listing, ['exchangeCountry', 'isoAlpha2Code']),
            'is_primary': listing.get('isPrimary')
        })

    # --- Table: company_registration_numbers ---
    for reg in get_nested(data, ['registrationNumbers'], []):
        company_reg_numbers_records.append({
            'company_duns': duns, 'registration_number': reg.get('registrationNumber'),
            'type_dnb_code': reg.get('typeDnBCode'),
            'registration_location': get_nested(reg, ['registrationLocation','addressRegion','name'])
        })
        dnb_codes.add((reg.get('typeDnBCode'), reg.get('typeDescription'), 'RegistrationType'))
        
    # --- Table: company_status ---
    duns_status = get_nested(data, ['dunsControlStatus'], {})
    company_status_records.append({
        'company_duns': duns,
        'operating_status_dnb_code': get_nested(duns_status, ['operatingStatus', 'dnbCode']),
        'is_marketable': duns_status.get('isMarketable'),
        'is_mail_undeliverable': duns_status.get('isMailUndeliverable'),
        'is_telephone_disconnected': duns_status.get('isTelephoneDisconnected'),
        'is_delisted': duns_status.get('isDelisted'),
        'is_small_business': data.get('isSmallBusiness'),
        'is_fortune_1000': data.get('isFortune1000Listed'),
        'is_forbes_largest_private': data.get('isForbesLargestPrivateCompaniesListed'),
        'is_importer': data.get('isImporter'),
        'is_exporter': data.get('isExporter'),
    })
    dnb_codes.add((get_nested(duns_status, ['operatingStatus', 'dnbCode']), get_nested(duns_status, ['operatingStatus', 'description']), 'OperatingStatus'))

    # --- Table: employee_counts ---
    for emp_count in get_nested(data, ['numberOfEmployees'], []):
        employee_counts_records.append({
            'company_duns': duns, 'figures_date': emp_count.get('employeeFiguresDate'),
            'value': emp_count.get('value'),
            'information_scope_dnb_code': emp_count.get('informationScopeDnBCode'),
            'reliability_dnb_code': emp_count.get('reliabilityDnBCode')
        })
        dnb_codes.add((emp_count.get('informationScopeDnBCode'), emp_count.get('informationScopeDescription'), 'InformationScope'))
        dnb_codes.add((emp_count.get('reliabilityDnBCode'), emp_count.get('reliabilityDescription'), 'Reliability'))

    # --- Table: financial_statements ---
    fin_overview = get_nested(data, ['latestFiscalFinancials', 'overview'], {})
    if fin_overview:
        latest_fin = get_nested(data, ['latestFiscalFinancials'], {})
        financial_statements_records.append({
            'company_duns': duns,
            'statement_to_date': latest_fin.get('financialStatementToDate'),
            'currency': latest_fin.get('currency'),
            'is_audited': latest_fin.get('isAudited'),
            'is_fiscal': latest_fin.get('isFiscal'),
            'total_assets': fin_overview.get('totalAssets'),
            'total_liabilities': fin_overview.get('totalLiabilities'),
            'net_worth': fin_overview.get('netWorth'),
            'sales_revenue': fin_overview.get('salesRevenue'),
            'gross_profit': fin_overview.get('grossProfit'),
        })

    # --- Convert all lists to DataFrames ---
    dataframes = {
        "company_enrichment": pd.DataFrame(company_enrichment_records),
        "addresses": pd.DataFrame(addresses_records),
        "company_contacts": pd.DataFrame(company_contacts_records),
        "company_industry_codes": pd.DataFrame(company_industry_codes_records),
        "stock_listings": pd.DataFrame(stock_listings_records),
        "company_registration_numbers": pd.DataFrame(company_reg_numbers_records),
        "company_status": pd.DataFrame(company_status_records),
        "employee_counts": pd.DataFrame(employee_counts_records),
        "financial_statements": pd.DataFrame(financial_statements_records),
        "dnb_codes": pd.DataFrame([c for c in dnb_codes if c[0] is not None], columns=['dnb_code', 'description', 'code_type']),
        "industry_code_systems": pd.DataFrame(list(industry_systems), columns=['system_dnb_code', 'description'])
    }
    
    # --- Add surrogate keys where needed ---
    for table in ['company_contacts', 'stock_listings', 'company_registration_numbers', 'employee_counts', 'financial_statements']:
        if not dataframes[table].empty:
            dataframes[table] = dataframes[table].reset_index().rename(columns={'index': 'id'})

    if not dataframes['addresses'].empty:
        dataframes['addresses'] = dataframes['addresses'].reset_index().rename(columns={'index': 'id'})
            
    logging.info(f"Extracted detailed enrichment data for DUNS {duns}.")
    return dataframes

# --- Step 4: Data Quality Checks ---

def run_data_quality_checks(dataframes: Dict[str, pd.DataFrame]):
    """
    Performs a series of data quality checks on the transformed DataFrames.
    """
    logging.info("Running data quality checks...")
    all_checks_passed = True
    
    # --- Check 1: Primary Key Uniqueness & Not Null ---
    # Example for 'companies' table where 'duns' is the PK
    if 'companies' in dataframes:
        df_companies = dataframes['companies']
        pk_col = 'duns'
        if df_companies[pk_col].isnull().any():
            logging.error(f"DQ CHECK FAILED: Primary key '{pk_col}' in 'companies' has null values.")
            all_checks_passed = False
        if not df_companies[pk_col].is_unique:
            logging.error(f"DQ CHECK FAILED: Primary key '{pk_col}' in 'companies' has duplicate values.")
            all_checks_passed = False
    
    # --- Check 2: Referential Integrity ---
    # Example: All 'company_duns' in 'addresses' must exist in 'companies'
    if 'companies' in dataframes and 'addresses' in dataframes:
        df_companies = dataframes['companies']
        df_addresses = dataframes['addresses']
        
        valid_duns = set(df_companies['duns'])
        orphan_addresses = df_addresses[~df_addresses['company_duns'].isin(valid_duns)]
        
        if not orphan_addresses.empty:
            logging.warning(f"DQ CHECK WARNING: Found {len(orphan_addresses)} addresses with no matching company.")
            # Depending on business rules, this could be an error
            # all_checks_passed = False
            
    if all_checks_passed:
        logging.info("All data quality checks passed successfully.")
    else:
        logging.error("One or more data quality checks failed. See logs above.")
        # raise ValueError("Data quality checks failed.")

# --- Step 5: Main Orchestration Function ---

if __name__ == "__main__":
    logging.info("Starting data processing pipeline...")
    
    # Create the output directory if it doesn't exist
    OUTPUT_DIR.mkdir(exist_ok=True)

    for company in ["companyA", "companyB", "companyC"]:
        logging.info(f"Processing data for {company}...")
        (OUTPUT_DIR / company).mkdir(exist_ok=True)
    
        # --- EXTRACTION ---
        try:
            with open(Path(f"{company}/{SOURCE_FAMILY_TREE}"), 'r') as f:
                family_tree_data = json.load(f)
            with open(Path(f"{company}/{SOURCE_DATA_BLOCK}"), 'r') as f:
                data_block_data = json.load(f)
        except FileNotFoundError as e:
            logging.error(f"Source file not found: {e}")
        except json.JSONDecodeError as e:
            logging.error(f"Error decoding JSON: {e}")

        # --- TRANSFORMATION ---
        # Process each source file
        tree_dfs = process_family_tree(family_tree_data)
        block_dfs = process_data_block(data_block_data)

        # Combine the dictionaries of DataFrames
        all_dataframes = tree_dfs.copy()

        for table_name, df_block in block_dfs.items():
            if table_name in all_dataframes:
                # If the table exists in both, concatenate them (stack rows)
                logging.info(f"Combining data for table: '{table_name}'")
                df_tree = all_dataframes[table_name]
                all_dataframes[table_name] = pd.concat([df_tree, df_block], ignore_index=True)
            elif table_name == 'company_enrichment':
                # Special case: Merge enrichment data into the main companies table
                logging.info("Merging enrichment data into 'companies' table...")
                all_dataframes['companies'] = pd.merge(
                    all_dataframes['companies'], 
                    df_block, 
                    on='duns', 
                    how='left' # Keep all companies from tree, enrich if data exists
                )
            else:
                # If the table is new, just add it
                all_dataframes[table_name] = df_block

        # --- DATA QUALITY & VALIDATION ---
        run_data_quality_checks(all_dataframes)

        # --- LOADING ---
        logging.info(f"Saving transformed {company} data to Parquet files in '{OUTPUT_DIR}'...")
        for table_name, df in all_dataframes.items():
            if not df.empty:
                output_path = OUTPUT_DIR/f"{company}/{table_name}.parquet"
                try:
                    df.to_parquet(output_path, index=False)
                    logging.info(f"  -> Successfully saved {table_name}.parquet")
                except Exception as e:
                    logging.error(f"  -> FAILED to save {table_name}.parquet. Error: {e}")
            else:
                logging.warning(f"  -> Skipping empty table: {table_name}")
                
    logging.info("Data processing pipeline finished successfully.")