from airflow import DAG
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

# --- PYTHON FUNCTIONS TO HANDLE DATA MOVEMENT ---

def extract_load_sql_to_postgres(sql_query, target_table, **kwargs):
    # 1. Connect to Source (SQL Server)
    mssql_hook = MsSqlHook(mssql_conn_id='mssql_default')
    records = mssql_hook.get_records(sql=sql_query)
    print(f"Extracted {len(records)} rows from SQL Server.")

    # 2. Connect to Destination (Postgres)
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # 3. Insert Data
    cursor.execute(f"TRUNCATE TABLE {target_table};") # Clear old data
    
    # Generate the INSERT statement dynamically based on columns
    placeholders = ",".join(["%s"] * len(records[0]))
    insert_query = f"INSERT INTO {target_table} VALUES ({placeholders})"
    
    cursor.executemany(insert_query, records)
    conn.commit()
    print(f"Loaded {len(records)} rows into {target_table}.")


# --- THE DAG DEFINITION ---

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
}

with DAG('02_adventureworks_etl', default_args=default_args, schedule_interval='@daily', catchup=False) as dag:

    # 1. EXTRACT AND LOAD (STAGING)
    
    task_load_products = PythonOperator(
        task_id='load_products_raw',
        python_callable=extract_load_sql_to_postgres,
        op_kwargs={
            'sql_query': "SELECT ProductID, Name, ProductNumber, Color, StandardCost, ListPrice FROM Production.Product",
            'target_table': 'stg.Product_Raw'
        }
    )

    task_load_sales = PythonOperator(
        task_id='load_sales_raw',
        python_callable=extract_load_sql_to_postgres,
        op_kwargs={
            # Joining Header and Detail to get a flat sales table
            'sql_query': """
                SELECT h.SalesOrderID, h.OrderDate, h.CustomerID, d.ProductID, d.OrderQty, d.UnitPrice, d.LineTotal, h.TerritoryID
                FROM Sales.SalesOrderHeader h
                JOIN Sales.SalesOrderDetail d ON h.SalesOrderID = d.SalesOrderID
                WHERE h.OrderDate >= '2013-01-01' -- Getting a smaller slice of data
            """,
            'target_table': 'stg.Sales_Raw'
        }
    )
    
    task_load_customers = PythonOperator(
        task_id='load_customers_raw',
        python_callable=extract_load_sql_to_postgres,
        op_kwargs={
            'sql_query': """
                SELECT c.CustomerID, p.FirstName, p.LastName, c.TerritoryID
                FROM Sales.Customer c
                JOIN Person.Person p ON c.PersonID = p.BusinessEntityID
            """,
            'target_table': 'stg.Customer_Raw'
        }
    )

    task_load_territories = PythonOperator(
        task_id='load_territories_raw',
        python_callable=extract_load_sql_to_postgres,
        op_kwargs={
            'sql_query': 'SELECT TerritoryID, Name, CountryRegionCode, "Group" FROM Sales.SalesTerritory',
            'target_table': 'stg.Territory_Raw'
        }
    )

    # 2. TRANSFORM AND LOAD (DIMENSIONS & FACT)

    transform_dim_product = PostgresOperator(
        task_id='transform_dim_product',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE DimProduct CASCADE;
            INSERT INTO DimProduct (ProductID, ProductName, ProductNumber, Color, ListPrice)
            SELECT ProductID, Name, ProductNumber, Color, ListPrice FROM stg.Product_Raw;
        """
    )
    
    transform_dim_customer = PostgresOperator(
        task_id='transform_dim_customer',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE DimCustomer CASCADE;
            INSERT INTO DimCustomer (CustomerID, FullName, TerritoryID)
            SELECT CustomerID, CONCAT(FirstName, ' ', LastName), TerritoryID FROM stg.Customer_Raw;
        """
    )
    
    transform_dim_territory = PostgresOperator(
        task_id='transform_dim_territory',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE DimTerritory CASCADE;
            INSERT INTO DimTerritory (TerritoryID, TerritoryName, CountryCode, Region)
            SELECT TerritoryID, Name, CountryRegionCode, "Group" FROM stg.Territory_Raw;
        """
    )

    transform_fact_sales = PostgresOperator(
        task_id='transform_fact_sales',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE FactSales;
            INSERT INTO FactSales (OrderDate, CustomerKey, ProductKey, TerritoryKey, OrderQty, UnitPrice, TotalAmount)
            SELECT 
                s.OrderDate,
                c.CustomerKey,
                p.ProductKey,
                t.TerritoryKey,
                s.OrderQty,
                s.UnitPrice,
                s.LineTotal
            FROM stg.Sales_Raw s
            LEFT JOIN DimCustomer c ON s.CustomerID = c.CustomerID
            LEFT JOIN DimProduct p ON s.ProductID = p.ProductID
            LEFT JOIN DimTerritory t ON s.TerritoryID = t.TerritoryID;
        """
    )

    # 3. SET DEPENDENCIES (The Order of Operations)
    
    # Extract Raw Data first
    [task_load_products, task_load_customers, task_load_sales, task_load_territories]
    
    # Then load Dimensions
    task_load_products >> transform_dim_product
    task_load_customers >> transform_dim_customer
    task_load_territories >> transform_dim_territory
    
    # Finally, load the Fact table (Wait for Dims and Sales Data)
    [transform_dim_product, transform_dim_customer, transform_dim_territory, task_load_sales] >> transform_fact_sales