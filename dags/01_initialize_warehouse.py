from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    '01_initialize_warehouse',
    default_args=default_args,
    schedule_interval='@once',
    catchup=False,
    tags=['setup'],
) as dag:

    # SQL to create the schemas and tables
    create_sql = """
    CREATE SCHEMA IF NOT EXISTS stg;
    
    -- 1. STAGING TABLES (Raw data from SQL Server lands here)
    DROP TABLE IF EXISTS stg.Sales_Raw;
    CREATE TABLE stg.Sales_Raw (
        SalesID INT,
        OrderDate DATE,
        CustomerID INT,
        ProductID INT,
        OrderQty INT,
        UnitPrice DECIMAL(18,4),
        LineTotal DECIMAL(18,4),
        TerritoryID INT
    );

    DROP TABLE IF EXISTS stg.Product_Raw;
    CREATE TABLE stg.Product_Raw (
        ProductID INT,
        Name VARCHAR(255),
        ProductNumber VARCHAR(50),
        Color VARCHAR(50),
        StandardCost DECIMAL(18,4),
        ListPrice DECIMAL(18,4)
    );

    DROP TABLE IF EXISTS stg.Customer_Raw;
    CREATE TABLE stg.Customer_Raw (
        CustomerID INT,
        FirstName VARCHAR(100),
        LastName VARCHAR(100),
        TerritoryID INT
    );
    
    DROP TABLE IF EXISTS stg.Territory_Raw;
    CREATE TABLE stg.Territory_Raw (
        TerritoryID INT,
        Name VARCHAR(100),
        CountryRegionCode VARCHAR(10),
        "Group" VARCHAR(100)
    );

    -- 2. DIMENSION TABLES (The Cleaned Star Schema)
    CREATE TABLE IF NOT EXISTS DimProduct (
        ProductKey SERIAL PRIMARY KEY,
        ProductID INT,
        ProductName VARCHAR(255),
        ProductNumber VARCHAR(50),
        Color VARCHAR(50),
        ListPrice DECIMAL(18,4)
    );

    CREATE TABLE IF NOT EXISTS DimCustomer (
        CustomerKey SERIAL PRIMARY KEY,
        CustomerID INT,
        FullName VARCHAR(255),
        TerritoryID INT
    );
    
    CREATE TABLE IF NOT EXISTS DimTerritory (
        TerritoryKey SERIAL PRIMARY KEY,
        TerritoryID INT,
        TerritoryName VARCHAR(100),
        CountryCode VARCHAR(10),
        Region VARCHAR(100)
    );

    -- 3. FACT TABLE
    CREATE TABLE IF NOT EXISTS FactSales (
        SalesKey SERIAL PRIMARY KEY,
        OrderDate DATE,
        CustomerKey INT,
        ProductKey INT,
        TerritoryKey INT,
        OrderQty INT,
        UnitPrice DECIMAL(18,4),
        TotalAmount DECIMAL(18,4)
    );
    """

    create_tables = PostgresOperator(
        task_id='create_tables',
        postgres_conn_id='postgres_default',
        sql=create_sql
    )