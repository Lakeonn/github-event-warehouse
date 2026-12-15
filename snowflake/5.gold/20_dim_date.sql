USE ROLE ACCOUNTADMIN; 

USE WAREHOUSE GHE_WH; 

--USE DATABASE DEV1; 

USE SCHEMA GOLD;


CREATE OR REPLACE PROCEDURE GOLD.SP_CREATE_DIM_DATE()
RETURNS STRING
LANGUAGE SQL
AS
$$

BEGIN

    CREATE TABLE IF NOT EXISTS GOLD.DIM_DATE
    (
        DATE_KEY NUMBER NOT NULL,
        FULL_DATE DATE,

        YEAR NUMBER,
        QUARTER NUMBER,

        MONTH NUMBER,
        MONTH_NAME STRING,

        DAY NUMBER,
        DAY_OF_WEEK NUMBER,
        DAY_NAME STRING,

        IS_WEEKEND BOOLEAN
    );



    MERGE INTO GOLD.DIM_DATE t
    USING
    (
        SELECT DISTINCT

            TO_NUMBER(
                TO_CHAR(
                    CAST(CREATED_AT AS DATE),
                    'YYYYMMDD'
                )
            ) AS DATE_KEY,

            CAST(CREATED_AT AS DATE) AS FULL_DATE,

            YEAR(CREATED_AT) AS YEAR,

            QUARTER(CREATED_AT) AS QUARTER,

            MONTH(CREATED_AT) AS MONTH,

            MONTHNAME(CREATED_AT) AS MONTH_NAME,

            DAY(CREATED_AT) AS DAY,

            DAYOFWEEK(CREATED_AT) AS DAY_OF_WEEK,

            DAYNAME(CREATED_AT) AS DAY_NAME,

            CASE
                WHEN DAYOFWEEK(CREATED_AT) IN (0, 6)
                THEN TRUE
                ELSE FALSE
            END AS IS_WEEKEND

        FROM DEV1.SILVER.GITHUB_EVENTS

    ) s
    ON t.DATE_KEY = s.DATE_KEY

    WHEN NOT MATCHED THEN

    INSERT
    (
        DATE_KEY,
        FULL_DATE,
        YEAR,
        QUARTER,
        MONTH,
        MONTH_NAME,
        DAY,
        DAY_OF_WEEK,
        DAY_NAME,
        IS_WEEKEND
    )

    VALUES
    (
        s.DATE_KEY,
        s.FULL_DATE,
        s.YEAR,
        s.QUARTER,
        s.MONTH,
        s.MONTH_NAME,
        s.DAY,
        s.DAY_OF_WEEK,
        s.DAY_NAME,
        s.IS_WEEKEND
    );



    RETURN 'SUCCESS';

END;

$$;