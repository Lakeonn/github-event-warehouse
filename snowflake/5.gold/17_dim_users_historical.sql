USE ROLE ACCOUNTADMIN; 

USE WAREHOUSE GHE_WH; 

--USE DATABASE DEV1; 



CREATE OR REPLACE PROCEDURE GOLD.SP_CREATE_DIM_USERS_HISTORICAL()
RETURNS STRING
LANGUAGE SQL
AS
$$
BEGIN

CREATE TABLE IF NOT EXISTS GOLD.DIM_USERS_HISTORICAL (
    SCD_ID NUMBER AUTOINCREMENT,
    USER_ID NUMBER NOT NULL,
    USER_LOGIN STRING,
    USER_DISPLAY_LOGIN STRING,
    START_DATE TIMESTAMP_NTZ,
    END_DATE TIMESTAMP_NTZ,
    CREATED_AT TIMESTAMP_NTZ,
    UPDATED_AT TIMESTAMP_NTZ,
    IS_CURRENT NUMBER
);

-- ===================================================================
-- STEP 1: DETECT ALL STATE CHANGES IN SILVER CHRONOLOGICALLY
-- ===================================================================
CREATE OR REPLACE TEMP TABLE TEMP_USER_CHANGES AS
WITH ordered_events AS (
    SELECT
        ACTOR_ID AS USER_ID,
        ACTOR_LOGIN AS USER_LOGIN,
        ACTOR_DISPLAY_LOGIN AS USER_DISPLAY_LOGIN,
        CREATED_AT,
        LAG(ACTOR_LOGIN) OVER (PARTITION BY ACTOR_ID ORDER BY CREATED_AT ASC) AS PREV_LOGIN,
        LAG(ACTOR_DISPLAY_LOGIN) OVER (PARTITION BY ACTOR_ID ORDER BY CREATED_AT ASC) AS PREV_DISPLAY_LOGIN
    FROM SILVER.GITHUB_EVENTS
    WHERE ACTOR_ID IS NOT NULL
),
distinct_changes AS (
    SELECT
        USER_ID,
        USER_LOGIN,
        USER_DISPLAY_LOGIN,
        CREATED_AT,
        ROW_NUMBER() OVER (PARTITION BY USER_ID ORDER BY CREATED_AT ASC) AS BATCH_SEQ
    FROM ordered_events
    WHERE PREV_LOGIN IS NULL
       OR COALESCE(USER_LOGIN, '') <> COALESCE(PREV_LOGIN, '')
       OR COALESCE(USER_DISPLAY_LOGIN, '') <> COALESCE(PREV_DISPLAY_LOGIN, '')
)
SELECT
    USER_ID,
    USER_LOGIN,
    USER_DISPLAY_LOGIN,
    CREATED_AT AS CHANGE_START_DATE,
    COALESCE(
        LEAD(CREATED_AT) OVER (PARTITION BY USER_ID ORDER BY CREATED_AT ASC),
        '9999-12-31'::TIMESTAMP_NTZ
    ) AS CHANGE_END_DATE,
    BATCH_SEQ,
    CASE 
        WHEN LEAD(CREATED_AT) OVER (PARTITION BY USER_ID ORDER BY CREATED_AT ASC) IS NULL THEN 1 
        ELSE 0 
    END AS IS_LATEST_IN_BATCH
FROM distinct_changes;

-- ===================================================================
-- STEP 2: EXPIRE EXISTING CURRENT RECORDS IF ATTRIBUTES CHANGED
--         AND INSERT BRAND-NEW USERS
-- ===================================================================
MERGE INTO GOLD.DIM_USERS_HISTORICAL t
USING (
    SELECT * 
    FROM TEMP_USER_CHANGES 
    WHERE BATCH_SEQ = 1
) s
    ON t.USER_ID = s.USER_ID
   AND t.IS_CURRENT = 1

-- Existing user whose earliest state in this batch differs from their current Gold row
WHEN MATCHED AND (
    COALESCE(t.USER_LOGIN, '') <> COALESCE(s.USER_LOGIN, '')
    OR COALESCE(t.USER_DISPLAY_LOGIN, '') <> COALESCE(s.USER_DISPLAY_LOGIN, '')
)
    THEN UPDATE SET
        t.END_DATE = s.CHANGE_START_DATE,
        t.UPDATED_AT = CURRENT_TIMESTAMP(),
        t.IS_CURRENT = 0

-- Brand-new user never seen before in Gold
WHEN NOT MATCHED
    THEN INSERT (
        USER_ID,
        USER_LOGIN,
        USER_DISPLAY_LOGIN,
        START_DATE,
        END_DATE,
        CREATED_AT,
        UPDATED_AT,
        IS_CURRENT
    )
    VALUES (
        s.USER_ID,
        s.USER_LOGIN,
        s.USER_DISPLAY_LOGIN,
        '1970-01-01'::TIMESTAMP_NTZ, -- Ensures all early events match
        s.CHANGE_END_DATE,
        CURRENT_TIMESTAMP(),
        CURRENT_TIMESTAMP(),
        s.IS_LATEST_IN_BATCH
    );

-- ===================================================================
-- STEP 3: INSERT NEW VERSIONS FOR CHANGED USERS & SUBSEQUENT SHIFTS
-- ===================================================================
INSERT INTO GOLD.DIM_USERS_HISTORICAL (
    USER_ID,
    USER_LOGIN,
    USER_DISPLAY_LOGIN,
    START_DATE,
    END_DATE,
    CREATED_AT,
    UPDATED_AT,
    IS_CURRENT
)
SELECT
    s.USER_ID,
    s.USER_LOGIN,
    s.USER_DISPLAY_LOGIN,
    s.CHANGE_START_DATE,
    s.CHANGE_END_DATE,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP(),
    s.IS_LATEST_IN_BATCH
FROM TEMP_USER_CHANGES s
LEFT JOIN GOLD.DIM_USERS_HISTORICAL t
    ON t.USER_ID = s.USER_ID
   AND t.IS_CURRENT = 1
WHERE 
    -- Case A: Subsequent changes within the same batch (BATCH_SEQ > 1)
    s.BATCH_SEQ > 1
    -- Case B: First change in batch (BATCH_SEQ = 1) for an existing user just expired in Step 2
    OR (s.BATCH_SEQ = 1 AND t.USER_ID IS NULL);

-- ===================================================================
-- STEP 4: CLEANUP
-- ===================================================================
DROP TABLE IF EXISTS TEMP_USER_CHANGES;

RETURN 'SUCCESS';

END;
$$;