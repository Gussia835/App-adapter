--liquibase formatted sql
--changeset DmitriyFedotov:data-005-fill-config runOnChange:true
BEGIN
    FOR i IN 1..50 LOOP
        MERGE INTO ACC_APP_ADAPTER.APP_ADAPTER_CONFIG t
        USING (SELECT
            i AS ID,
            'GRU' AS SYSTEMID,
            CASE WHEN MOD(i, 2) = 0 THEN 'BALANCE' ELSE 'FOOD' END AS EVENT_TYPE,
            CASE WHEN MOD(i, 2) = 0 THEN 'ACCOUNT' ELSE 'CARD' END AS ENTITY_TYPE,
            'gru.' || LOWER(CASE WHEN MOD(i, 2) = 0 THEN 'BALANCE' ELSE 'FOOD' END) || '.in' AS TOPIC_IN,
            CASE WHEN MOD(i, 7) = 0 THEN 0 ELSE 1 END AS STATUS_IN,
            'gru.' || LOWER(CASE WHEN MOD(i, 2) = 0 THEN 'BALANCE' ELSE 'FOOD' END) || '.out' AS TOPIC_OUT,
            CASE WHEN MOD(i, 7) = 0 THEN 0 ELSE 1 END AS STATUS_OUT
        FROM DUAL) s
        ON (t.ID = s.ID)
        WHEN MATCHED THEN UPDATE SET
            t.EVENT_TYPE = s.EVENT_TYPE,
            t.ENTITY_TYPE = s.ENTITY_TYPE,
            t.TOPIC_IN = s.TOPIC_IN,
            t.STATUS_IN = s.STATUS_IN,
            t.TOPIC_OUT = s.TOPIC_OUT,
            t.STATUS_OUT = s.STATUS_OUT,
            t.UPD_TS = SYSDATE
        WHEN NOT MATCHED THEN INSERT (
            ID, SYSTEMID, EVENT_TYPE, ENTITY_TYPE, TOPIC_IN, STATUS_IN, TOPIC_OUT, STATUS_OUT, INS_TS, UPD_TS
        ) VALUES (
            s.ID, s.SYSTEMID, s.EVENT_TYPE, s.ENTITY_TYPE, s.TOPIC_IN, s.STATUS_IN, s.TOPIC_OUT, s.STATUS_OUT, SYSDATE, SYSDATE
        );
    END LOOP;
    COMMIT;
END;
/