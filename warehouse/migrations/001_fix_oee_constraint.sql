ALTER TABLE cannery.realtime_oee 
DROP CONSTRAINT IF EXISTS realtime_oee_consistency_ck,
ADD CONSTRAINT realtime_oee_consistency_ck
CHECK (
    oee IS NULL 
    OR availability IS NULL 
    OR performance IS NULL 
    OR quality IS NULL
    OR ABS(oee - (availability * performance * quality)) < 0.01
);