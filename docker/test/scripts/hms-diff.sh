#!/usr/bin/env bash
# Compares the two metastores by SQL. Locations must differ by exactly the
# cluster prefix — that rewrite is the point, so it is normalised before diff.
Q() { docker exec artio-test-pg psql -U hive -tAd "$1" -c "$2" 2>/dev/null; }
norm() { sed 's|hdfs://primary-nn:8020|hdfs://NN|; s|hdfs://dr-nn:8020|hdfs://NN|'; }

echo "──── databases ────"
diff <(Q metastore_primary 'SELECT "NAME"||E'"'"'\t'"'"'||"DB_LOCATION_URI" FROM "DBS" ORDER BY 1;' | norm) \
     <(Q metastore_dr      'SELECT "NAME"||E'"'"'\t'"'"'||"DB_LOCATION_URI" FROM "DBS" ORDER BY 1;' | norm) \
  && echo "  IDENTICAL ($(Q metastore_dr 'SELECT count(*) FROM "DBS";') rows)"

echo "──── tables (name, type, location) ────"
TQ='SELECT d."NAME"||E'"'"'\t'"'"'||t."TBL_NAME"||E'"'"'\t'"'"'||t."TBL_TYPE"||E'"'"'\t'"'"'||COALESCE(s."LOCATION",'"'"'-'"'"') FROM "TBLS" t JOIN "DBS" d ON d."DB_ID"=t."DB_ID" LEFT JOIN "SDS" s ON s."SD_ID"=t."SD_ID" ORDER BY 1,2;'
diff <(Q metastore_primary "$TQ" | norm) <(Q metastore_dr "$TQ" | norm) \
  && echo "  IDENTICAL ($(Q metastore_dr 'SELECT count(*) FROM "TBLS";') rows)"

echo "──── partitions (table, name, location) ────"
PQ='SELECT t."TBL_NAME"||E'"'"'\t'"'"'||p."PART_NAME"||E'"'"'\t'"'"'||s."LOCATION" FROM "PARTITIONS" p JOIN "TBLS" t ON t."TBL_ID"=p."TBL_ID" JOIN "SDS" s ON s."SD_ID"=p."SD_ID" ORDER BY 1,2;'
diff <(Q metastore_primary "$PQ" | norm) <(Q metastore_dr "$PQ" | norm) \
  && echo "  IDENTICAL ($(Q metastore_dr 'SELECT count(*) FROM "PARTITIONS";') rows)"

echo "──── columns per table ────"
CQ='SELECT t."TBL_NAME"||E'"'"'\t'"'"'||c."COLUMN_NAME"||E'"'"'\t'"'"'||c."TYPE_NAME" FROM "COLUMNS_V2" c JOIN "SDS" s ON s."CD_ID"=c."CD_ID" JOIN "TBLS" t ON t."SD_ID"=s."SD_ID" ORDER BY 1,2;'
diff <(Q metastore_primary "$CQ") <(Q metastore_dr "$CQ") && echo "  IDENTICAL"

echo "──── partition keys ────"
KQ='SELECT t."TBL_NAME"||E'"'"'\t'"'"'||k."PKEY_NAME"||E'"'"'\t'"'"'||k."PKEY_TYPE" FROM "PARTITION_KEYS" k JOIN "TBLS" t ON t."TBL_ID"=k."TBL_ID" ORDER BY 1,2;'
diff <(Q metastore_primary "$KQ") <(Q metastore_dr "$KQ") && echo "  IDENTICAL"

echo "──── locations actually point at the right cluster ────"
echo "  primary rows naming dr-nn:  $(Q metastore_primary 'SELECT count(*) FROM "SDS" WHERE "LOCATION" LIKE '"'"'%dr-nn%'"'"';')  (want 0)"
echo "  dr rows naming primary-nn:  $(Q metastore_dr 'SELECT count(*) FROM "SDS" WHERE "LOCATION" LIKE '"'"'%primary-nn%'"'"';')  (want 0)"
