#!/usr/bin/env bash
# Governance on the serving layer: Elasticsearch RBAC users/roles + index mappings, then start Kibana.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
ES=http://localhost:9200; KB=http://localhost:5601; AUTH="elastic:${ELASTIC_PASSWORD}"
JSON='Content-Type: application/json'

echo "Waiting for Elasticsearch..."
until curl -s -u "$AUTH" "$ES/_cluster/health" | grep -qE '"status":"(green|yellow)"'; do sleep 5; done

# 1) password for the built-in kibana_system user
curl -s -u "$AUTH" -X POST "$ES/_security/user/kibana_system/_password" -H "$JSON" \
  -d "{\"password\":\"${KIBANA_SYSTEM_PASSWORD}\"}"; echo

# 2) writer role + service user for Spark
curl -s -u "$AUTH" -X PUT "$ES/_security/role/iqair_writer" -H "$JSON" -d '{
  "cluster": ["monitor"],
  "indices": [{"names": ["iqair-*", "gov-*"], "privileges": ["all"]}]}'; echo
curl -s -u "$AUTH" -X PUT "$ES/_security/user/etl_writer" -H "$JSON" \
  -d "{\"password\":\"${ES_WRITER_PASSWORD}\",\"roles\":[\"iqair_writer\"],\"full_name\":\"Spark ETL service\"}"; echo

# 3) index mappings (geo_point for the map, keyword for filters)
mk() { curl -s -u "$AUTH" -X PUT "$ES/$1" -H "$JSON" -d "$2" >/dev/null; echo "index $1 ready"; }
AQ='"city":{"type":"keyword"},"city_label":{"type":"keyword"},"state":{"type":"keyword"},
    "country":{"type":"keyword"},"ts":{"type":"date"},"obs_date":{"type":"date"},
    "aqius":{"type":"integer"},"aqicn":{"type":"integer"},"mainus":{"type":"keyword"},
    "maincn":{"type":"keyword"},"aqi_category":{"type":"keyword"},"temp_c":{"type":"float"},
    "humidity_pct":{"type":"float"},"pressure_hpa":{"type":"float"},"wind_ms":{"type":"float"},
    "wind_dir_deg":{"type":"float"},"weather_icon":{"type":"keyword"},"location":{"type":"geo_point"},
    "collect_run_id":{"type":"keyword"},"lat":{"type":"double"},"lon":{"type":"double"}'
mk iqair-hourly "{\"mappings\":{\"properties\":{${AQ}}}}"
mk iqair-latest "{\"mappings\":{\"properties\":{${AQ}}}}"
mk iqair-city-daily '{"mappings":{"properties":{"city":{"type":"keyword"},"state":{"type":"keyword"},
  "obs_date":{"type":"date"},"avg_aqius":{"type":"float"},"max_aqius":{"type":"integer"},
  "min_aqius":{"type":"integer"},"n_obs":{"type":"integer"},"hours_unhealthy":{"type":"integer"},
  "dominant_pollutant":{"type":"keyword"},"avg_category":{"type":"keyword"},"avg_temp_c":{"type":"float"},
  "avg_humidity_pct":{"type":"float"},"avg_wind_ms":{"type":"float"}}}}'
mk gov-audit '{"mappings":{"properties":{"run_id":{"type":"keyword"},"platform":{"type":"keyword"},
  "stage":{"type":"keyword"},"job":{"type":"keyword"},"inputs":{"type":"keyword"},"outputs":{"type":"keyword"},
  "rows_in":{"type":"long"},"rows_out":{"type":"long"},"status":{"type":"keyword"},"user":{"type":"keyword"},
  "started_at":{"type":"date"},"ended_at":{"type":"date"},"duration_s":{"type":"float"},"details":{"type":"text"}}}}'
mk gov-dq '{"mappings":{"properties":{"run_id":{"type":"keyword"},"platform":{"type":"keyword"},
  "rule_id":{"type":"keyword"},"failed_rows":{"type":"long"},"total_rows":{"type":"long"},
  "pass_rate":{"type":"float"},"gate_threshold":{"type":"float"},"gate_passed":{"type":"boolean"},
  "checked_at":{"type":"date"}}}}'

# 4) start Kibana and create analyst/steward roles with Kibana feature privileges
docker compose up -d kibana
echo "Waiting for Kibana..."
until curl -s -u "$AUTH" "$KB/api/status" | grep -q '"level":"available"'; do sleep 5; done
kbrole() { curl -s -u "$AUTH" -X PUT "$KB/api/security/role/$1" -H "$JSON" -H 'kbn-xsrf: true' -d "$2"; echo "role $1 ok"; }
kbrole iqair_analyst '{"elasticsearch":{"indices":[{"names":["iqair-*"],"privileges":["read","view_index_metadata"]}]},
  "kibana":[{"base":["read"],"spaces":["*"]}]}'
kbrole iqair_steward '{"elasticsearch":{"indices":[{"names":["iqair-*","gov-*"],"privileges":["read","view_index_metadata"]}]},
  "kibana":[{"base":["all"],"spaces":["*"]}]}'
curl -s -u "$AUTH" -X PUT "$ES/_security/user/analyst" -H "$JSON" \
  -d "{\"password\":\"${ANALYST_PASSWORD}\",\"roles\":[\"iqair_analyst\"],\"full_name\":\"Data analyst\"}"; echo
curl -s -u "$AUTH" -X PUT "$ES/_security/user/steward" -H "$JSON" \
  -d "{\"password\":\"${STEWARD_PASSWORD}\",\"roles\":[\"iqair_steward\"],\"full_name\":\"Data steward\"}"; echo
echo "Elasticsearch + Kibana governance ready -> http://localhost:5601"
