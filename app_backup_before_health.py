import os
import requests
from flask import Flask, jsonify, render_template, request

app = Flask(__name__)
ES = os.getenv('ES_URL', 'http://elasticsearch:9200')
AUTH = (os.getenv('ES_DASHBOARD_USER', 'dashboard_reader'), os.getenv('ES_DASHBOARD_PASSWORD', ''))


def search(index, body):
    response = requests.post(f'{ES}/{index}/_search', json=body, auth=AUTH, timeout=15)
    response.raise_for_status()
    return response.json()


def rows(index, body):
    return [hit['_source'] for hit in search(index, body)['hits']['hits']]


@app.errorhandler(requests.RequestException)
def upstream_error(error):
    app.logger.warning('Elasticsearch request failed: %s', type(error).__name__)
    return jsonify(error='Elasticsearch belum tersedia atau akses/index belum dikonfigurasi.'), 503


@app.get('/')
def home():
    return render_template('index.html')


@app.get('/health')
def health():
    r = requests.get(ES, auth=AUTH, timeout=5)
    r.raise_for_status()
    return jsonify(status='ok', elasticsearch='connected')


@app.get('/api/latest')
def latest():
    return jsonify(rows('iqair-latest', {'size': 500, 'sort': [{'aqius': 'desc'}]}))


@app.get('/api/trend')
def trend():
    days = request.args.get('days', 30, type=int)
    if days not in (7, 14, 30, 90):
        return jsonify(error='Periode tidak valid'), 400
    city = request.args.get('city', '')[:200]
    filters = [{'range': {'obs_date': {'gte': f'now-{days-1}d/d', 'lte': 'now/d'}}}]
    if city:
        filters.append({'term': {'city': city}})
    return jsonify(rows('iqair-city-daily', {'size': 10000, 'query': {'bool': {'filter': filters}}, 'sort': [{'obs_date': 'asc'}, {'city': 'asc'}]}))


@app.get('/api/governance')
def governance():
    audit = rows('gov-audit', {'size': 40, 'sort': [{'started_at': 'desc'}], '_source': ['run_id','stage','status','rows_in','rows_out','duration_s','started_at']})
    dq = rows('gov-dq', {'size': 40, 'sort': [{'checked_at': 'desc'}], '_source': ['run_id','rule_id','failed_rows','total_rows','pass_rate','gate_passed','checked_at']})
    return jsonify(audit=audit, dq=dq)



@app.get('/api/national')
def national():
    import datetime as dt, calendar
    today=dt.date.today(); m=today.year*12+today.month-7
    start=dt.date(m//12,m%12+1,min(today.day,calendar.monthrange(m//12,m%12+1)[1]))
    days=request.args.get('days',180,type=int)
    if days in (7,30,90): start=today-dt.timedelta(days=days)
    return jsonify(rows('cams-daily',{'size':10000,'query':{'range':{'date':{'gte':str(start),'lt':str(today)}}},'sort':[{'date':'asc'}]}))

if __name__ == '__main__':
    app.run(host='127.0.0.1', port=8000)
