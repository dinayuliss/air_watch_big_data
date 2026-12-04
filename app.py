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
    r = requests.get(ES.rstrip("/") + "/iqair-latest/_count", auth=AUTH, timeout=5)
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
    if not session.get('admin'): return jsonify(error='Login diperlukan'), 401
    audit = rows('gov-audit', {'size': 40, 'sort': [{'started_at': 'desc'}], '_source': ['run_id','stage','status','rows_in','rows_out','duration_s','started_at']})
    dq = rows('gov-dq', {'size': 40, 'sort': [{'checked_at': 'desc'}], '_source': ['run_id','rule_id','failed_rows','total_rows','pass_rate','gate_passed','checked_at']})
    return jsonify(audit=audit, dq=dq)



@app.get('/api/history-coverage')
def history_coverage():
    r = search('cams-daily', {'size':0,'track_total_hits':True,'aggs':{'first':{'min':{'field':'date','format':'yyyy-MM-dd'}},'last':{'max':{'field':'date','format':'yyyy-MM-dd'}},'hours':{'sum':{'field':'n_obs'}},'locations':{'cardinality':{'field':'province'}}}})
    ag = r['aggregations']
    return jsonify(first=ag['first'].get('value_as_string'),last=ag['last'].get('value_as_string'),hours=ag['hours']['value'],locations=ag['locations']['value'],documents=r['hits']['total']['value'])

@app.get('/api/national')
def national():
    import datetime as dt
    today = dt.datetime.now(dt.timezone.utc).date()
    yesterday = today - dt.timedelta(days=1)
    days = request.args.get('days', '30')
    try:
        if days == 'custom':
            start = dt.date.fromisoformat(request.args['start'])
            end = dt.date.fromisoformat(request.args['end'])
        elif days == '1':
            start = end = yesterday
        elif days == 'lastmonth':
            end = today.replace(day=1) - dt.timedelta(days=1)
            start = end.replace(day=1)
        elif days in ('all','7','30','90','180'):
            coverage = history_coverage().get_json()
            if not coverage['last']:
                return jsonify([])
            end = min(yesterday, dt.date.fromisoformat(coverage['last']))
            first = dt.date.fromisoformat(coverage['first'])
            start = first if days == 'all' else max(first, end-dt.timedelta(days=int(days)-1))
        else:
            raise ValueError()
        if start > end or end >= today or (days == 'custom' and (end-start).days > 1826):
            raise ValueError()
    except (ValueError, KeyError):
        return jsonify(error='Periode tidak valid (custom maksimal 1827 hari, sampai kemarin UTC).'), 400
    filters = [{'range': {'date': {'gte': str(start), 'lte': str(end)}}}]
    province = request.args.get('province', '')
    if province:
        filters.append({'term': {'province': province}})
    result = []
    after = None
    while True:
        body = {'size': 2000, 'query': {'bool': {'filter': filters}}, 'sort': [{'date':'asc'}, {'province':'asc'}]}
        if after is not None:
            body['search_after'] = after
        hits = search('cams-daily', body)['hits']['hits']
        result.extend(hit['_source'] for hit in hits)
        if len(hits) < 2000:
            break
        after = hits[-1]['sort']
    return jsonify(result)



import secrets
from flask import session, redirect, url_for
app.secret_key = os.environ.get('AIRWATCH_SESSION_KEY') or secrets.token_hex(32)
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE='Lax', SESSION_COOKIE_SECURE=os.getenv('AIRWATCH_HTTPS')=='1')
@app.route('/login', methods=['GET','POST'])
def login():
    error = ''
    if request.method == 'POST':
        token = os.environ.get('AIRWATCH_ADMIN_TOKEN','')
        if token and secrets.compare_digest(request.form.get('password','').encode(), token.encode()):
            session.clear(); session['admin']=True; session['csrf']=secrets.token_hex(32)
            return redirect(url_for('admin'))
        error='Kata sandi tidak valid.'
    return render_template('login.html',error=error)
@app.post('/logout')
def logout():
    if not session.get('csrf') or not secrets.compare_digest(request.form.get('csrf',''),session['csrf']): return 'Invalid request',400
    session.clear(); return redirect(url_for('home'))
@app.get('/admin')
def admin():
    if not session.get('admin'): return redirect(url_for('login'))
    return render_template('admin.html')
@app.get('/api/admin/summary')
def admin_summary():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    result=search('cams-daily',{'size':0,'track_total_hits':True,'aggs':{'hours':{'sum':{'field':'n_obs'}},'first':{'min':{'field':'date','format':'yyyy-MM-dd'}},'last':{'max':{'field':'date','format':'yyyy-MM-dd'}},'locations':{'cardinality':{'field':'province'}}}})
    ag=result['aggregations']
    return jsonify(documents=result['hits']['total']['value'],hours=ag['hours']['value'],first=ag['first'].get('value_as_string'),last=ag['last'].get('value_as_string'),locations=ag['locations']['value'])


@app.get('/api/outlook')
def outlook():
    import json
    from pathlib import Path
    locations=json.loads((Path(app.root_path)/'static/provinces.json').read_text())
    p=request.args.get('province','')
    loc=next((x for x in locations if x['province']==p),None)
    if not loc: return jsonify(error='Pilih satu provinsi'),400
    base={'latitude':loc['lat'],'longitude':loc['lon'],'timezone':'GMT','forecast_days':5}
    result={'location':loc['label'],'province':p,'timezone':'UTC'}
    for key,url,params in [('weather','https://api.open-meteo.com/v1/forecast',{'daily':'temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max,weather_code'}),('air','https://air-quality-api.open-meteo.com/v1/air-quality',{'hourly':'pm2_5,pm10,us_aqi','domains':'cams_global'})]:
        try:
            resp=requests.get(url,params={**base,**params},timeout=12); resp.raise_for_status(); result[key]=resp.json()
        except (requests.RequestException,ValueError): result[key]=None
    return jsonify(result)

@app.get('/api/admin/coverage')
def admin_coverage():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    result=search('cams-daily',{'size':0,'aggs':{'locations':{'terms':{'field':'province','size':100},'aggs':{'hours':{'sum':{'field':'n_obs'}},'partial':{'filter':{'range':{'n_obs':{'lt':24}}}},'first':{'min':{'field':'date','format':'yyyy-MM-dd'}},'last':{'max':{'field':'date','format':'yyyy-MM-dd'}}}},'months':{'date_histogram':{'field':'date','calendar_interval':'month','format':'yyyy-MM','min_doc_count':0}}}})
    return jsonify(result['aggregations'])

@app.get('/api/admin/monitoring')
def monitoring():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    import json
    from pathlib import Path
    result={}
    for name in ('infrastructure','hdfs','operations'):
        try: result[name]=json.loads((Path(app.root_path)/'monitoring'/ (name+'.json')).read_text())
        except (OSError,ValueError): result[name]=None
    return jsonify(result)

@app.get('/api/spark-analytics')
def spark_analytics():
    import datetime as dt
    province=request.args.get('province','')[:200]
    try:
        start=dt.date.fromisoformat(request.args['start']); end=dt.date.fromisoformat(request.args['end'])
        if start>end or (end-start).days>1826: raise ValueError()
    except (KeyError,ValueError): return jsonify(error='Periode tidak valid'),400
    filters=[{'range':{'date':{'gte':str(start),'lte':str(end)}}}]
    if province: filters.append({'term':{'province':province}})
    result={}
    for key,index,body in [('anomaly','cams-anomaly',{'size':100,'track_total_hits':True,'query':{'bool':{'filter':filters+[{'term':{'is_anomaly':True}}]}},'sort':[{'date':'desc'},{'province':'asc'}]}),('correlation','cams-correlation',{'size':2000,'query':{'term':{'province':province}} if province else {'match_all':{}}})]:
        try:
            data=search(index,body); result[key]={'rows':[h['_source'] for h in data['hits']['hits']],'total':data['hits']['total']['value']}
        except requests.RequestException: result[key]=None
    try:
        counts=search('cams-anomaly',{'size':0,'track_total_hits':True,'query':{'bool':{'filter':filters}},'aggs':{'statuses':{'terms':{'field':'anomaly_status','size':20}},'first':{'min':{'field':'date','format':'yyyy-MM-dd'}},'last':{'max':{'field':'date','format':'yyyy-MM-dd'}}}})
        result['anomaly_summary']=counts['aggregations']
        result['anomaly_summary']['total']=counts['hits']['total']['value']
    except requests.RequestException: result['anomaly_summary']=None
    return jsonify(result)


@app.get('/api/admin/quality')
def quality_v6():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    import datetime as dt
    import json
    from pathlib import Path
    locations=json.loads((Path(app.root_path)/'static/provinces.json').read_text())
    names=sorted({x['province'] for x in locations})
    start=dt.date(2023,1,1); end=dt.datetime.now(dt.timezone.utc).date()-dt.timedelta(days=1)
    filters=[{'range':{'date':{'gte':str(start),'lte':str(end)}}},{'terms':{'province':names}}]
    fields=['pm2_5','pm10','carbon_monoxide','nitrogen_dioxide','sulphur_dioxide','ozone','us_aqi']
    invalid=[{'bool':{'must_not':[{'exists':{'field':k}}]}} for k in fields]+[{'range':{k:{'lt':0}}} for k in fields]
    result=search('cams-daily',{'size':0,'track_total_hits':True,'query':{'bool':{'filter':filters}},'aggs':{'complete':{'filter':{'term':{'n_obs':24}}},'invalid':{'filter':{'bool':{'should':invalid,'minimum_should_match':1}}},'last':{'max':{'field':'date','format':'yyyy-MM-dd'}}}})
    a=result['aggregations']; n=result['hits']['total']['value']
    return jsonify(start=str(start),end=str(end),expected=len(names)*((end-start).days+1),documents=n,complete=a['complete']['doc_count'],invalid=a['invalid']['doc_count'],last=a['last'].get('value_as_string'))

@app.get('/api/admin/dq-history')
def dq_history():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    datasets={}
    for name in ('cams','weather'):
        filters=[{'term':{'dataset':name}},{'term':{'rule_id':'DQ_OVERALL'}}]
        history=rows('airwatch-dq',{'size':100,'query':{'bool':{'filter':filters+[{'term':{'is_anomaly':True}}]}},'sort':[{'checked_at':'desc'},{'run_id':'asc'}]})
        rules=[]
        if history:
            rules=rows('airwatch-dq',{'size':100,'query':{'bool':{'filter':[{'term':{'dataset':name}},{'term':{'run_id':history[0]['run_id']}}]}},'sort':[{'rule_id':'asc'}]})
        datasets[name]={'history':history,'rules':rules}
    return jsonify(datasets=datasets)

@app.get('/api/admin/contracts')
def contracts():
    if not session.get('admin'): return jsonify(error='Login diperlukan'),401
    import json
    from pathlib import Path
    root=Path(app.root_path)/'governance'/'quality'
    return jsonify({name:json.loads((root/(name+'_contract.json')).read_text()) for name in ('cams','weather')})

if __name__ == '__main__':
    app.run(host='127.0.0.1', port=8000)
