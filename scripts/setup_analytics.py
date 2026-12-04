import os,json,urllib.request,urllib.error,base64
base='http://127.0.0.1:9200';auth=base64.b64encode(('elastic:'+os.environ['ELASTIC_PASSWORD']).encode()).decode()
def call(method,path,body=None):
    req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/json'},method=method)
    with urllib.request.urlopen(req) as r:return json.load(r)
for index,fields in [('cams-anomaly',{'province':'keyword','date':'date','is_anomaly':'boolean','z_score':'double','pm2_5':'double'}),('cams-correlation',{'province':'keyword','pollutant':'keyword','weather_variable':'keyword','correlation':'double','n_samples':'long','sample_status':'keyword'})]:
    try:call('PUT','/'+index,{'settings':{'number_of_shards':1,'number_of_replicas':0},'mappings':{'properties':{k:{'type':v} for k,v in fields.items()}}})
    except urllib.error.HTTPError as e:
        if 'resource_already_exists_exception' not in e.read().decode():raise
names=['cams-anomaly','cams-correlation'];call('PUT','/_security/role/analytics_writer',{'indices':[{'names':names,'privileges':['write']}]});call('PUT','/_security/user/analytics_writer',{'password':os.environ['ES_WRITER_PASSWORD'],'roles':['analytics_writer']})
user=call('GET','/_security/user/dashboard_reader')['dashboard_reader'];call('PUT','/_security/role/analytics_reader',{'indices':[{'names':names,'privileges':['read','view_index_metadata']}]});call('PUT','/_security/user/dashboard_reader',{'roles':sorted(set(user['roles']+['analytics_reader']))});print('ANALYTICS SETUP SUCCESS')
