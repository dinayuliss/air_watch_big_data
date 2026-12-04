import os,json,urllib.request,base64,math
from pyspark.sql import SparkSession
s=SparkSession.builder.appName('Publish AirWatch analytics').getOrCreate();s.sparkContext.setLogLevel('WARN')
auth=base64.b64encode(('analytics_writer:'+os.environ['ES_WRITER_PASSWORD']).encode()).decode()
for index,path,keys in [('cams-anomaly','analytics/anomaly',['province','date']),('cams-correlation','integrated/correlation',['province','pollutant','weather_variable'])]:
    df=s.read.format('delta').load('hdfs://namenode:9000/datalake/'+path)
    lines=[]; count=0
    def flush():
        if not lines:return
        req=urllib.request.Request('http://elasticsearch:9200/_bulk',data=('\n'.join(lines)+'\n').encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/x-ndjson'})
        with urllib.request.urlopen(req,timeout=90) as r:
            if json.load(r)['errors']:raise RuntimeError('Bulk failed: '+index)
        lines.clear()
    for row in df.toJSON().toLocalIterator():
        d=json.loads(row)
        for k,v in d.items():
            if v in ('NaN','Infinity','-Infinity') or isinstance(v,float) and not math.isfinite(v):d[k]=None
        lines.extend([json.dumps({'index':{'_index':index,'_id':'|'.join(str(d[k]) for k in keys)}}),json.dumps(d,allow_nan=False)]);count+=1
        if len(lines)>=1000:flush()
    flush();print(index,'PUBLISHED',count,flush=True)
s.stop()
