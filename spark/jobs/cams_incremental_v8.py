import os, sys, json, base64, urllib.request
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
s=SparkSession.builder.appName('CAMS incremental V8').getOrCreate()
base='hdfs://namenode:9000/datalake/cams'
fields=['pm2_5','pm10','carbon_monoxide','nitrogen_dioxide','sulphur_dioxide','ozone','us_aqi']
def merge(df,layer,keys):
    target=DeltaTable.forPath(s,base+'/'+layer)
    condition=' AND '.join('t.'+k+' = n.'+k for k in keys)
    target.alias('t').merge(df.alias('n'),condition).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
try:
    paths=[base+'/landing/'+name for name in sys.argv[1:]]
    if not paths: raise ValueError('No input files')
    from batch_quality import validate_batch
    raw=s.read.json(paths)
    b, quality_cache=validate_batch(s, raw, sys.argv[1:])
    merge(b,'bronze',['province','ts'])
    x=b.withColumn('ts',F.to_timestamp('ts')).filter('ts is not null and pm2_5 >= 0').dropDuplicates(['province','ts']).cache()
    merge(x,'silver',['province','ts'])
    affected=x.select('province',F.to_date('ts').alias('date')).distinct()
    silver=s.read.format('delta').load(base+'/silver').withColumn('date',F.to_date('ts'))
    g=silver.join(affected,['province','date'],'inner').groupBy('province','label','lat','lon','date').agg(*[F.avg(k).alias(k) for k in fields],F.count('*').alias('n_obs')).cache()
    merge(g,'gold',['province','date'])
    auth=base64.b64encode(('cams_writer:'+os.environ['ES_WRITER_PASSWORD']).encode()).decode()
    lines=[]
    def flush():
        if not lines:return
        req=urllib.request.Request('http://elasticsearch:9200/_bulk',data=('\n'.join(lines)+'\n').encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/x-ndjson'})
        with urllib.request.urlopen(req,timeout=90) as r:
            result=json.load(r)
            if result['errors']:raise RuntimeError('Bulk indexing failed')
        lines.clear()
    for row in g.toJSON().toLocalIterator():
        d=json.loads(row); lines.extend([json.dumps({'index':{'_index':'cams-daily','_id':d['province']+'-'+d['date']}}),row])
        if len(lines)>=1000:flush()
    flush(); print('INCREMENTAL SUCCESS; daily rows:',g.count(),flush=True)
finally:
    s.stop()
