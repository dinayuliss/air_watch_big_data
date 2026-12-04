import os,json,urllib.request,base64
from pyspark.sql import SparkSession, functions as F
s=SparkSession.builder.appName('CAMS historical').getOrCreate()
base='hdfs://namenode:9000/datalake/cams'
b=s.read.json(base+'/landing/*.json'); b.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(base+'/bronze')
x=b.withColumn('ts',F.to_timestamp('ts')).filter('ts is not null and pm2_5 >= 0').dropDuplicates(['province','ts']); x.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(base+'/silver')
fields=['pm2_5','pm10','carbon_monoxide','nitrogen_dioxide','sulphur_dioxide','ozone','us_aqi']
g=x.withColumn('date',F.to_date('ts')).groupBy('province','label','lat','lon','date').agg(*[F.avg(k).alias(k) for k in fields],F.count('*').alias('n_obs')); g.write.format('delta').mode('overwrite').option('overwriteSchema','true').save(base+'/gold')
auth=base64.b64encode(('cams_writer:'+os.environ['ES_WRITER_PASSWORD']).encode()).decode()
lines=[]
def flush():
    if not lines:return
    req=urllib.request.Request('http://elasticsearch:9200/_bulk',data=('\n'.join(lines)+'\n').encode(),headers={'Authorization':'Basic '+auth,'Content-Type':'application/x-ndjson'})
    with urllib.request.urlopen(req,timeout=90) as r:
        if json.load(r)['errors']:raise RuntimeError('Bulk indexing failed')
    lines.clear()
for row in g.toJSON().toLocalIterator():
    d=json.loads(row); lines.extend([json.dumps({'index':{'_index':'cams-daily','_id':d['province']+'-'+d['date']}}),row]);
    if len(lines)>=1000:flush()
flush(); print('CAMS gold published'); s.stop()
