import json, subprocess
from pathlib import Path
from datetime import datetime, timezone
root=Path(__file__).resolve().parents[1]
out=root/'data/monitoring';out.mkdir(parents=True,exist_ok=True)
def run(args):
    try:return subprocess.run(args,capture_output=True,text=True,timeout=10).stdout.strip()
    except (OSError,subprocess.TimeoutExpired):return ''
jobs=[]
for pattern,marker in [('incremental_*.log','INCREMENTAL SUCCESS'),('weather_etl*.log','WEATHER ETL SUCCESS'),('integration*.log','INTEGRATION SUCCESS'),('correlation*.log','CORRELATION ANALYSIS SUCCESS'),('anomaly*.log','ANOMALY DETECTION SUCCESS')]:
    files=sorted((root/'logs').glob(pattern),key=lambda p:p.stat().st_mtime,reverse=True)
    if files:
        found=any(marker in line for line in files[0].open(errors='replace'))
        jobs.append({'name':files[0].name,'marker':marker if found else 'Belum ada marker sukses'})
d={'timestamp':datetime.now(timezone.utc).isoformat(),'cron':run(['systemctl','is-active','cron']) or 'unknown','schedule':'Terdaftar' if any('run_daily' in x or 'cams_daily' in x for x in run(['crontab','-l']).splitlines() if not x.lstrip().startswith('#')) else 'Tidak terdeteksi','jobs':jobs}
tmp=out/'operations.tmp';tmp.write_text(json.dumps(d));tmp.replace(out/'operations.json')
