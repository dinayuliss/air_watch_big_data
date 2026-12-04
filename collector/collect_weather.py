"""Resumable historical weather collector. Run from project collector directory."""
import argparse, datetime as d, json, pathlib, time, urllib.request, urllib.parse, sys
ROOT=pathlib.Path(__file__).resolve().parents[1]
FIELDS='temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,wind_direction_10m,surface_pressure,cloud_cover'.split(',')
def main():
    p=argparse.ArgumentParser(); p.add_argument('--start',type=d.date.fromisoformat,required=True); p.add_argument('--end',type=d.date.fromisoformat,required=True); p.add_argument('--province',action='append'); p.add_argument('--dry-run',action='store_true'); a=p.parse_args()
    if not a.start<=a.end<d.datetime.now(d.timezone.utc).date(): p.error('Require start <= end <= yesterday UTC')
    cities=json.loads((ROOT/'config/provinces.json').read_text()); names={c['province'] for c in cities}
    if a.province:
        if set(a.province)-names: p.error('Unknown province. Available: '+', '.join(sorted(names)))
        cities=[c for c in cities if c['province'] in a.province]
    out=ROOT/'data/weather'; covered={c['province']:set() for c in cities}
    # Existing raw data is never rewritten. Only complete weather days count as covered.
    for f in out.glob('weather_*.json'):
        try:
            for line in f.open():
                r=json.loads(line); ts=r['ts']; prov=r['province']; v=all(isinstance(r.get(k),(int,float)) for k in FIELDS)
                if prov in covered and v: covered[prov].add(ts)
        except (ValueError,KeyError,OSError) as e: print('WARN existing file',f.name,e,file=sys.stderr)
    def stamps(day): return [(d.datetime.combine(day,d.time())+d.timedelta(hours=h)).strftime('%Y-%m-%dT%H:%M:00Z') for h in range(24)]
    jobs=[]
    for c in cities:
        day=a.start
        while day<=a.end:
            if all(t in covered[c['province']] for t in stamps(day)): day+=d.timedelta(days=1); continue
            stop=day
            while stop<a.end and (stop-day).days<29 and not all(t in covered[c['province']] for t in stamps(stop+d.timedelta(days=1))): stop+=d.timedelta(days=1)
            jobs.append((c,day,stop)); day=stop+d.timedelta(days=1)
    print('Locations:',len(cities),'API batches:',len(jobs),'Requested missing-day rows:',sum((e-s).days+1 for _,s,e in jobs)*24,flush=True)
    if a.dry_run: return 0
    out.mkdir(parents=True,exist_ok=True); failed=0
    for c,s,e in jobs:
        path=out/f"weather_{c['label'].replace(' ','_')}_{s}_{e}_v4.json"
        expected=[t for i in range((e-s).days+1) for t in stamps(s+d.timedelta(days=i))]
        q=urllib.parse.urlencode(dict(latitude=c['lat'],longitude=c['lon'],hourly=','.join(FIELDS),start_date=s,end_date=e,timezone='GMT'))
        for attempt in range(3):
            try:
                with urllib.request.urlopen('https://archive-api.open-meteo.com/v1/archive?'+q,timeout=90) as r: h=json.load(r)['hourly']
                ts=[t+':00Z' for t in h['time']]
                if ts!=expected: raise ValueError('Incomplete or unexpected timestamps')
                rows=[dict(c,ts=t,source='Open-Meteo historical weather',**{k:h[k][i] for k in FIELDS}) for i,t in enumerate(ts)]
                if not all(isinstance(r[k],(int,float)) for r in rows for k in FIELDS): raise ValueError('Missing weather parameter')
                # Preserve earlier files even if they are incomplete.
                target=path; n=1
                while target.exists(): target=path.with_name(path.stem+f'_{n}'+path.suffix); n+=1
                tmp=target.with_suffix('.tmp'); tmp.write_text('\n'.join(map(json.dumps,rows))+'\n'); tmp.replace(target)
                print('OK',target.name,len(rows),flush=True); break
            except Exception as ex:
                print('RETRY',c['province'],s,repr(ex),flush=True)
                if attempt<2: time.sleep(15*(attempt+1))
        else: failed+=1; print('FAILED',c['province'],s,e,flush=True)
        time.sleep(1)
    print('Finished; failed batches:',failed,flush=True); return int(failed>0)
if __name__=='__main__': sys.exit(main())
