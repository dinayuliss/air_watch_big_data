import json, urllib.request, urllib.parse, datetime as d, pathlib, time
ROOT=pathlib.Path(__file__).resolve().parents[1]
end=d.date.today()-d.timedelta(days=1); today=end+d.timedelta(days=1)
m=today.year*12+today.month-1-6
import calendar
start=d.date(m//12,m%12+1,min(today.day,calendar.monthrange(m//12,m%12+1)[1]))
fields='pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone,us_aqi'
out=ROOT/'data/landing'; out.mkdir(parents=True,exist_ok=True)
for city in json.loads((ROOT/'config/provinces.json').read_text()):
    day=start
    while day<=end:
        stop=min(day+d.timedelta(days=29),end)
        path=out/f"cams_{city['label'].replace(' ','_')}_{day}_{stop}.json"
        if not path.exists():
            q=urllib.parse.urlencode(dict(latitude=city['lat'],longitude=city['lon'],hourly=fields,start_date=day,end_date=stop,timezone='GMT',domains='cams_global'))
            for attempt in range(3):
                try:
                    with urllib.request.urlopen('https://air-quality-api.open-meteo.com/v1/air-quality?'+q,timeout=90) as r: data=json.load(r)
                    h=data['hourly']; rows=[dict(city,ts=t+':00Z',source='CAMS',**{k:h[k][i] for k in fields.split(',')}) for i,t in enumerate(h['time'])]
                    if not any(r['pm2_5'] is not None for r in rows): raise ValueError('No PM2.5 data')
                    tmp=path.with_suffix('.tmp'); tmp.write_text('\n'.join(map(json.dumps,rows))+'\n'); tmp.replace(path); print(path.name,len(rows),flush=True); break
                except Exception as e:
                    print(city['label'],day,type(e).__name__,flush=True); time.sleep(15*(attempt+1))
            else: print('FAILED',city['label'],day,flush=True)
            time.sleep(1)
        day=stop+d.timedelta(days=1)
