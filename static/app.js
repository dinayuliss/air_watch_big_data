if(window.Chart){Chart.defaults.color="#a9c4d8";Chart.defaults.borderColor="#29475d";}
const $=id=>document.getElementById(id), cats=['Baik','Sedang','Tidak sehat bagi kelompok sensitif','Tidak sehat','Sangat tidak sehat','Berbahaya'], colors=['#22a66a','#e9bf35','#f08a35','#e54d56','#9955a7','#7c263e'];
const cat=v=>v==null?-1:v<=50?0:v<=100?1:v<=150?2:v<=200?3:v<=300?4:5, fmt=v=>v==null?'—':Number(v).toFixed(1), avg=(a,k)=>{let v=a.map(x=>x[k]).filter(x=>typeof x==='number');return v.length?v.reduce((s,x)=>s+x,0)/v.length:null};
function node(tag,text,parent){let n=document.createElement(tag);n.textContent=text;parent.append(n);return n} cats.forEach((c,i)=>{let n=node('span',c,$('legend'));n.style.setProperty('--c',colors[i])});
let map,markers,charts={},data=[];if(window.L){map=L.map('map').setView([-2,118],5);L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png',{attribution:'© OpenStreetMap contributors',maxZoom:18}).addTo(map);markers=L.layerGroup().addTo(map)}
function chart(id,config){if(!window.Chart)return;if(charts[id])charts[id].destroy();charts[id]=new Chart($(id),{...config,options:{responsive:true,maintainAspectRatio:false,...config.options}})}
function render(){let p=$('province').value,a=data.filter(x=>!p||x.province===p),dates=[...new Set(a.map(x=>x.date))].sort(),last=dates.at(-1),r=a.filter(x=>x.date===last).sort((a,b)=>(b.us_aqi??-1)-(a.us_aqi??-1)),v=avg(r,'us_aqi');$('aqi').textContent=fmt(v);$('pm').textContent=fmt(avg(r,'pm2_5'));$('coverage').textContent=r.length+' / '+(p?1:38);$('date').textContent=last||'—';$('category').textContent=cats[cat(v)]||'Belum ada data';$('notice').textContent=a.length?`Tersedia ${dates.length} hari, ${a.length} data lokasi-hari. Data kosong tidak diisi angka dummy.`:'Belum ada data pada periode ini.';if(markers)markers.clearLayers();$('ranking').replaceChildren();$('table').replaceChildren();let counts=Array(6).fill(0);r.forEach((x,i)=>{let c=cat(x.us_aqi);if(c>=0)counts[c]++;if(markers){let label=document.createElement('div');label.textContent=x.province+' · AQI '+fmt(x.us_aqi);L.circleMarker([x.lat,x.lon],{radius:9,color:colors[c]||'#888',fillOpacity:.8}).bindPopup(label).addTo(markers)}if(i<8){let n=node('div','', $('ranking'));n.className='rank';node('span',`${i+1}. ${x.province}`,n);node('b',fmt(x.us_aqi),n).style.color=colors[c]||'#888'}let tr=node('tr','',$('table'));[x.province,x.label,fmt(x.us_aqi),fmt(x.pm2_5),fmt(x.pm10),x.n_obs].forEach(y=>node('td',y,tr))});$('pollutants').replaceChildren();[['PM2.5','pm2_5'],['PM10','pm10'],['CO','carbon_monoxide'],['NO₂','nitrogen_dioxide'],['SO₂','sulphur_dioxide'],['O₃','ozone']].forEach(([l,k])=>{let n=node('div',l,$('pollutants'));node('b',fmt(avg(r,k)),n);node('small','µg/m³',n)});let groups=new Map(), span=dates.length?Math.round((Date.parse(last)-Date.parse(dates[0]))/86400000)+1:0;for(const x of a){let key=x.date;if(span>365)key=x.date.slice(0,7);else if(span>90){let d=new Date(x.date+'T00:00:00Z');d.setUTCDate(d.getUTCDate()-((d.getUTCDay()+6)%7));key=d.toISOString().slice(0,10)}if(!groups.has(key))groups.set(key,[]);groups.get(key).push(x)}let labels=[...groups.keys()].sort();chart('trend',{type:'line',data:{labels,datasets:[{label:'AQI US',data:labels.map(d=>avg(groups.get(d),'us_aqi')),borderColor:'#148c91',pointRadius:0},{label:'PM2.5 (µg/m³)',data:labels.map(d=>avg(groups.get(d),'pm2_5')),borderColor:'#e59a36',pointRadius:0,yAxisID:'pm'}]},options:{plugins:{title:{display:true,text:span>365?'Rata-rata bulanan':span>90?'Rata-rata mingguan (awal Senin)':'Rata-rata harian'}},scales:{pm:{position:'right',grid:{drawOnChartArea:false}}}}});chart('donut',{type:'doughnut',data:{labels:cats,datasets:[{data:counts,backgroundColor:colors}]}})}
let requestId=0;
async function load(){
 const id=++requestId, params=new URLSearchParams({days:$('days').value,province:$('province').value});
 if($('days').value==='custom'){
  const s=$('start-date').value,e=$('end-date').value;
  if(!s||!e||s>e){$('notice').textContent='Pilih tanggal awal dan akhir yang valid.';return;}
  params.set('start',s);params.set('end',e);
 }
 try{
  $('status').textContent='Memuat data…';
  const r=await fetch('/api/national?'+params,{cache:'no-store'});
  const result=await r.json();
  if(id!==requestId)return;
  if(!r.ok)throw Error(result.error||'API gagal');
  data=result;render();const dates=[...new Set(data.map(x=>x.date))].sort();$('selected-period').textContent=dates.length?'Data ditampilkan: '+dates[0]+' — '+dates.at(-1):'Tidak ada data pada periode pilihan.';$('status').textContent=data.length?'● Data tersedia':'Belum ada data';if(!data.length&&params.get('days')==='1')$('notice').textContent='Data kemarin belum tersedia dari sumber.';const spark=$('spark-results');if(spark)spark.textContent='Klik Muat hasil Spark untuk periode pilihan.';
 }catch(e){if(id!==requestId)return;data=[];render();$('status').textContent='Gagal memuat';$('selected-period').textContent='';$('notice').textContent=e.message;}
}
$('refresh').onclick=load;
$('days').onchange=()=>{const custom=$('days').value==='custom';$('start-date').hidden=!custom;$('end-date').hidden=!custom;if(!custom)load();};
$('province').onchange=load;
const yesterday=new Date(Date.now()-86400000).toISOString().slice(0,10);
$('end-date').value=yesterday;$('start-date').value=new Date(Date.now()-7*86400000).toISOString().slice(0,10);
fetch('/static/provinces.json').then(r=>r.json()).then(items=>{[...new Set(items.map(x=>x.province))].sort().forEach(p=>$('province').add(new Option(p,p)));}).catch(console.error);
load();
fetch('/api/history-coverage',{cache:'no-store'}).then(r=>{if(!r.ok)throw Error();return r.json()}).then(c=>{if(!c.first||!c.last){$('history-coverage').textContent='Belum ada data historis';return;}const n=v=>Number(v).toLocaleString('id-ID');$('history-coverage').textContent=`Cakupan seluruh dataset: ${c.first} — ${c.last} · ${n(c.hours)} record per jam · ${n(c.documents)} record harian · ${c.locations} provinsi`;$('start-date').min=c.first;$('end-date').min=c.first;$('start-date').max=yesterday;$('end-date').max=yesterday;$('start-date').value=c.first;$('end-date').value=c.last;}).catch(()=>{$('history-coverage').textContent='Cakupan historis belum dapat dimuat.'});
