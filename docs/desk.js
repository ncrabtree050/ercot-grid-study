"use strict";
const el=id=>document.getElementById(id), fmt=n=>Math.round(n).toLocaleString("en-US");
const regions={COAST:"Coast",EAST:"East",FWEST:"Far West",NORTH:"North",NCENT:"North Central",SOUTH:"South",SCENT:"South Central",WEST:"West"};
const colors=["#007777","#e2911d","#8594ae"],NS="http://www.w3.org/2000/svg";
let netMode=false,activeMonth="",serial=0,current=null;
function chart(id,labels,series,unit){
 const box=el(id);box.replaceChildren();const W=Math.max(310,box.clientWidth||760),H=W<500?204:237,L=56,R=W-13,T=24,B=H-30;
 function node(tag,attrs,text){const n=document.createElementNS(NS,tag);Object.entries(attrs).forEach(([k,v])=>n.setAttribute(k,v));if(text!==undefined)n.textContent=text;return n;}
 const svg=node("svg",{viewBox:"0 0 "+W+" "+H,role:"img","aria-label":series.map(s=>s.name).join(", ")+" in "+unit});box.append(svg);
 const values=series.flatMap(s=>s.values.filter(Number.isFinite));if(!values.length)return;
 let min=Math.min(...values),max=Math.max(...values);let rough=Math.max((max-min)/3,1),pow=10**Math.floor(Math.log10(rough));
 let step=([1,2,2.5,5,10].find(x=>x*pow>=rough)||10)*pow;min=Math.floor(min/step)*step;max=Math.ceil(max/step)*step;if(max===min)max+=step;
 const x=i=>L+(R-L)*i/Math.max(1,labels.length-1),y=v=>B-(v-min)*(B-T)/(max-min);
 const label=(v,x,y,anchor)=>svg.append(node("text",{x,y,"text-anchor":anchor,fill:"#405967","font-size":11},v));
 label(unit,L,12,"start");for(let v=min;v<=max;v+=step){svg.append(node("line",{x1:L,y1:y(v),x2:R,y2:y(v),stroke:"#d9e4e5"}));label(fmt(v),L-6,y(v)+4,"end");}
 series.forEach((s,j)=>{let d="",start=true;s.values.forEach((v,i)=>{if(!Number.isFinite(v)){start=true;return}d+=(start?"M":"L")+x(i)+" "+y(v)+" ";start=false;});svg.append(node("path",{d,fill:"none",stroke:colors[j],"stroke-width":j===2?1.8:2.8,"stroke-dasharray":j===0?"none":j===1?"8 3":"2 4"}));});
 if(id==="history"){labels.forEach((month,i)=>{if(month.endsWith("-01"))label(month.slice(0,4),x(i),H-9,i===0?"start":"middle");});return;}
 const ticks=W<500?3:5;for(let k=0;k<ticks;k++){let i=Math.round(k*(labels.length-1)/(ticks-1));label(labels[i],x(i),H-9,k===0?"start":k===ticks-1?"end":"middle");}
}
async function day(){
 const token=++serial,dt=el("date").value,month=dt.slice(0,7),z=el("zone").value;if(!/^202[45]-\d\d-\d\d$/.test(dt))return;
 try{if(window.GRID_OFFLINE){current=window.GRID_OFFLINE[month];activeMonth=month;}else if(activeMonth!==month){
 let data=await new Promise((ok,fail)=>{const s=document.createElement("script");s.src="data/"+month+".js";s.onload=()=>{ok(window.GRID_MONTH);s.remove()};s.onerror=()=>{fail(Error("Could not load "+month));s.remove()};document.head.append(s)});if(token!==serial)return;current=data;activeMonth=month;}
 const g=current[dt],a=g[z],n=netMode?[3,4]:[0,1,2],names=netMode?["Observed proxy","Day-ahead proxy"]:["Observed","Day-ahead model","Prior week"];
 chart("curve",g.hours.map(x=>x.slice(0,5)),n.map((idx,j)=>({name:names[j],values:a.map(r=>r[idx])})),"MW");
 el("legend").innerHTML=names.map((nm,i)=>'<span><i style="border-color:'+colors[i]+'"></i>'+nm+'</span>').join("");
 const v=a.map(r=>r[n[0]]),peak=Math.max(...v);el("peak").textContent=fmt(peak)+" MW";el("peaktext").textContent="Highest "+(netMode?"residual estimate":"measured demand")+" at "+g.hours[v.indexOf(peak)]+".";el("regionLabel").textContent=regions[z].toUpperCase()+" / "+dt;
 const err=a.reduce((sum,r)=>sum+Math.abs(r[n[0]]-r[n[1]]),0)/a.length;el("mae").textContent=fmt(err)+" MW";el("maetext").textContent="Average absolute miss for the selected day.";
 el("chartnote").textContent=netMode?"The chart shows how much regional demand remains after subtracting an estimated regional share of Texas wind and solar power.":"The chart shows how the region's actual hourly demand compares with the day-ahead forecast and demand at the same hour last week.";
 el("hours").innerHTML="<table><tr><th>Local hour</th>"+names.map(n=>"<th>"+n+" (MW)</th>").join("")+"</tr>"+a.map((r,i)=>"<tr><td>"+g.hours[i]+"</td>"+n.map(j=>"<td>"+fmt(r[j])+"</td>").join("")+"</tr>").join("")+"</table>";
 }catch(e){el("chartnote").textContent="Date could not load. Choose a day from 2024 or 2025.";el("curve").replaceChildren();}
}
function archive(){let k=el("historySeries").value,labels=[],values=[];for(const yr of GRID.years)GRID.history[yr][k].forEach((v,m)=>{labels.push(yr+"-"+String(m+1).padStart(2,"0"));values.push(v)});chart("history",labels,[{name:k,values}],"MW");el("historyNote").textContent=(regions[k]||k)+" monthly mean. "+(k==="Solar"||k==="Wind"?"Fuel history covers 2023–2025. Blank months have no observations.":"Load history covers all 96 months from 2018 through 2025.");}
async function json(url){const r=await fetch(url,{cache:"no-store",signal:AbortSignal.timeout(9000)});if(!r.ok)throw Error(r.status);return r.json()}
let lastLive=null;
async function live(){
 const btn=el("refresh");btn.disabled=true;el("liveStatus").textContent="Checking ERCOT…";
 try{let data;try{const j=await json("https://www.ercot.com/api/1/services/read/dashboards/supply-demand.json");data=j.data.filter(r=>Number(r.forecast)===0&&+r.demand>0&&+r.epoch>0);if(!data.length)throw Error();}
 catch{const j=await json("data/live.json");data=j.data;if(!data.length)throw Error();if(j.odessa_weather)el("weather").textContent="Odessa weather observation: "+j.odessa_weather.temperature_2m+" °C at "+new Date(j.odessa_weather.time*1000).toLocaleString()+".";}
 lastLive=data.sort((a,b)=>a.epoch-b.epoch);
 }catch{}finally{btn.disabled=false}
 if(!lastLive){el("liveStatus").textContent="";return}
 const a=lastLive.slice(-72),r=a.at(-1),age=Math.floor((Date.now()-r.epoch)/60000),stamp=new Date(r.epoch).toLocaleString("en-US",{timeZone:"America/Chicago",timeZoneName:"short"});
 el("liveStatus").textContent=(age>=0&&age<=30?"Current observation":"Last available observation")+" · "+fmt(r.demand)+" MW · "+stamp;
 chart("livePlot",a.map(r=>new Date(r.epoch).toLocaleTimeString("en-US",{timeZone:"America/Chicago",hour:"2-digit",minute:"2-digit"})),[{name:"Published demand",values:a.map(r=>Number(r.demand))}],"MW");
}
for(const [key,name] of Object.entries(regions))el("zone").add(new Option(name,key));
for(const [key,name] of Object.entries({ERCOT:"ERCOT system",...regions,Wind:"Wind generation",Solar:"Solar generation"}))el("historySeries").add(new Option(name,key));
el("zone").value="NCENT";el("zone").onchange=day;el("date").onchange=day;el("historySeries").onchange=archive;el("refresh").onclick=live;
for(const mode of ["load","net"])el(mode).onclick=()=>{netMode=mode==="net";el("net").setAttribute("aria-pressed",netMode);el("load").setAttribute("aria-pressed",!netMode);day()};
window.addEventListener("resize",()=>{archive();day()});day();archive();live();setInterval(live,300000);



